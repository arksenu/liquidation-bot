//! The pool event reader must keep taking logs off its WebSocket subscription
//! while a health check is being rate-limited. A later liquidatable account
//! has to reach the fast-path priority channel without waiting out the
//! retry backoff of earlier logs.

use alloy_primitives::Address;
use alloy_provider::ProviderBuilder;
use futures::{SinkExt, StreamExt};
use liquidation_bot::config::BotConfig;
use liquidation_bot::events::BotEvent;
use liquidation_bot::monitoring::{start_event_monitoring, try_connect_websocket};
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

const POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";
const SELECTOR: &str = "bf92857c";

/// Minimum time `check_user_health` spends asleep on a rate-limit error for
/// one address: the first two of the three attempts sleep, starting at 100ms
/// and doubling, and the jitter added to each sleep is at least zero.
const MIN_BACKOFF_PER_ADDRESS: Duration = Duration::from_millis(300);

struct RpcStats {
    rate_limits: AtomicUsize,
    victim_calls: AtomicUsize,
}

fn topic_address(addr: Address) -> String {
    let displayed = format!("{addr}");
    let bare = displayed.trim_start_matches("0x");
    format!("0x{bare:0>64}")
}

fn account_data(health_factor: u128, debt: u128) -> String {
    let mut words = Vec::with_capacity(6);
    let values = [1u128, debt, 0, 8_000, 7_000, health_factor];
    for value in values {
        words.push(format!("{value:064x}"));
    }
    format!("0x{}", words.concat())
}

fn log_notification(subscription: &str, topics: &[String], log_index: u64) -> String {
    let topics_json = topics
        .iter()
        .map(|topic| format!("\"{topic}\""))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"jsonrpc":"2.0","method":"eth_subscription","params":{{"subscription":"{subscription}","result":{{"address":"{POOL}","topics":[{topics_json}],"data":"0x","blockNumber":"0x1","transactionHash":"0x{log_index:064x}","transactionIndex":"0x0","blockHash":"0x{log_index:064x}","logIndex":"0x{log_index:x}","removed":false}}}}}}"#
    )
}

fn address_from_call(body: &str) -> Option<Address> {
    let lower = body.to_ascii_lowercase();
    let idx = lower.find(SELECTOR)?;
    let rest = lower.get(idx + SELECTOR.len()..)?;
    let word: String = rest
        .chars()
        .take(64)
        .filter(|c| c.is_ascii_hexdigit())
        .collect();
    if word.len() != 64 {
        return None;
    }
    let addr = word.get(24..)?;
    addr.parse().ok()
}

async fn read_http_request(
    socket: &mut tokio::net::TcpStream,
    pending: &mut Vec<u8>,
) -> Option<Vec<u8>> {
    loop {
        if let Some(header_end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
            let header_text = String::from_utf8_lossy(&pending[..header_end]).to_string();
            let mut content_length = 0usize;
            for line in header_text.lines() {
                if let Some(value) = line.split_once(':') {
                    if value.0.eq_ignore_ascii_case("content-length") {
                        content_length = value.1.trim().parse().unwrap_or(0);
                    }
                }
            }
            let body_end = header_end + 4 + content_length;
            if pending.len() >= body_end {
                let body = pending[header_end + 4..body_end].to_vec();
                pending.drain(..body_end);
                return Some(body);
            }
        }
        let mut buf = [0u8; 8192];
        let n = socket.read(&mut buf).await.ok()?;
        if n == 0 {
            return None;
        }
        pending.extend_from_slice(&buf[..n]);
    }
}

async fn serve_http(listener: TcpListener, victim: Address, stats: Arc<RpcStats>) {
    let success = account_data(500_000_000_000_000_000, 1);
    loop {
        let Ok((mut socket, _)) = listener.accept().await else {
            break;
        };
        let stats = Arc::clone(&stats);
        let success = success.clone();
        tokio::spawn(async move {
            let mut pending = Vec::new();
            while let Some(body) = read_http_request(&mut socket, &mut pending).await {
                let text = String::from_utf8_lossy(&body);
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let id = parsed.get("id").cloned().unwrap_or(Value::from(1));
                let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
                let response = if method == "eth_call" {
                    if address_from_call(&text) == Some(victim) {
                        stats.victim_calls.fetch_add(1, Ordering::SeqCst);
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": success,
                        })
                    } else {
                        stats.rate_limits.fetch_add(1, Ordering::SeqCst);
                        let payload = serde_json::to_vec(&serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {"code": 429, "message": "rate limit"}
                        }))
                        .unwrap();
                        // HTTP 429 is what alloy's reqwest transport surfaces as
                        // `HTTP error 429 ...`, which the health-check retry matches on.
                        let header = format!(
                            "HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
                            payload.len()
                        );
                        let mut bytes = header.into_bytes();
                        bytes.extend_from_slice(&payload);
                        if socket.write_all(&bytes).await.is_err() {
                            break;
                        }
                        continue;
                    }
                } else {
                    serde_json::json!({"jsonrpc": "2.0", "id": id, "result": "0x1"})
                };
                let payload = serde_json::to_vec(&response).unwrap();
                let header = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
                    payload.len()
                );
                let mut bytes = header.into_bytes();
                bytes.extend_from_slice(&payload);
                if socket.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
    }
}

async fn serve_ws(
    listener: TcpListener,
    notifications: Vec<String>,
    sent: oneshot::Sender<Instant>,
) {
    let (stream, _) = listener.accept().await.expect("websocket client connects");
    let mut socket = tokio_tungstenite::accept_async(stream)
        .await
        .expect("websocket handshake");
    let mut sent = Some(sent);
    while let Some(message) = socket.next().await {
        let message = message.expect("websocket message");
        let Message::Text(text) = message else {
            continue;
        };
        let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
        let id = parsed.get("id").cloned().unwrap_or(Value::Null);
        if method == "eth_subscribe" {
            let ack = serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": "0xcd0c3e8af590364c09d0fa6a1210faf5",
            });
            socket
                .send(Message::Text(ack.to_string()))
                .await
                .expect("subscription ack");
            // The pubsub client registers its broadcast receiver only after this
            // response is processed. Give that registration time to complete,
            // then deliver the whole burst at once.
            tokio::time::sleep(Duration::from_millis(200)).await;
            for note in &notifications {
                socket
                    .send(Message::Text(note.clone()))
                    .await
                    .expect("log notification");
            }
            if let Some(sent) = sent.take() {
                let _ = sent.send(Instant::now());
            }
        } else if !method.is_empty() && !id.is_null() {
            let ack = serde_json::json!({"jsonrpc": "2.0", "id": id, "result": "0x1"});
            socket
                .send(Message::Text(ack.to_string()))
                .await
                .expect("rpc ack");
        }
    }
}

#[tokio::test]
async fn rate_limited_health_checks_do_not_stall_later_liquidations() {
    std::env::remove_var("WS_FAST_PATH");
    std::env::set_var("RPC_URL", "http://127.0.0.1:1");
    std::env::set_var("PRIVATE_KEY", "placeholder-not-a-real-key");
    let config = BotConfig::from_env().expect("config loads");
    assert!(
        config.ws_fast_path_enabled,
        "fast path is on unless WS_FAST_PATH is set to false"
    );

    let victim: Address = "0x3333333333333333333333333333333333333333"
        .parse()
        .unwrap();
    // Three pool logs, two fresh addresses each. The reader treats topic1 and
    // topic2 as accounts and health-checks them inline, so a rate-limit on
    // every one of those checks is the burst described by the finding.
    let attackers: Vec<Address> = (1..=6)
        .map(|i| {
            let mut bytes = [0u8; 20];
            bytes[19] = i;
            Address::from(bytes)
        })
        .collect();

    let mut notifications = Vec::new();
    for (idx, pair) in attackers.chunks(2).enumerate() {
        notifications.push(log_notification(
            "0xcd0c3e8af590364c09d0fa6a1210faf5",
            &[
                format!("0x{:064x}", idx + 1),
                topic_address(pair[0]),
                topic_address(pair[1]),
            ],
            idx as u64 + 1,
        ));
    }
    notifications.push(log_notification(
        "0xcd0c3e8af590364c09d0fa6a1210faf5",
        &[format!("0x{:064x}", 99), topic_address(victim)],
        99,
    ));

    let address_checks = attackers.len();
    let blocked_for_at_least = MIN_BACKOFF_PER_ADDRESS * address_checks as u32;

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let stats = Arc::new(RpcStats {
        rate_limits: AtomicUsize::new(0),
        victim_calls: AtomicUsize::new(0),
    });
    tokio::spawn(serve_http(http_listener, victim, Arc::clone(&stats)));
    let (sent_tx, sent_rx) = oneshot::channel();
    tokio::spawn(serve_ws(ws_listener, notifications, sent_tx));

    let http_url = url::Url::parse(&format!("http://{http_addr}")).unwrap();
    let provider = Arc::new(ProviderBuilder::new().on_http(http_url).boxed());
    let ws_url = format!("ws://{ws_addr}");
    let ws_provider = try_connect_websocket(&ws_url)
        .await
        .expect("websocket provider connects");

    let (event_tx, _event_rx) = mpsc::unbounded_channel::<BotEvent>();
    let (priority_tx, mut priority_rx) = mpsc::unbounded_channel::<Address>();
    let priority = if config.ws_fast_path_enabled {
        Some(priority_tx)
    } else {
        None
    };

    start_event_monitoring(provider, ws_provider, &ws_url, event_tx, priority)
        .await
        .expect("event monitoring starts");

    let sent_at = tokio::time::timeout(Duration::from_secs(5), sent_rx)
        .await
        .expect("logs are sent before the subscription times out")
        .expect("sender live");

    let queued = tokio::time::timeout(
        blocked_for_at_least + Duration::from_secs(3),
        priority_rx.recv(),
    )
    .await;
    let elapsed = sent_at.elapsed();
    let rate_limits = stats.rate_limits.load(Ordering::SeqCst);
    let victim_calls = stats.victim_calls.load(Ordering::SeqCst);

    let queued_user = queued.unwrap_or_else(|_| {
        panic!(
            "liquidatable account {victim} was not queued on the fast path within {elapsed:?} \
             (rate-limit responses: {rate_limits}, victim health checks: {victim_calls}). \
             The reader slept through health-check retries for the earlier logs instead of \
             continuing intake"
        )
    });
    assert_eq!(
        queued_user,
        Some(victim),
        "fast path queued {queued_user:?} instead of the liquidatable account"
    );
    assert!(
        elapsed < blocked_for_at_least,
        "liquidatable account {victim} was queued only after {elapsed:?}, which is the \
         retry backoff for the {address_checks} earlier addresses ({blocked_for_at_least:?} minimum, \
         {rate_limits} rate-limit responses, {victim_calls} victim health checks). \
         A rate-limited health check on one pool log must not hold the reader closed \
         against an account that is already liquidatable"
    );
}
