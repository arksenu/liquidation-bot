//! Security property for Aave pool event monitoring:
//! after the process has subscribed to pool logs, a later borrower log must
//! still be delivered if the websocket is closed and the next reconnect
//! handshake is reset. The production caller is `LiquidationBot::run`
//! (`src/bot.rs`), which starts `start_event_monitoring` and does not wrap it
//! in another supervisor.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{hex, Address};
use alloy_provider::{Provider, ProviderBuilder, WsConnect};
use futures::{SinkExt, StreamExt};
use liquidation_bot::events::BotEvent;
use liquidation_bot::monitoring::start_event_monitoring;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::{accept_async, tungstenite::Message};

const POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";

fn user(tag: u8) -> Address {
    let mut bytes = [0u8; 20];
    bytes[0] = 0xA1;
    bytes[19] = tag;
    Address::from(bytes)
}

/// `getUserAccountData` words: debt > 0 and health factor 0.5e18 (liquidatable).
fn liquidatable_account_data() -> String {
    let mut words = [0u8; 192];
    words[63] = 1;
    let health_factor = 500_000_000_000_000_000u128;
    words[176..192].copy_from_slice(&health_factor.to_be_bytes());
    format!("0x{}", hex::encode(words))
}

fn topic_address(addr: Address) -> String {
    format!("0x000000000000000000000000{}", hex::encode(addr.as_slice()))
}

fn pool_log(user: Address) -> Value {
    json!({
        "address": POOL,
        "topics": [
            "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            topic_address(user)
        ],
        "data": "0x",
        "blockHash": "0x1111111111111111111111111111111111111111111111111111111111111111",
        "blockNumber": "0x10",
        "transactionHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
        "transactionIndex": "0x0",
        "logIndex": "0x0",
        "removed": false
    })
}

fn notification(sub_id: &str, user: Address) -> String {
    json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": sub_id,
            "result": pool_log(user)
        }
    })
    .to_string()
}

async fn serve_health_checks(listener: TcpListener) {
    let result = liquidatable_account_data();
    loop {
        let Ok((mut socket, _)) = listener.accept().await else {
            break;
        };
        let result = result.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            let mut collected = Vec::new();
            loop {
                let n = match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                collected.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&collected);
                let Some(header_end) = text.find("\r\n\r\n") else {
                    continue;
                };
                let header_len = header_end + 4;
                let content_length = text[..header_end]
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                if collected.len() < header_len + content_length {
                    continue;
                }
                let body = &collected[header_len..header_len + content_length];
                let request: Value = serde_json::from_slice(body).unwrap_or(json!({}));
                let response = json!({
                    "jsonrpc": "2.0",
                    "id": request.get("id").cloned().unwrap_or(Value::Null),
                    "result": result
                });
                let payload = response.to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = socket.write_all(http.as_bytes()).await;
                break;
            }
        });
    }
}

#[derive(PartialEq, Eq)]
enum SessionEnd {
    Disrupted,
    Finished,
}

/// Speak just enough Ethereum websocket JSON-RPC for `eth_subscribe` logs.
///
/// `reject_recovery` simulates an on-path reset of the reconnect handshake:
/// the established subscription socket is closed, the next TCP connection is
/// dropped before the websocket upgrade, and only a later connection is served.
async fn serve_pool_socket(
    listener: TcpListener,
    mut disrupt: oneshot::Receiver<()>,
    reject_recovery: bool,
    before: Address,
    after: Address,
) {
    let mut phase = Phase::Subscribed;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            break;
        };
        if phase == Phase::RejectHandshake {
            drop(stream);
            phase = Phase::Recovered;
            continue;
        }
        let Ok(mut ws) = accept_async(stream).await else {
            continue;
        };
        let user = match phase {
            Phase::Subscribed => before,
            Phase::Recovered | Phase::Done => after,
            Phase::RejectHandshake => unreachable!(),
        };
        let mut subscribed = false;
        let session = loop {
            tokio::select! {
                biased;
                _ = &mut disrupt, if phase == Phase::Subscribed && subscribed => {
                    break SessionEnd::Disrupted;
                }
                incoming = ws.next() => {
                    let Some(Ok(msg)) = incoming else {
                        break SessionEnd::Finished;
                    };
                    if msg.is_ping() {
                        let payload = msg.into_data();
                        if ws.send(Message::Pong(payload)).await.is_err() {
                            break SessionEnd::Finished;
                        }
                        continue;
                    }
                    if msg.is_close() {
                        break SessionEnd::Finished;
                    }
                    let Some(text) = msg.to_text().ok() else {
                        continue;
                    };
                    let request: Value = match serde_json::from_str(text) {
                        Ok(value) => value,
                        Err(_) => continue,
                    };
                    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
                    if method == "eth_subscribe" {
                        let sub_id = if phase == Phase::Subscribed { "0x10" } else { "0x11" };
                        let response = json!({
                            "jsonrpc": "2.0",
                            "id": request.get("id").cloned().unwrap_or(Value::Null),
                            "result": sub_id
                        });
                        if ws.send(Message::Text(response.to_string())).await.is_err() {
                            break SessionEnd::Finished;
                        }
                        let note = notification(sub_id, user);
                        if ws.send(Message::Text(note)).await.is_err() {
                            break SessionEnd::Finished;
                        }
                        subscribed = true;
                        if phase == Phase::Recovered {
                            // Keep the socket open so the client can read the log.
                            phase = Phase::Done;
                        }
                    }
                }
            }
        };
        if session == SessionEnd::Disrupted {
            // Drop the established socket. The next accept is the client's
            // reconnect; optionally reset that handshake before serving again.
            drop(ws);
            phase = if reject_recovery {
                Phase::RejectHandshake
            } else {
                Phase::Recovered
            };
        }
        if phase == Phase::Done {
            // Stay alive until the test process ends so the log can be read.
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Subscribed,
    RejectHandshake,
    Recovered,
    Done,
}

async fn bind() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

async fn expect_borrower(
    events: &mut mpsc::UnboundedReceiver<BotEvent>,
    priority: &mut mpsc::UnboundedReceiver<Address>,
    user: Address,
    wait: Duration,
) {
    let event_ok = tokio::time::timeout(wait, async {
        loop {
            match events.recv().await {
                Some(BotEvent::UserPositionChanged(addr)) if addr == user => return true,
                Some(_) => continue,
                None => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        event_ok,
        "pool log for {user} did not produce a borrower notification"
    );
    let priority_ok = tokio::time::timeout(wait, async {
        loop {
            match priority.recv().await {
                Some(addr) if addr == user => return true,
                Some(_) => continue,
                None => return false,
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        priority_ok,
        "pool log for {user} did not produce a fast-path liquidation alert"
    );
}

async fn start_monitoring(
    ws_url: String,
    http_url: url::Url,
) -> (
    mpsc::UnboundedReceiver<BotEvent>,
    mpsc::UnboundedReceiver<Address>,
) {
    let http = Arc::new(ProviderBuilder::new().on_http(http_url).boxed());
    let ws = ProviderBuilder::new()
        .on_ws(WsConnect::new(ws_url.clone()))
        .await
        .expect("websocket provider connects")
        .boxed();
    let ws: Arc<dyn Provider> = Arc::new(ws);
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let (priority_tx, priority_rx) = mpsc::unbounded_channel();
    let url_for_task = ws_url;
    tokio::spawn(async move {
        let _ = start_event_monitoring(http, ws, &url_for_task, event_tx, Some(priority_tx)).await;
    });
    (event_rx, priority_rx)
}

/// A single close of the established pool socket must not hide a borrower log
/// that the endpoint publishes on the replacement subscription.
#[tokio::test]
async fn pool_borrower_arrives_after_provider_closes_socket_once() {
    let before = user(0x11);
    let after = user(0x12);
    let (http_listener, http_addr) = bind().await;
    tokio::spawn(serve_health_checks(http_listener));
    let (ws_listener, ws_addr) = bind().await;
    let (disrupt_tx, disrupt_rx) = oneshot::channel();
    tokio::spawn(serve_pool_socket(
        ws_listener,
        disrupt_rx,
        false,
        before,
        after,
    ));

    let (mut events, mut priority) = start_monitoring(
        format!("ws://{ws_addr}"),
        format!("http://{http_addr}").parse().unwrap(),
    )
    .await;

    expect_borrower(&mut events, &mut priority, before, Duration::from_secs(10)).await;
    let _ = disrupt_tx.send(());
    expect_borrower(&mut events, &mut priority, after, Duration::from_secs(15)).await;
}

/// Resetting the reconnect handshake must not permanently stop pool discovery.
/// The endpoint accepts connections again and emits a new borrower; monitoring
/// has to deliver that borrower and the fast-path alert without a process restart.
#[tokio::test]
async fn pool_borrower_arrives_after_reconnect_handshake_is_reset() {
    let before = user(0x21);
    let after = user(0x22);
    let (http_listener, http_addr) = bind().await;
    tokio::spawn(serve_health_checks(http_listener));
    let (ws_listener, ws_addr) = bind().await;
    let (disrupt_tx, disrupt_rx) = oneshot::channel();
    tokio::spawn(serve_pool_socket(
        ws_listener,
        disrupt_rx,
        true,
        before,
        after,
    ));

    let (mut events, mut priority) = start_monitoring(
        format!("ws://{ws_addr}"),
        format!("http://{http_addr}").parse().unwrap(),
    )
    .await;

    expect_borrower(&mut events, &mut priority, before, Duration::from_secs(10)).await;
    let _ = disrupt_tx.send(());
    expect_borrower(&mut events, &mut priority, after, Duration::from_secs(20)).await;
}
