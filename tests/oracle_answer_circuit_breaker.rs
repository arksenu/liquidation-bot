//! Security property: a Chainlink `latestRoundData` answer that does not fit in
//! a 128-bit integer must not unwind the trading task.
//!
//! The bot decodes the raw `eth_call` word and, with the circuit breaker
//! enabled, converts every stored price while checking volatility. These tests
//! feed that word through the same client and recording calls the process uses.
//! They fail while that conversion panics.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, U256};
use alloy_provider::ProviderBuilder;
use liquidation_bot::circuit_breaker::CircuitBreaker;
use liquidation_bot::config::{AssetLoadingMethod, BotConfig};
use liquidation_bot::monitoring::fetch_price_from_oracle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const FEED: &str = "0x1111111111111111111111111111111111111111";

fn enabled_breaker() -> CircuitBreaker {
    CircuitBreaker::new(BotConfig {
        rpc_url: "http://127.0.0.1:1".to_string(),
        ws_url: "ws://127.0.0.1:1".to_string(),
        private_key: "0x0000000000000000000000000000000000000000000000000000000000000001"
            .to_string(),
        liquidator_contract: None,
        min_profit_threshold: U256::from(1_000_000_000_000_000_000u64),
        gas_price_multiplier: 2,
        target_user: None,
        database_url: "sqlite::memory:".to_string(),
        health_factor_threshold: U256::from(1_100_000_000_000_000_000u64),
        monitoring_interval_secs: 60,
        asset_loading_method: AssetLoadingMethod::Hardcoded,
        at_risk_scan_limit: Some(100),
        full_rescan_interval_minutes: 30,
        archive_zero_debt_users: false,
        zero_debt_cooldown_hours: 24,
        safe_health_factor_threshold: U256::from(10_000_000_000_000_000_000u64),
        circuit_breaker_enabled: true,
        max_price_volatility_threshold: 5.0,
        max_liquidations_per_minute: 3,
        circuit_breaker_monitoring_window_secs: 60,
        circuit_breaker_cooldown_secs: 5,
        min_gas_price_multiplier: 1,
        max_gas_price_multiplier: 3,
        ws_fast_path_enabled: false,
    })
}

fn word_from_u128(value: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// 2^128, the smallest unsigned value that does not fit in `u128`.
fn word_above_u128() -> [u8; 32] {
    let mut word = [0u8; 32];
    word[15] = 0x01;
    word
}

fn latest_round_data(answer: [u8; 32]) -> String {
    let mut payload = vec![0u8; 160];
    payload[32..64].copy_from_slice(&answer);
    let mut hex = String::from("0x");
    for byte in payload {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

fn json_id(body: &str) -> String {
    let Some(idx) = body.find("\"id\"") else {
        return "1".to_string();
    };
    let rest = body[idx + 4..].trim_start_matches([':', ' ', '\n', '\t']);
    if let Some(rest) = rest.strip_prefix('"') {
        let end = rest.find('"').unwrap_or(rest.len());
        return format!("\"{}\"", &rest[..end]);
    }
    let end = rest.find([',', '}', ' ', '\n']).unwrap_or(rest.len());
    let id = rest[..end].trim();
    if id.is_empty() {
        "1".to_string()
    } else {
        id.to_string()
    }
}

fn rpc_result(body: &str, answer: &[u8; 32]) -> String {
    let id = json_id(body);
    let result = if body.contains("eth_call") {
        latest_round_data(*answer)
    } else if body.contains("eth_chainId") {
        "0x2105".to_string()
    } else {
        "0x1".to_string()
    };
    format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"{result}"}}"#)
}

fn header_value<'a>(header: &'a str, name: &str) -> Option<&'a str> {
    header.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        if key.eq_ignore_ascii_case(name) {
            Some(value.trim())
        } else {
            None
        }
    })
}

async fn read_http_request(socket: &mut TcpStream) -> Option<(String, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 2048];
    let header_end = loop {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > 1_048_576 {
            return None;
        }
    };
    let header = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_length = header_value(&header, "content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    let body = String::from_utf8_lossy(&body[..content_length.min(body.len())]).to_string();
    Some((header, body))
}

async fn serve_answer(answer: [u8; 32], saw_eth_call: Arc<AtomicBool>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind rpc");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let saw_eth_call = Arc::clone(&saw_eth_call);
            let answer = answer;
            tokio::spawn(async move {
                while let Some((header, body)) = read_http_request(&mut socket).await {
                    if body.contains("eth_call") {
                        saw_eth_call.store(true, Ordering::SeqCst);
                    }
                    let payload = rpc_result(&body, &answer);
                    let close = header_value(&header, "connection")
                        .map(|v| v.eq_ignore_ascii_case("close"))
                        .unwrap_or(false);
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        payload.len(),
                        payload
                    );
                    if socket.write_all(response.as_bytes()).await.is_err() {
                        break;
                    }
                    let _ = socket.shutdown().await;
                    let _ = close;
                    break;
                }
            });
        }
    });
    port
}

async fn fetch_answer(answer: [u8; 32]) -> eyre::Result<U256> {
    let saw_eth_call = Arc::new(AtomicBool::new(false));
    let port = serve_answer(answer, Arc::clone(&saw_eth_call)).await;
    let url = format!("http://127.0.0.1:{port}").parse().expect("url");
    let provider = Arc::new(ProviderBuilder::new().on_http(url).boxed());
    let feed: Address = FEED.parse().expect("feed");
    let fetched = tokio::time::timeout(Duration::from_secs(5), async {
        fetch_price_from_oracle(&provider, feed, "WETH").await
    })
    .await
    .expect("oracle eth_call timed out");
    assert!(
        saw_eth_call.load(Ordering::SeqCst),
        "price fetch never issued eth_call"
    );
    fetched
}

fn normal_gas() -> U256 {
    U256::from(20_000_000_000u64)
}

async fn record_price(breaker: &CircuitBreaker, price: U256) -> eyre::Result<()> {
    breaker
        .record_price_update(Some(price), Some(normal_gas()))
        .await
}

/// After an out-of-range answer, volatility checks must still run without
/// unwinding, including a later in-range update that re-reads stored history.
async fn assert_out_of_range_answer_does_not_unwind(answer: [u8; 32]) {
    let breaker = enabled_breaker();
    let baseline = U256::from(2000u64 * 100_000_000);
    record_price(&breaker, baseline)
        .await
        .expect("in-range baseline price is recorded");
    assert!(
        breaker.is_liquidation_allowed(),
        "a single in-range price leaves trading available"
    );

    let fetched = fetch_answer(answer).await;
    match fetched {
        Ok(price) => {
            // The trading task awaits this the same way it awaits a price event.
            // A panic here is the failure; a returned error is a refusal.
            let _ = record_price(&breaker, price).await;
        }
        Err(error) => {
            let message = error.to_string().to_lowercase();
            assert!(
                !message.contains("connection")
                    && !message.contains("timed out")
                    && !message.contains("connect")
                    && !message.contains("transport"),
                "oracle client failed before it could accept or reject the answer: {error}"
            );
        }
    }

    // Status and a later liquidation record both walk the stored window.
    let _ = breaker.get_status_report();
    let _ = breaker
        .record_liquidation_attempt(false, Some(normal_gas()))
        .await;
    let later = U256::from(2010u64 * 100_000_000);
    let _ = record_price(&breaker, later).await;
    let _ = breaker.get_status_report();
    let _ = breaker.is_liquidation_allowed();
}

#[tokio::test]
async fn negative_chainlink_answer_does_not_unwind_price_monitoring() {
    assert_out_of_range_answer_does_not_unwind([0xff; 32]).await;
}

#[tokio::test]
async fn answer_above_u128_does_not_unwind_price_monitoring() {
    assert_out_of_range_answer_does_not_unwind(word_above_u128()).await;
}

#[tokio::test]
async fn out_of_range_answer_does_not_unwind_deprecated_market_recorder() {
    let breaker = enabled_breaker();
    let baseline = U256::from(2000u64 * 100_000_000);
    #[allow(deprecated)]
    breaker
        .record_market_data(Some(baseline), false, Some(normal_gas()))
        .await
        .expect("in-range baseline is recorded");

    let fetched = fetch_answer([0xff; 32]).await;
    if let Ok(price) = fetched {
        #[allow(deprecated)]
        let _ = breaker
            .record_market_data(Some(price), false, Some(normal_gas()))
            .await;
    } else if let Err(error) = fetched {
        let message = error.to_string().to_lowercase();
        assert!(
            !message.contains("connection")
                && !message.contains("timed out")
                && !message.contains("connect")
                && !message.contains("transport"),
            "oracle client failed before it could accept or reject the answer: {error}"
        );
    }

    let _ = breaker.get_status_report();
    let _ = breaker
        .record_liquidation_attempt(false, Some(normal_gas()))
        .await;
    #[allow(deprecated)]
    let _ = breaker
        .record_market_data(
            Some(U256::from(2010u64 * 100_000_000)),
            false,
            Some(normal_gas()),
        )
        .await;
    let _ = breaker.get_status_report();
    let _ = breaker.is_liquidation_allowed();
}

#[tokio::test]
async fn in_range_chainlink_answers_keep_liquidations_available() {
    let breaker = enabled_breaker();
    let first = fetch_answer(word_from_u128(2000 * 100_000_000u128))
        .await
        .expect("in-range answer is fetched");
    record_price(&breaker, first)
        .await
        .expect("in-range price is recorded");
    let second = fetch_answer(word_from_u128(2010 * 100_000_000u128))
        .await
        .expect("second in-range answer is fetched");
    record_price(&breaker, second)
        .await
        .expect("second in-range price is recorded");
    assert!(
        breaker.is_liquidation_allowed(),
        "prices inside the monitored range keep liquidations available"
    );
    let _ = breaker.get_status_report();
}
