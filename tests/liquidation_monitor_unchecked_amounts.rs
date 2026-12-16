//! Security property: a LiquidationCall log supplied by the monitor's RPC peer
//! must not abort monitoring. A later liquidation from that same peer has to
//! be stored in memory and appended to the jsonl log.
//!
//! The live monitor (WebSocket subscription and HTTP polling) both decode
//! every returned log and compute a bonus with unchecked division. These tests
//! speak JSON-RPC to that monitor; they do not reimplement the arithmetic.

use alloy_primitives::{Address, Log as PrimitiveLog, LogData, U256};
use alloy_rpc_types::Log;
use alloy_sol_types::SolEvent;
use futures::{SinkExt, StreamExt};
use liquidation_bot::models::LiquidationCall;
use liquidation_bot::monitoring::LiquidationMonitor;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const LATER_DEBT: u64 = 5_000;
const LATER_COLLATERAL: u64 = 5_250;

struct RpcTranscript {
    block_calls: AtomicU64,
    logs_sent: AtomicBool,
    logs: Vec<Value>,
}

impl RpcTranscript {
    fn new(logs: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            block_calls: AtomicU64::new(0),
            logs_sent: AtomicBool::new(false),
            logs,
        })
    }

    fn answer(&self, method: &str, id: &Value) -> Value {
        match method {
            "eth_blockNumber" => {
                let n = self.block_calls.fetch_add(1, Ordering::SeqCst) + 1;
                json!({"jsonrpc": "2.0", "id": id, "result": format!("0x{n:x}")})
            }
            "eth_getLogs" => {
                let logs = if self.logs_sent.swap(true, Ordering::SeqCst) {
                    Vec::new()
                } else {
                    self.logs.clone()
                };
                json!({"jsonrpc": "2.0", "id": id, "result": logs})
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": format!("method {method} is not used by this test")}
            }),
        }
    }
}

fn address(byte: u8) -> Address {
    let mut raw = [0u8; 20];
    raw[19] = byte;
    Address::from(raw)
}

fn word(bytes20_or_less: &[u8]) -> [u8; 32] {
    let mut word = [0u8; 32];
    let start = 32 - bytes20_or_less.len();
    word[start..].copy_from_slice(bytes20_or_less);
    word
}

fn hex_0x(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("0x");
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

fn topic_address(addr: Address) -> String {
    hex_0x(&word(addr.as_slice()))
}

/// ABI-encode a LiquidationCall the way an eth_getLogs/eth_subscription result carries it.
fn liquidation_log(debt: U256, collateral: U256, tx_byte: u8) -> Value {
    let collateral_asset = address(0x11);
    let debt_asset = address(0x22);
    let user = address(0x33);
    let liquidator = address(0x44);
    let pool = address(0x55);

    let mut data = Vec::with_capacity(128);
    data.extend_from_slice(&debt.to_be_bytes::<32>());
    data.extend_from_slice(&collateral.to_be_bytes::<32>());
    data.extend_from_slice(&word(liquidator.as_slice()));
    data.extend_from_slice(&word(&[u8::from(false)]));

    let mut tx_hash = [0u8; 32];
    tx_hash[31] = tx_byte;

    json!({
        "address": hex_0x(pool.as_slice()),
        "topics": [
            hex_0x(LiquidationCall::SIGNATURE_HASH.as_slice()),
            topic_address(collateral_asset),
            topic_address(debt_asset),
            topic_address(user),
        ],
        "data": hex_0x(&data),
        "blockHash": hex_0x(&[0xab; 32]),
        "blockNumber": "0x2",
        "transactionHash": hex_0x(&tx_hash),
        "transactionIndex": "0x0",
        "logIndex": format!("0x{tx_byte:x}"),
        "removed": false,
    })
}

fn decode_log(value: &Value) -> LiquidationCall {
    let log: Log =
        serde_json::from_value(value.clone()).expect("log json must deserialize as an RPC log");
    let primitive = PrimitiveLog {
        address: log.address(),
        data: LogData::new_unchecked(log.topics().to_vec(), log.data().data.clone()),
    };
    LiquidationCall::decode_log(&primitive, true)
        .expect("crafted log must decode as LiquidationCall")
        .data
}

fn later_log() -> Value {
    liquidation_log(U256::from(LATER_DEBT), U256::from(LATER_COLLATERAL), 0x7a)
}

fn attacker_log(debt: U256, collateral: U256) -> Value {
    liquidation_log(debt, collateral, 0x7b)
}

async fn serve_http(listener: TcpListener, state: Arc<RpcTranscript>) {
    loop {
        let Ok((mut socket, _)) = listener.accept().await else {
            break;
        };
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 8192];
            loop {
                let n = match socket.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                buf.extend_from_slice(&tmp[..n]);
                while let Some(body) = split_http_body(&mut buf) {
                    let request: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                    let method = request
                        .get("method")
                        .and_then(|m| m.as_str())
                        .unwrap_or("")
                        .to_string();
                    let id = request.get("id").cloned().unwrap_or(Value::Null);
                    let response = serde_json::to_vec(&state.answer(&method, &id)).unwrap();
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                        response.len()
                    );
                    if socket.write_all(header.as_bytes()).await.is_err()
                        || socket.write_all(&response).await.is_err()
                    {
                        break;
                    }
                }
            }
        });
    }
}

fn split_http_body(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
    let header = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut length = None;
    for line in header.split("\r\n") {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse::<usize>().ok();
        }
    }
    let length = length?;
    let body_start = header_end + 4;
    if buf.len() < body_start + length {
        return None;
    }
    let body = buf[body_start..body_start + length].to_vec();
    buf.drain(..body_start + length);
    Some(body)
}

async fn serve_ws(listener: TcpListener, logs: Vec<Value>) {
    let Ok((stream, _)) = listener.accept().await else {
        return;
    };
    let mut socket = match tokio_tungstenite::accept_async(stream).await {
        Ok(socket) => socket,
        Err(_) => return,
    };

    let subscription = "0x1";
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                let request: Value = serde_json::from_str(&text).unwrap_or(json!({}));
                let method = request.get("method").and_then(|m| m.as_str()).unwrap_or("");
                if method != "eth_subscribe" {
                    continue;
                }
                let id = request.get("id").cloned().unwrap_or(Value::Null);
                let response = json!({"jsonrpc": "2.0", "id": id, "result": subscription});
                if socket
                    .send(Message::Text(response.to_string()))
                    .await
                    .is_err()
                {
                    return;
                }
                for log in &logs {
                    let note = json!({
                        "jsonrpc": "2.0",
                        "method": "eth_subscription",
                        "params": {"subscription": subscription, "result": log}
                    });
                    if socket.send(Message::Text(note.to_string())).await.is_err() {
                        return;
                    }
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                if socket.send(Message::Pong(payload)).await.is_err() {
                    return;
                }
            }
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

async fn assert_later_liquidation_survives(
    rpc_url: &str,
    log_path: &str,
    attacker: Value,
    later: Value,
) {
    let decoded_attacker = decode_log(&attacker);
    assert!(
        decoded_attacker.liquidatedCollateralAmount > decoded_attacker.debtToCover,
        "attacker log must take the bonus branch"
    );
    let decoded_later = decode_log(&later);
    assert_eq!(decoded_later.debtToCover, U256::from(LATER_DEBT));
    assert_eq!(
        decoded_later.liquidatedCollateralAmount,
        U256::from(LATER_COLLATERAL)
    );

    let pool = address(0x55);
    let monitor = Arc::new(
        LiquidationMonitor::new(rpc_url, pool, 100, true, Some(log_path.to_string()))
            .await
            .expect("monitor connects to the test rpc"),
    );
    let running = Arc::clone(&monitor);
    let task = tokio::spawn(async move { running.start_monitoring().await });

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let events = monitor.get_recent_events(10).await;
        let recorded = events.iter().any(|event| {
            event.debt_to_cover == U256::from(LATER_DEBT)
                && event.liquidated_collateral_amount == U256::from(LATER_COLLATERAL)
        });
        if recorded || task.is_finished() || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    if task.is_finished() {
        match task.await {
            Ok(Ok(())) => panic!("monitor returned and stopped watching for later liquidations"),
            Ok(Err(err)) => {
                panic!("monitor stopped with an error before later liquidations: {err}")
            }
            Err(err) => {
                panic!("monitor aborted while handling an attacker-supplied liquidation log: {err}")
            }
        }
    }

    let events = monitor.get_recent_events(10).await;
    assert!(
        events.iter().any(|event| {
            event.debt_to_cover == U256::from(LATER_DEBT)
                && event.liquidated_collateral_amount == U256::from(LATER_COLLATERAL)
        }),
        "later liquidation was not recorded; stats stopped. events={events:?}"
    );

    let file = std::fs::read_to_string(log_path).unwrap_or_default();
    let kept = file.lines().any(|line| {
        serde_json::from_str::<liquidation_bot::monitoring::LiquidationEvent>(line)
            .map(|event| {
                event.debt_to_cover == U256::from(LATER_DEBT)
                    && event.liquidated_collateral_amount == U256::from(LATER_COLLATERAL)
            })
            .unwrap_or(false)
    });
    assert!(
        kept,
        "jsonl event log does not contain the later liquidation. file={file:?}"
    );
}

async fn http_case(attacker: Value) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let later = later_log();
    let state = RpcTranscript::new(vec![attacker.clone(), later.clone()]);
    tokio::spawn(serve_http(listener, Arc::clone(&state)));
    let log_path = std::env::temp_dir().join(format!("liquidation-monitor-http-{port}.jsonl"));
    let _ = std::fs::remove_file(&log_path);
    let path = log_path.to_string_lossy().into_owned();
    assert_later_liquidation_survives(&format!("http://127.0.0.1:{port}"), &path, attacker, later)
        .await;
    let _ = std::fs::remove_file(&log_path);
}

async fn ws_case(attacker: Value) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let later = later_log();
    tokio::spawn(serve_ws(listener, vec![attacker.clone(), later.clone()]));
    let log_path = std::env::temp_dir().join(format!("liquidation-monitor-ws-{port}.jsonl"));
    let _ = std::fs::remove_file(&log_path);
    let path = log_path.to_string_lossy().into_owned();
    assert_later_liquidation_survives(&format!("ws://127.0.0.1:{port}"), &path, attacker, later)
        .await;
    let _ = std::fs::remove_file(&log_path);
}

#[tokio::test]
async fn http_poll_keeps_later_liquidation_after_zero_debt() {
    http_case(attacker_log(U256::ZERO, U256::from(1u64))).await;
}

#[tokio::test]
async fn http_poll_keeps_later_liquidation_after_zero_debt_and_max_collateral() {
    http_case(attacker_log(U256::ZERO, U256::MAX)).await;
}

#[tokio::test]
async fn websocket_keeps_later_liquidation_after_zero_debt() {
    ws_case(attacker_log(U256::ZERO, U256::from(1u64))).await;
}

#[tokio::test]
async fn websocket_keeps_later_liquidation_after_zero_debt_and_max_collateral() {
    ws_case(attacker_log(U256::ZERO, U256::MAX)).await;
}
