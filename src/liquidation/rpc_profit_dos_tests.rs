//! Security property: account data returned by the configured RPC must not abort
//! the liquidation task. A health factor below 1 and a debt whose ether amount
//! does not fit in 128 bits is still a well-formed `getUserAccountData` result.
//! The scanner stores that result and the profit check formats it. That check
//! has to return to the caller, and a later ordinary account must still be
//! priced.

use super::{opportunity, profitability};
use crate::database::{self, DatabasePool};
use crate::events::BotEvent;
use crate::models::{HardhatArtifact, LiquidationResult, NotNeededReason};
use crate::monitoring::scanner;
use alloy_contract::Interface;
use alloy_dyn_abi::{DynSolValue, FunctionExt};
use alloy_primitives::{keccak256, Address, U256};
use alloy_provider::ProviderBuilder;
use alloy_transport::BoxTransport;
use dashmap::DashMap;
use futures::FutureExt;
use parking_lot::RwLock as SyncRwLock;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";
const WETH: &str = "0x4200000000000000000000000000000000000006";
const MALICIOUS_USER: &str = "0x1111111111111111111111111111111111111111";
const NORMAL_USER: &str = "0x2222222222222222222222222222222222222222";

fn selector(signature: &str) -> [u8; 4] {
    let digest = keccak256(signature.as_bytes());
    let mut out = [0u8; 4];
    out.copy_from_slice(&digest[..4]);
    out
}

fn whole_eth(wei: U256) -> U256 {
    wei / U256::from(10u64).pow(U256::from(18u32))
}

/// Debt large enough that half of it (the close factor the profit check formats)
/// is still more ether than a `u128` can hold.
fn oversized_debt() -> U256 {
    let one_eth = U256::from(10u64).pow(U256::from(18u32));
    let min_eth_that_does_not_fit = U256::from(u128::MAX) + U256::from(1u8);
    min_eth_that_does_not_fit
        .saturating_mul(one_eth)
        .saturating_mul(U256::from(4u8))
}

fn account_data(debt: U256, health_factor: U256) -> String {
    let words = [
        U256::from(1u64),
        debt,
        U256::ZERO,
        U256::from(8000u64),
        U256::from(7500u64),
        health_factor,
    ];
    let mut encoded = String::from("0x");
    for word in words {
        encoded.push_str(&format!("{word:064x}"));
    }
    encoded
}

fn pool_abi() -> alloy_json_abi::JsonAbi {
    let artifact_str =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/abi/L2Pool.json")).unwrap();
    let artifact: HardhatArtifact = serde_json::from_str(&artifact_str).unwrap();
    artifact.abi
}

fn encode_output(abi: &alloy_json_abi::JsonAbi, name: &str, values: &[DynSolValue]) -> String {
    let function = abi
        .function(name)
        .unwrap()
        .first()
        .unwrap_or_else(|| panic!("missing {name}"));
    let bytes = function
        .abi_encode_output(values)
        .unwrap_or_else(|error| panic!("encode {name}: {error}"));
    format!("0x{}", alloy_primitives::hex::encode(bytes))
}

/// Asset 0 is both collateral (bit 0) and debt (bit 1), and it is the only reserve.
fn encoded_user_views(abi: &alloy_json_abi::JsonAbi) -> (String, String) {
    let weth: Address = WETH.parse().unwrap();
    let configuration = encode_output(
        abi,
        "getUserConfiguration",
        &[DynSolValue::Tuple(vec![DynSolValue::Uint(
            U256::from(3u64),
            256,
        )])],
    );
    let reserves = encode_output(
        abi,
        "getReservesList",
        &[DynSolValue::Array(vec![DynSolValue::Address(weth)])],
    );
    (configuration, reserves)
}

fn decode_call_input(tx: &Value) -> Option<Vec<u8>> {
    let raw = tx.get("input").or_else(|| tx.get("data"))?;
    let hex_str = if let Some(text) = raw.as_str() {
        text
    } else {
        raw.get("input")?.as_str()?
    };
    let stripped = hex_str.strip_prefix("0x").unwrap_or(hex_str);
    alloy_primitives::hex::decode(stripped).ok()
}

fn call_user(data: &[u8]) -> Option<Address> {
    if data.len() < 36 {
        return None;
    }
    Some(Address::from_slice(&data[16..36]))
}

struct RpcScript {
    malicious_user: Address,
    normal_user: Address,
    oversized_debt: U256,
    user_configuration: String,
    reserves_list: String,
    served_oversized_account: AtomicBool,
}

impl RpcScript {
    fn reply(&self, method: &str, params: &Value) -> Value {
        match method {
            "eth_chainId" => json!("0x2105"),
            "eth_gasPrice" => json!("0x3b9aca00"),
            "eth_blockNumber" => json!("0x1"),
            "net_version" => json!("8453"),
            "eth_call" => {
                let tx = params
                    .as_array()
                    .and_then(|items| items.first())
                    .cloned()
                    .unwrap_or(Value::Null);
                let data = decode_call_input(&tx).unwrap_or_default();
                let selector_bytes = data.get(..4).unwrap_or(&[]);
                if selector_bytes == selector("getUserAccountData(address)") {
                    let user = call_user(&data).unwrap_or(Address::ZERO);
                    if user == self.malicious_user {
                        self.served_oversized_account
                            .store(true, Ordering::SeqCst);
                        json!(account_data(
                            self.oversized_debt,
                            U256::from(500_000_000_000_000_000u64)
                        ))
                    } else if user == self.normal_user {
                        json!(account_data(
                            U256::from(10u64) * U256::from(10u64).pow(U256::from(18u32)),
                            U256::from(900_000_000_000_000_000u64)
                        ))
                    } else {
                        json!("0x")
                    }
                } else if selector_bytes == selector("getUserConfiguration(address)") {
                    json!(self.user_configuration)
                } else if selector_bytes == selector("getReservesList()") {
                    json!(self.reserves_list)
                } else {
                    json!("0x")
                }
            }
            _ => json!("0x0"),
        }
    }
}

async fn read_one_request(stream: &mut TcpStream, pending: &mut Vec<u8>) -> Option<Vec<u8>> {
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(header_end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&pending[..header_end]);
            let mut length = 0usize;
            for line in header.lines() {
                if let Some(value) = line
                    .split_once(':')
                    .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map(|(_, value)| value.trim())
                {
                    length = value.parse().unwrap_or(0);
                }
            }
            let body_at = header_end + 4;
            let total = body_at + length;
            while pending.len() < total {
                let read = stream.read(&mut tmp).await.ok()?;
                if read == 0 {
                    return None;
                }
                pending.extend_from_slice(&tmp[..read]);
            }
            let body = pending[body_at..total].to_vec();
            pending.drain(..total);
            return Some(body);
        }
        let read = stream.read(&mut tmp).await.ok()?;
        if read == 0 {
            return None;
        }
        pending.extend_from_slice(&tmp[..read]);
    }
}

async fn serve_connection(mut stream: TcpStream, script: Arc<RpcScript>) {
    let mut pending = Vec::new();
    while let Some(body) = read_one_request(&mut stream, &mut pending).await {
        let request: Value = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(_) => break,
        };
        let response = if let Some(batch) = request.as_array() {
            let replies: Vec<Value> = batch
                .iter()
                .map(|item| {
                    let method = item.get("method").and_then(|m| m.as_str()).unwrap_or("");
                    let params = item.get("params").cloned().unwrap_or(Value::Null);
                    let id = item.get("id").cloned().unwrap_or(Value::Null);
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": script.reply(method, &params),
                    })
                })
                .collect();
            serde_json::to_vec(&replies).unwrap_or_default()
        } else {
            let method = request.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let params = request.get("params").cloned().unwrap_or(Value::Null);
            let id = request.get("id").cloned().unwrap_or(Value::Null);
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": script.reply(method, &params),
            }))
            .unwrap_or_default()
        };
        let header = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
            response.len()
        );
        if stream.write_all(header.as_bytes()).await.is_err()
            || stream.write_all(&response).await.is_err()
        {
            break;
        }
    }
}

async fn start_rpc(script: Arc<RpcScript>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let script = Arc::clone(&script);
                    tokio::spawn(serve_connection(stream, script));
                }
                Err(_) => break,
            }
        }
    });
    format!("http://{address}")
}

fn enable_info_logs() {
    // The trading process formats these amounts from `info!` events.
    // `.env.example` and the setup docs set RUST_LOG=info, which is the level
    // that builds those events. With tracing's log feature disabled, a lower
    // filter never evaluates the conversion.
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .with_writer(std::io::sink)
        .try_init();
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panic payload was not a string".to_string())
}

struct Harness {
    provider: Arc<alloy_provider::RootProvider<BoxTransport>>,
    pool: alloy_contract::ContractInstance<
        BoxTransport,
        Arc<alloy_provider::RootProvider<BoxTransport>>,
    >,
    db: DatabasePool,
    rpc_url: String,
    assets: std::collections::HashMap<Address, crate::models::LiquidationAssetConfig>,
}

async fn harness(rpc_url: &str) -> Harness {
    let url = url::Url::parse(rpc_url).unwrap();
    let provider = Arc::new(ProviderBuilder::new().on_http(url).boxed());
    let interface = Interface::new(pool_abi());
    let pool_address: Address = POOL.parse().unwrap();
    let pool = interface.connect(pool_address, Arc::clone(&provider));
    let db_path = std::env::temp_dir().join(format!(
        "liquidation-profit-dos-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    // `mode=rwc` is sqlx's create-if-missing flag. Without it the pool
    // refuses to open a database file that does not already exist.
    let db = database::init_database(&format!("sqlite://{}?mode=rwc", db_path.display()))
        .await
        .unwrap();
    Harness {
        provider,
        pool,
        db,
        rpc_url: rpc_url.to_string(),
        assets: crate::liquidation::init_base_mainnet_assets(),
    }
}

async fn scan_user(harness: &Harness, user: Address) -> eyre::Result<Option<BotEvent>> {
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let positions = Arc::new(DashMap::new());
    let processing = Arc::new(SyncRwLock::new(HashSet::new()));
    scanner::update_user_position(
        Arc::clone(&harness.provider),
        &harness.pool,
        &harness.db,
        positions,
        processing,
        event_tx,
        U256::from(1_100_000_000_000_000_000u64),
        user,
        None,
        None,
        None,
    )
    .await?;
    Ok(event_rx.try_recv().ok())
}

async fn price_stored_position(
    harness: &Harness,
    user: Address,
) -> eyre::Result<crate::models::LiquidationOpportunity> {
    let position = database::get_user_position(&harness.db, user)
        .await?
        .expect("stored position");
    let weth: Address = WETH.parse().unwrap();
    let weth_config = harness.assets.get(&weth).expect("weth config");
    profitability::calculate_liquidation_profitability(
        Arc::clone(&harness.provider),
        &position,
        weth_config,
        weth_config,
        U256::from(1u64),
    )
    .await
}

async fn run_product_handler(harness: &Harness, user: Address) -> eyre::Result<LiquidationResult> {
    opportunity::handle_liquidation_opportunity(
        Arc::clone(&harness.provider),
        &harness.db,
        user,
        U256::from(1u64),
        None,
        None,
        &harness.pool,
        &harness.assets,
        &harness.rpc_url,
    )
    .await
}

#[tokio::test]
async fn oversized_account_debt_does_not_abort_liquidation() {
    enable_info_logs();

    let malicious_user: Address = MALICIOUS_USER.parse().unwrap();
    let normal_user: Address = NORMAL_USER.parse().unwrap();
    let (user_configuration, reserves_list) = encoded_user_views(&pool_abi());
    let script = Arc::new(RpcScript {
        malicious_user,
        normal_user,
        oversized_debt: oversized_debt(),
        user_configuration,
        reserves_list,
        served_oversized_account: AtomicBool::new(false),
    });
    let rpc_url = start_rpc(Arc::clone(&script)).await;
    let harness = harness(&rpc_url).await;

    let scanned = tokio::time::timeout(
        Duration::from_secs(15),
        AssertUnwindSafe(scan_user(&harness, malicious_user)).catch_unwind(),
    )
    .await
    .expect("scanner timed out");
    let scanned = match scanned {
        Ok(result) => result,
        Err(payload) => panic!(
            "scanner aborted on oversized account data: {}",
            panic_text(payload)
        ),
    };

    assert!(
        script
            .served_oversized_account
            .load(Ordering::SeqCst),
        "the RPC never returned the oversized account data"
    );

    let stored = database::get_user_position(&harness.db, malicious_user)
        .await
        .unwrap();
    if let Some(stored) = stored {
        if let Ok(Some(BotEvent::LiquidationOpportunity(queued))) = &scanned {
            assert_eq!(*queued, malicious_user);
        }
        assert!(
            whole_eth(stored.total_debt_base) > U256::from(u128::MAX),
            "stored debt ether amount fits in u128, so the profit conversion was not exercised"
        );
        assert!(
            stored.health_factor < U256::from(1_000_000_000_000_000_000u64)
                && stored.health_factor > U256::ZERO,
            "stored health factor is not liquidatable"
        );

        let handled = tokio::time::timeout(
            Duration::from_secs(15),
            AssertUnwindSafe(run_product_handler(&harness, malicious_user)).catch_unwind(),
        )
        .await
        .expect("liquidation handler timed out");
        let handled = match handled {
            Ok(result) => result.expect("handler returned an error after accepting the position"),
            Err(payload) => panic!(
                "liquidation handler aborted the task: {}",
                panic_text(payload)
            ),
        };
        match handled {
            LiquidationResult::NotNeeded(
                NotNeededReason::UserNotFound
                | NotNeededReason::NoCollateral
                | NotNeededReason::NoDebt,
            ) => panic!("handler returned before pricing the stored position: {handled:?}"),
            LiquidationResult::Executed(_)
            | LiquidationResult::Failed(_)
            | LiquidationResult::NotNeeded(_) => {}
        }

        // Same stored position, through the profit function the handler calls.
        // A handler that skips pricing must not be the only thing that stays up
        // while this function still aborts.
        let priced = tokio::time::timeout(
            Duration::from_secs(15),
            AssertUnwindSafe(price_stored_position(&harness, malicious_user)).catch_unwind(),
        )
        .await
        .expect("profit calculation timed out");
        if let Err(payload) = priced {
            panic!(
                "profit calculation aborted the task: {}",
                panic_text(payload)
            );
        }
    }

    let normal_scan = tokio::time::timeout(
        Duration::from_secs(15),
        AssertUnwindSafe(scan_user(&harness, normal_user)).catch_unwind(),
    )
    .await
    .expect("normal scan timed out");
    let normal_scan = match normal_scan {
        Ok(result) => result.expect("ordinary account data was rejected"),
        Err(payload) => panic!(
            "scanner aborted on ordinary account data: {}",
            panic_text(payload)
        ),
    };
    assert!(
        matches!(normal_scan, Some(BotEvent::LiquidationOpportunity(user)) if user == normal_user),
        "ordinary liquidatable account was not queued: {normal_scan:?}"
    );
    let priced = tokio::time::timeout(
        Duration::from_secs(15),
        AssertUnwindSafe(price_stored_position(&harness, normal_user)).catch_unwind(),
    )
    .await
    .expect("ordinary profit calculation timed out");
    match priced {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => panic!("ordinary profit calculation failed: {error}"),
        Err(payload) => panic!(
            "ordinary profit calculation aborted: {}",
            panic_text(payload)
        ),
    }
}

#[tokio::test]
async fn ordinary_account_debt_is_priced_without_aborting() {
    enable_info_logs();
    let normal_user: Address = NORMAL_USER.parse().unwrap();
    let (user_configuration, reserves_list) = encoded_user_views(&pool_abi());
    let script = Arc::new(RpcScript {
        malicious_user: MALICIOUS_USER.parse().unwrap(),
        normal_user,
        oversized_debt: oversized_debt(),
        user_configuration,
        reserves_list,
        served_oversized_account: AtomicBool::new(false),
    });
    let rpc_url = start_rpc(script).await;
    let harness = harness(&rpc_url).await;

    let scanned = scan_user(&harness, normal_user)
        .await
        .expect("ordinary account data was rejected");
    assert!(
        matches!(scanned, Some(BotEvent::LiquidationOpportunity(user)) if user == normal_user),
        "ordinary liquidatable account was not queued: {scanned:?}"
    );
    price_stored_position(&harness, normal_user)
        .await
        .expect("ordinary debt must price without aborting");
    let handled = run_product_handler(&harness, normal_user)
        .await
        .expect("handler must return for an ordinary position");
    assert!(
        !matches!(
            handled,
            LiquidationResult::NotNeeded(
                NotNeededReason::UserNotFound
                    | NotNeededReason::NoCollateral
                    | NotNeededReason::NoDebt
            )
        ),
        "handler returned before pricing: {handled:?}"
    );
}
