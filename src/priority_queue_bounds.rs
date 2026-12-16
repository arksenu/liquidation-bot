//! Security tests for the priority liquidation pipeline.
//!
//! These tests fail while a priority backlog can grow without a limit and
//! while an account that is already waiting is enqueued again. They pass when
//! pending liquidation work stays bounded under the RPC responses exercised
//! here and each waiting account is admitted at most once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use alloy_primitives::{Address, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_signer_local::PrivateKeySigner;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use crate::config::AssetLoadingMethod;
use crate::database::save_user_position;
use crate::events::BotEvent;
use crate::liquidation::LiquidationExecutor;
use crate::models::{LiquidationOpportunity, UserPosition};
use crate::monitoring::{handle_log_event, run_periodic_scan, start_event_monitoring};
use crate::BotConfig;

use super::LiquidationBot;

const POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";
const WETH: &str = "0x4200000000000000000000000000000000000006";
const USDC: &str = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913";

/// One attack wave. Two waves of distinct liquidatable accounts are reported
/// while the worker is not draining. Pending work has to saturate: the second
/// wave must add strictly fewer jobs than the first wave retained. An uncapped
/// queue retains both waves in full (the difference equals the first wave).
const ATTACK_WAVE: u32 = 1024;

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct RpcState {
    block: AtomicU64,
    serve_logs: AtomicBool,
    logs: Mutex<Vec<serde_json::Value>>,
    account_data: String,
    account_calls: AtomicU64,
    receipt_calls: AtomicU64,
    delay_gas_price: AtomicBool,
}

impl RpcState {
    fn new(account_data: String) -> Self {
        Self {
            block: AtomicU64::new(1),
            serve_logs: AtomicBool::new(false),
            logs: Mutex::new(Vec::new()),
            account_data,
            account_calls: AtomicU64::new(0),
            receipt_calls: AtomicU64::new(0),
            delay_gas_price: AtomicBool::new(false),
        }
    }
}

fn addr(n: u32) -> Address {
    let mut bytes = [0u8; 20];
    bytes[0] = 0x11;
    bytes[16..].copy_from_slice(&n.to_be_bytes());
    Address::from(bytes)
}

fn word_hex(value: impl AsRef<[u8]>) -> String {
    let value = value.as_ref();
    let mut out = [0u8; 32];
    out[32 - value.len()..].copy_from_slice(value);
    format!("0x{}", alloy_primitives::hex::encode(out))
}

fn liquidatable_account_data() -> String {
    let mut raw = [0u8; 192];
    raw[16..32].copy_from_slice(&10u128.pow(18).to_be_bytes());
    raw[32 + 31] = 1; // non-zero debt
    // health factor 0.5e18, below 1.0 and above 0
    raw[160 + 16..192].copy_from_slice(&500_000_000_000_000_000u128.to_be_bytes());
    format!("0x{}", alloy_primitives::hex::encode(raw))
}

fn user_log(user: Address, index: u64) -> serde_json::Value {
    serde_json::json!({
        "address": POOL,
        "topics": [word_hex([1u8]), word_hex(user.as_slice())],
        "data": "0x",
        "blockHash": word_hex([0x22u8]),
        "blockNumber": "0x2",
        "transactionHash": word_hex(index.to_be_bytes()),
        "transactionIndex": "0x0",
        "logIndex": format!("0x{index:x}"),
        "removed": false,
    })
}

async fn serve(listener: TcpListener, state: Arc<RpcState>) {
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(conn) => conn,
            Err(_) => continue,
        };
        let state = state.clone();
        tokio::spawn(async move {
            let _ = handle_connection(socket, state).await;
        });
    }
}

async fn handle_connection(mut socket: TcpStream, state: Arc<RpcState>) -> std::io::Result<()> {
    let _ = socket.set_nodelay(true);
    loop {
        let request = match read_http_body(&mut socket).await? {
            Some(body) => body,
            None => return Ok(()),
        };
        if request.is_empty() {
            let _ = write_bytes(&mut socket, b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
            return Ok(());
        }
        let response_json = answer_rpc(&request, &state).await;
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
            response_json.len()
        );
        socket.write_all(header.as_bytes()).await?;
        socket.write_all(&response_json).await?;
    }
}

async fn read_http_body(socket: &mut TcpStream) -> std::io::Result<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(header_end) = find_subsequence(&buf, b"\r\n\r\n") {
            let header_text = String::from_utf8_lossy(&buf[..header_end]);
            if !header_text.starts_with("POST ") {
                return Ok(None);
            }
            let length = content_length(&header_text).unwrap_or(0);
            let body_at = header_end + 4;
            if buf.len() >= body_at + length {
                return Ok(Some(buf[body_at..body_at + length].to_vec()));
            }
        }
        let n = socket.read(&mut tmp).await?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > 8 * 1024 * 1024 {
            return Ok(None);
        }
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|window| window == needle)
}

fn content_length(headers: &str) -> Option<usize> {
    headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse().ok()
        } else {
            None
        }
    })
}

async fn write_bytes(socket: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    socket.write_all(bytes).await
}

async fn answer_rpc(body: &[u8], state: &RpcState) -> Vec<u8> {
    let parsed: serde_json::Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => {
            return br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}"#.to_vec();
        }
    };
    if let Some(batch) = parsed.as_array() {
        let mut out = Vec::with_capacity(batch.len());
        for item in batch {
            out.push(answer_one(item, state).await);
        }
        serde_json::to_vec(&out).unwrap_or_else(|_| b"[]".to_vec())
    } else {
        serde_json::to_vec(&answer_one(&parsed, state).await).unwrap_or_else(|_| b"{}".to_vec())
    }
}

async fn answer_one(req: &serde_json::Value, state: &RpcState) -> serde_json::Value {
    let id = req.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
    let result = match method {
        "eth_chainId" => serde_json::json!("0x2105"),
        "net_version" => serde_json::json!("8453"),
        "web3_clientVersion" => serde_json::json!("priority-queue-test"),
        "eth_blockNumber" => {
            let n = state.block.fetch_add(1, Ordering::SeqCst);
            serde_json::json!(format!("0x{n:x}"))
        }
        "eth_gasPrice" | "eth_maxPriorityFeePerGas" => {
            if state.delay_gas_price.load(Ordering::SeqCst) {
                // Hold the worker inside the gas-price read the processor does
                // before a liquidation. The task is aborted by the test.
                tokio::time::sleep(Duration::from_secs(120)).await;
            }
            serde_json::json!("0x3b9aca00")
        }
        "eth_getTransactionCount" | "eth_getBalance" | "eth_estimateGas" => serde_json::json!("0x1"),
        "eth_getTransactionReceipt" => {
            state.receipt_calls.fetch_add(1, Ordering::SeqCst);
            serde_json::Value::Null
        }
        "eth_getCode" => serde_json::json!("0x"),
        "eth_getLogs" => {
            if state.serve_logs.load(Ordering::SeqCst) {
                let logs = state.logs.lock().expect("logs").clone();
                serde_json::Value::Array(logs)
            } else {
                serde_json::json!([])
            }
        }
        "eth_call" => {
            let raw = req.to_string();
            if raw.contains("bf92857c") {
                state.account_calls.fetch_add(1, Ordering::SeqCst);
                serde_json::Value::String(state.account_data.clone())
            } else {
                serde_json::json!("0x")
            }
        }
        _ => serde_json::Value::Null,
    };
    serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn test_config(rpc_url: &str, circuit_breaker_enabled: bool) -> BotConfig {
    std::env::set_var("RPC_URL", rpc_url);
    std::env::set_var("WS_URL", rpc_url);
    std::env::set_var("PRIVATE_KEY", "placeholder");
    std::env::remove_var("WS_FAST_PATH");
    std::env::remove_var("MONITORING_INTERVAL_SECS");
    std::env::remove_var("LIQUIDATION_REAL_EXECUTION");
    std::env::remove_var("AT_RISK_SCAN_LIMIT");
    let mut config = BotConfig::from_env().expect("config from environment");
    // Keep the parsed fast-path default. Stretch the scan intervals so each
    // arm of the scanner runs once (its first tick) and then waits.
    config.monitoring_interval_secs = 100_000;
    config.full_rescan_interval_minutes = 100_000;
    config.asset_loading_method = AssetLoadingMethod::Hardcoded;
    config.archive_zero_debt_users = false;
    // Unset, this flag is false and the processor skips every account before
    // doing RPC. The documented production setup turns it on so liquidations run.
    config.circuit_breaker_enabled = circuit_breaker_enabled;
    // In-memory SQLite. sqlx 0.7 does not create a file unless mode=rwc is set.
    config.database_url = "sqlite::memory:".to_string();
    config
}

fn position(user: Address) -> UserPosition {
    UserPosition {
        address: user,
        total_collateral_base: U256::from(10u128.pow(18)),
        total_debt_base: U256::from(1u64),
        available_borrows_base: U256::ZERO,
        current_liquidation_threshold: U256::from(8000u64),
        ltv: U256::from(7000u64),
        health_factor: U256::from(500_000_000_000_000_000u128),
        last_updated: chrono::Utc::now(),
        is_at_risk: true,
    }
}

async fn build_bot(rpc_url: &str, circuit_breaker_enabled: bool) -> LiquidationBot<impl Provider> {
    let config = test_config(rpc_url, circuit_breaker_enabled);
    let url = url::Url::parse(rpc_url).expect("rpc url");
    let provider = Arc::new(ProviderBuilder::new().on_http(url).boxed());
    let signer = PrivateKeySigner::random();
    LiquidationBot::new(provider, config, signer)
        .await
        .expect("bot initialization against the local RPC")
}

fn opportunity(user: Address) -> LiquidationOpportunity {
    LiquidationOpportunity {
        user,
        collateral_asset: WETH.parse().unwrap(),
        debt_asset: USDC.parse().unwrap(),
        debt_to_cover: U256::from(1u64),
        expected_collateral_received: U256::from(1u64),
        liquidation_bonus: U256::ZERO,
        flash_loan_fee: U256::ZERO,
        gas_cost: U256::ZERO,
        swap_slippage: U256::ZERO,
        estimated_profit: U256::from(1u64),
        profit_threshold_met: true,
    }
}

async fn decode_log(value: serde_json::Value) -> alloy_rpc_types::Log {
    serde_json::from_value(value).expect("pool log decoded by the same JSON shape the RPC returns")
}

fn count_jobs(jobs: &[Address]) -> HashMap<Address, usize> {
    let mut counts = HashMap::new();
    for job in jobs {
        *counts.entry(*job).or_insert(0) += 1;
    }
    counts
}

#[tokio::test]
async fn priority_backlog_stays_bounded_when_rpc_reports_liquidatable_accounts() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _ = tracing_subscriber::fmt()
        .with_env_filter("error")
        .with_test_writer()
        .try_init();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let rpc_url = format!("http://127.0.0.1:{port}");
    let state = Arc::new(RpcState::new(liquidatable_account_data()));
    tokio::spawn(serve(listener, state.clone()));

    let bot = Arc::new(build_bot(&rpc_url, true).await);
    let pool = POOL.parse::<Address>().unwrap();
    let priority = if bot.config.ws_fast_path_enabled {
        Some(bot.priority_liquidation_tx.clone())
    } else {
        None
    };

    // Receipt polling is the stall the single worker hits after a profit check.
    // The local RPC never returns a receipt, so this call stays inside
    // wait_for_confirmation while the rest of the test admits more accounts.
    let executor = LiquidationExecutor::new(
        bot.provider.clone(),
        PrivateKeySigner::random(),
        Address::repeat_byte(0x42),
        crate::liquidation::init_base_mainnet_assets(),
        rpc_url.clone(),
    )
    .expect("executor");
    let mut confirmation = tokio::spawn(async move {
        executor
            .execute_liquidation(&opportunity(addr(9)))
            .await
    });
    tokio::select! {
        finished = &mut confirmation => {
            panic!("receipt wait returned before the polling loop could block the worker: {finished:?}");
        }
        _ = tokio::time::sleep(Duration::from_secs(3)) => {}
    }
    assert!(
        state.receipt_calls.load(Ordering::SeqCst) >= 1,
        "confirmation polling never asked the RPC for a receipt"
    );

    // Pool logs from the RPC are the fast path's source of accounts.
    let logged_users: Vec<Address> = (1..4).map(addr).collect();
    *state.logs.lock().expect("logs") = logged_users
        .iter()
        .enumerate()
        .map(|(i, user)| user_log(*user, i as u64 + 1))
        .collect();
    state.serve_logs.store(true, Ordering::SeqCst);
    start_event_monitoring(
        bot.provider.clone(),
        bot.ws_provider.clone(),
        &bot.config.ws_url,
        bot.event_tx.clone(),
        priority.clone(),
    )
    .await
    .expect("polling monitor");

    let logged_deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let queued = {
            let rx = bot.priority_liquidation_rx.lock().await;
            rx.len()
        };
        if queued >= logged_users.len() || Instant::now() >= logged_deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    state.serve_logs.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;

    let from_logs = drain_backlog(&bot).await;
    let log_counts = count_jobs(&from_logs);
    for user in &logged_users {
        assert!(
            log_counts.get(user).copied().unwrap_or(0) >= 1,
            "pool log for {user:?} never reached the priority pipeline"
        );
    }

    // Periodic scanner: the same at-risk set is checked by the regular pass
    // and the full rescan. Both passes currently enqueue every liquidatable
    // account, and the fast path enqueues them again.
    let seeded: Vec<Address> = (20..24).map(addr).collect();
    for user in &seeded {
        save_user_position(&bot.db_pool, &position(*user))
            .await
            .expect("seed position");
    }
    // Block the single priority worker on its next gas-price read. Further
    // accounts stay queued until that call returns.
    state.delay_gas_price.store(true, Ordering::SeqCst);
    let worker_bot = bot.clone();
    let worker = tokio::spawn(async move {
        let _ = worker_bot.run_liquidation_processor().await;
    });

    let calls_before = state.account_calls.load(Ordering::SeqCst);
    let scan_provider = bot.provider.clone();
    let scan_db = bot.db_pool.clone();
    let scan_events = bot.event_tx.clone();
    let scan_config = bot.config.clone();
    let scan_positions = bot.user_positions.clone();
    let scan_priority = priority.clone();
    let scan = tokio::spawn(async move {
        let _ = run_periodic_scan(
            scan_provider,
            pool,
            scan_db,
            scan_events,
            scan_config,
            HashMap::new(),
            scan_positions,
            scan_priority,
        )
        .await;
    });
    let scan_deadline = Instant::now() + Duration::from_secs(8);
    while state.account_calls.load(Ordering::SeqCst) - calls_before < (seeded.len() * 2) as u64
        && Instant::now() < scan_deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    scan.abort();
    let health_checks = state.account_calls.load(Ordering::SeqCst) - calls_before;
    assert!(
        health_checks >= (seeded.len() * 2) as u64,
        "expected the regular scan and the full rescan to both read account data, saw {health_checks} health checks"
    );

    for user in &seeded {
        handle_log_event(
            decode_log(user_log(*user, 100)).await,
            &bot.event_tx,
            &priority,
            &bot.provider,
            pool,
        )
        .await
        .expect("fast path");
    }

    worker.abort();
    let _ = worker.await;

    let queued = drain_backlog(&bot).await;
    let counts = count_jobs(&queued);
    for user in &seeded {
        let copies = counts.get(user).copied().unwrap_or(0);
        assert!(
            copies <= 1,
            "liquidatable account {user:?} was still waiting {copies} times while the worker was busy with one account; backlog={queued:?}"
        );
    }
    let still_waiting = counts.values().filter(|copies| **copies == 1).count();
    // The worker may already have taken one account out of the queue.
    assert!(
        still_waiting + 1 >= seeded.len(),
        "priority pipeline kept only {still_waiting} of {} liquidatable accounts",
        seeded.len()
    );

    // Distinct accounts, two waves, worker still blocked in receipt polling.
    let mut next_user = 1_000u32;
    let first = admit_wave(&bot, &priority, pool, next_user, ATTACK_WAVE).await;
    next_user += ATTACK_WAVE;
    let second = admit_wave(&bot, &priority, pool, next_user, ATTACK_WAVE).await;
    let added = second.saturating_sub(first);
    assert!(
        first >= 1,
        "priority pipeline refused every liquidatable account"
    );
    assert!(
        added < first,
        "priority backlog grew with the second wave of {ATTACK_WAVE} new accounts ({first} pending after the first wave, {second} after the second). The single worker is still blocked waiting for a receipt and cannot drain this."
    );

    assert!(
        !confirmation.is_finished(),
        "receipt wait finished; the worker stall this test relies on did not last through admission"
    );
    confirmation.abort();
}

async fn admit_wave(
    bot: &LiquidationBot<impl Provider>,
    priority: &Option<tokio::sync::mpsc::UnboundedSender<Address>>,
    pool: Address,
    start: u32,
    count: u32,
) -> usize {
    for offset in 0..count {
        let user = addr(start + offset);
        handle_log_event(
            decode_log(user_log(user, u64::from(start + offset))).await,
            &bot.event_tx,
            priority,
            &bot.provider,
            pool,
        )
        .await
        .expect("fast path wave");
    }
    // Drop bookkeeping events so only liquidation admissions are counted,
    // including the fallback path used when a priority send is refused.
    backlog_len(bot).await
}

async fn drain_backlog(bot: &LiquidationBot<impl Provider>) -> Vec<Address> {
    let mut jobs = Vec::new();
    {
        let mut rx = bot.priority_liquidation_rx.lock().await;
        while let Ok(user) = rx.try_recv() {
            jobs.push(user);
        }
    }
    {
        let mut rx = bot.event_rx.lock().await;
        while let Ok(event) = rx.try_recv() {
            if let BotEvent::LiquidationOpportunity(user) = event {
                jobs.push(user);
            }
        }
    }
    jobs
}

async fn backlog_len(bot: &LiquidationBot<impl Provider>) -> usize {
    let priority_len = {
        let rx = bot.priority_liquidation_rx.lock().await;
        rx.len()
    };
    let mut opportunities = 0usize;
    {
        let mut rx = bot.event_rx.lock().await;
        let mut keep = Vec::new();
        while let Ok(event) = rx.try_recv() {
            match event {
                BotEvent::LiquidationOpportunity(user) => {
                    opportunities += 1;
                    // Count it, but do not put it back: a refused priority send
                    // that was copied onto this channel is retained work.
                    let _ = user;
                }
                other => keep.push(other),
            }
        }
        for event in keep {
            let _ = bot.event_tx.send(event);
        }
    }
    priority_len + opportunities
}
