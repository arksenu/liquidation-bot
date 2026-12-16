//! Security tests for the liquidation hot-wallet fee.
//!
//! The product asks its JSON-RPC endpoint for a gas price while deciding that a
//! liquidation is profitable, then asks again when it signs the transaction.
//! These tests stand up that endpoint and check the fee the signed transaction
//! actually authorizes. A later read must not be able to raise that fee above
//! the cost the profitability decision accepted.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy_primitives::{Address, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_signer_local::PrivateKeySigner;
use chrono::Utc;

use crate::liquidation::{
    calculate_liquidation_profitability, validate_liquidation_opportunity, LiquidationExecutor,
};
use crate::models::{LiquidationAssetConfig, LiquidationOpportunity, UserPosition};

/// Largest multiple of the accepted gas cost a broadcast transaction may authorize.
/// A same-quote competitive bump and a gas limit of the same order fit under this.
/// An attacker-supplied price that replaces the quote used for the profit check does not.
const ACCEPTED_COST_MULTIPLE: u64 = 10;

/// One ETH. The attack quote is chosen so a 500_000 gas legacy transaction at
/// twice that quote is payable from a wallet holding this much and can spend it.
const HOT_WALLET_WEI: u128 = 1_000_000_000_000_000_000;

/// Gas price returned while the bot samples gas and while it prices the liquidation.
const CHEAP_GAS_PRICE_WEI: u128 = 1;

/// Gas price returned once the bot is signing. `2 * this * 500_000` equals [`HOT_WALLET_WEI`].
const SIGNING_GAS_PRICE_WEI: u128 = 1_000_000_000_000;

struct Oracle {
    /// Next gas price the endpoint will report, in wei.
    price_wei: u128,
    methods: Vec<String>,
    /// Raw transaction payloads the endpoint was asked to broadcast.
    submissions: Vec<Vec<u8>>,
}

struct Rpc {
    oracle: Arc<Mutex<Oracle>>,
    url: String,
}

fn placeholder_signer() -> PrivateKeySigner {
    // Placeholder signing key for this test only. It is not a product credential.
    let bytes = [0x42u8; 32];
    PrivateKeySigner::from_bytes(&bytes.into()).expect("placeholder signer")
}

fn start_rpc() -> Rpc {
    let oracle = Arc::new(Mutex::new(Oracle {
        price_wei: CHEAP_GAS_PRICE_WEI,
        methods: Vec::new(),
        submissions: Vec::new(),
    }));
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind rpc");
    let port = listener.local_addr().expect("local addr").port();
    let shared = oracle.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut stream) = conn else { continue };
            let shared = shared.clone();
            std::thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                let _ = serve_connection(&mut stream, &shared);
            });
        }
    });
    Rpc {
        oracle,
        url: format!("http://127.0.0.1:{port}"),
    }
}

fn serve_connection(
    stream: &mut std::net::TcpStream,
    oracle: &Mutex<Oracle>,
) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let n = match stream.read(&mut tmp) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        buf.extend_from_slice(&tmp[..n]);
        while let Some(header_end) = find_subslice(&buf, b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
            let content_length = content_length(&headers);
            let body_start = header_end + 4;
            if buf.len() < body_start + content_length {
                break;
            }
            let body = buf[body_start..body_start + content_length].to_vec();
            buf.drain(..body_start + content_length);
            let response = dispatch_body(&body, oracle);
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                response.len()
            );
            stream.write_all(header.as_bytes())?;
            stream.write_all(&response)?;
            stream.flush()?;
        }
    }
}

fn dispatch_body(body: &[u8], oracle: &Mutex<Oracle>) -> Vec<u8> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}"#
            .to_vec();
    };
    if let Some(batch) = value.as_array() {
        let replies: Vec<serde_json::Value> = batch
            .iter()
            .map(|call| dispatch_call(call, oracle))
            .collect();
        return serde_json::to_vec(&replies).unwrap_or_else(|_| b"[]".to_vec());
    }
    serde_json::to_vec(&dispatch_call(&value, oracle)).unwrap_or_else(|_| b"{}".to_vec())
}

fn dispatch_call(call: &serde_json::Value, oracle: &Mutex<Oracle>) -> serde_json::Value {
    let id = call.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = call
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("")
        .to_string();
    let params = call
        .get("params")
        .cloned()
        .unwrap_or(serde_json::Value::Null);

    let mut guard = oracle.lock().expect("oracle lock");
    guard.methods.push(method.clone());
    let price = guard.price_wei;
    if method == "eth_sendRawTransaction" || method == "eth_sendTransaction" {
        if let Some(raw) = submission_bytes(&method, &params) {
            guard.submissions.push(raw);
        }
    }
    drop(guard);

    let result = match method.as_str() {
        "eth_gasPrice" | "eth_maxPriorityFeePerGas" => json_qty(price),
        "eth_feeHistory" => fee_history(price),
        "eth_getTransactionCount" => serde_json::json!("0x0"),
        "eth_chainId" => serde_json::json!("0x2105"),
        "eth_blockNumber" => serde_json::json!("0x1"),
        "eth_getBlockByNumber" => serde_json::Value::Null,
        // Included, then reverted. The signed fee was already broadcast.
        "eth_getTransactionReceipt" => reverted_receipt(),
        "eth_sendRawTransaction" | "eth_sendTransaction" => {
            serde_json::json!("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        }
        _ => {
            return serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": format!("method {method} is not used by this test")}
            });
        }
    };
    serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn json_qty(wei: u128) -> serde_json::Value {
    serde_json::Value::String(format!("0x{wei:x}"))
}

fn reverted_receipt() -> serde_json::Value {
    serde_json::json!({
        "type": "0x0",
        "status": "0x0",
        "cumulativeGasUsed": "0x7a120",
        "logsBloom": format!("0x{}", "00".repeat(256)),
        "logs": [],
        "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "transactionIndex": "0x0",
        "blockHash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "blockNumber": "0x1",
        "gasUsed": "0x7a120",
        "effectiveGasPrice": "0x1",
        "from": "0x0000000000000000000000000000000000000001",
        "to": "0x1111111111111111111111111111111111111111",
        "contractAddress": null
    })
}

fn fee_history(price: u128) -> serde_json::Value {
    let qty = format!("0x{price:x}");
    serde_json::json!({
        "oldestBlock": "0x1",
        "baseFeePerGas": [qty, qty],
        "gasUsedRatio": [0.5],
        "reward": [[qty]]
    })
}

fn submission_bytes(method: &str, params: &serde_json::Value) -> Option<Vec<u8>> {
    let first = params.as_array()?.first()?;
    if method == "eth_sendRawTransaction" {
        let hex = first.as_str()?;
        return decode_hex(hex);
    }
    // eth_sendTransaction carries the transaction object the node would sign.
    Some(serde_json::to_vec(first).ok()?)
}

fn content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

struct EnvVar {
    key: &'static str,
    previous: Option<String>,
}

impl EnvVar {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var(key).ok();
        // The variables are process-global. This test is the only writer, and the
        // values are restored when the guard drops.
        unsafe { std::env::set_var(key, value) };
        Self { key, previous }
    }
}

impl Drop for EnvVar {
    fn drop(&mut self) {
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn position(debt_wei: u128) -> UserPosition {
    UserPosition {
        address: "0x742d35Cc6635C0532925a3b8D0fDfB4C8f9f3BF4"
            .parse()
            .unwrap(),
        total_collateral_base: U256::from(debt_wei.saturating_mul(2)),
        total_debt_base: U256::from(debt_wei),
        available_borrows_base: U256::ZERO,
        current_liquidation_threshold: U256::from(8000u64),
        ltv: U256::from(7500u64),
        health_factor: U256::from(950_000_000_000_000_000u64),
        last_updated: Utc::now(),
        is_at_risk: true,
    }
}

fn weth() -> LiquidationAssetConfig {
    LiquidationAssetConfig {
        address: "0x4200000000000000000000000000000000000006"
            .parse()
            .unwrap(),
        symbol: "WETH".to_string(),
        decimals: 18,
        asset_id: 0,
        liquidation_bonus: 500,
        is_collateral: true,
        is_borrowable: true,
    }
}

fn usdc() -> LiquidationAssetConfig {
    LiquidationAssetConfig {
        address: "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
            .parse()
            .unwrap(),
        symbol: "USDC".to_string(),
        decimals: 6,
        asset_id: 1,
        liquidation_bonus: 450,
        is_collateral: true,
        is_borrowable: true,
    }
}

fn arm(oracle: &Mutex<Oracle>, price_wei: u128) {
    oracle.lock().expect("oracle lock").price_wei = price_wei;
}

fn take_submissions(oracle: &Mutex<Oracle>) -> Vec<Vec<u8>> {
    std::mem::take(&mut oracle.lock().expect("oracle lock").submissions)
}

fn methods(oracle: &Mutex<Oracle>) -> Vec<String> {
    oracle.lock().expect("oracle lock").methods.clone()
}

/// Run the same sequence the bot runs for one user: sample gas, price the
/// liquidation, and, when the product would execute, sign and broadcast.
async fn liquidate_once(
    rpc: &Rpc,
    signing_price: u128,
) -> (LiquidationOpportunity, Vec<Vec<u8>>, Result<String, String>) {
    let _execution = EnvVar::set("LIQUIDATION_REAL_EXECUTION", "true");
    let _rpc_url = EnvVar::set("RPC_URL", &rpc.url);

    let provider = Arc::new(
        ProviderBuilder::new()
            .on_http(rpc.url.parse().expect("rpc url"))
            .boxed(),
    );
    let collateral = weth();
    let debt = usdc();
    let mut assets = std::collections::HashMap::new();
    assets.insert(collateral.address, collateral.clone());
    assets.insert(debt.address, debt.clone());

    // bot.rs reads the gas price before it handles the opportunity. That read
    // is not allowed to become a stale cheap quote that the signer then replaces.
    arm(&rpc.oracle, CHEAP_GAS_PRICE_WEI);
    provider.get_gas_price().await.expect("bot gas sample");

    arm(&rpc.oracle, CHEAP_GAS_PRICE_WEI);
    let min_profit = U256::from(10_000_000_000_000_000u64); // 0.01 ETH
    let opportunity = calculate_liquidation_profitability(
        provider.clone(),
        &position(10_000_000_000_000_000_000), // 10 ETH debt
        &collateral,
        &debt,
        min_profit,
    )
    .await
    .expect("profitability");

    let submissions = if validate_liquidation_opportunity(&opportunity, min_profit) {
        arm(&rpc.oracle, signing_price);
        let executor = LiquidationExecutor::new(
            provider,
            placeholder_signer(),
            Address::repeat_byte(0x11),
            assets,
            rpc.url.clone(),
        )
        .expect("executor");
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            executor.execute_liquidation(&opportunity),
        )
        .await;
        let submissions = take_submissions(&rpc.oracle);
        let described = match result {
            Ok(Ok(hash)) => Ok(hash),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("timed out waiting for the liquidation broadcast".to_string()),
        };
        return (opportunity, submissions, described);
    } else {
        take_submissions(&rpc.oracle)
    };
    (opportunity, submissions, Ok("not executed".to_string()))
}

fn authorized_fee(payload: &[u8]) -> Result<U256, String> {
    if payload.first() == Some(&b'{') {
        let value: serde_json::Value = serde_json::from_slice(payload)
            .map_err(|error| format!("transaction json: {error}"))?;
        return fee_from_json(&value);
    }
    fee_from_raw_tx(payload)
}

fn fee_from_json(tx: &serde_json::Value) -> Result<U256, String> {
    let gas = json_u256(tx.get("gas").or_else(|| tx.get("gasLimit")))
        .ok_or_else(|| format!("transaction json has no gas limit: {tx}"))?;
    if let Some(max_fee) = json_u256(tx.get("maxFeePerGas")) {
        return Ok(max_fee.saturating_mul(gas));
    }
    let gas_price = json_u256(tx.get("gasPrice"))
        .ok_or_else(|| format!("transaction json has no fee: {tx}"))?;
    Ok(gas_price.saturating_mul(gas))
}

fn json_u256(value: Option<&serde_json::Value>) -> Option<U256> {
    let text = value?.as_str()?;
    let hex = text.strip_prefix("0x").unwrap_or(text);
    if hex.is_empty() {
        return Some(U256::ZERO);
    }
    U256::from_str_radix(hex, 16).ok()
}

fn fee_from_raw_tx(raw: &[u8]) -> Result<U256, String> {
    if raw.is_empty() {
        return Err("empty raw transaction".to_string());
    }
    let (list, price_index, gas_index) = if raw[0] >= 0xc0 {
        (parse_list(raw)?, 1, 2)
    } else if raw[0] == 0x01 {
        (parse_list(&raw[1..])?, 2, 3)
    } else if matches!(raw[0], 0x02 | 0x03 | 0x04) {
        // EIP-1559, EIP-4844, and EIP-7702 all put maxFeePerGas then gasLimit here.
        (parse_list(&raw[1..])?, 3, 4)
    } else {
        return Err(format!(
            "unrecognized transaction type {:#x}: {}",
            raw[0],
            hex_encode(raw)
        ));
    };
    let price = list
        .get(price_index)
        .and_then(rlp_uint)
        .ok_or_else(|| format!("fee field missing in {}", hex_encode(raw)))?;
    let gas = list
        .get(gas_index)
        .and_then(rlp_uint)
        .ok_or_else(|| format!("gas limit missing in {}", hex_encode(raw)))?;
    Ok(price.saturating_mul(gas))
}

#[derive(Debug)]
enum Rlp {
    Bytes(Vec<u8>),
    List(Vec<Rlp>),
}

fn parse_list(input: &[u8]) -> Result<Vec<Rlp>, String> {
    let (item, rest) = parse_rlp(input).ok_or_else(|| format!("rlp: {}", hex_encode(input)))?;
    if !rest.is_empty() {
        return Err(format!("trailing rlp bytes in {}", hex_encode(input)));
    }
    match item {
        Rlp::List(items) => Ok(items),
        Rlp::Bytes(_) => Err(format!("expected an rlp list in {}", hex_encode(input))),
    }
}

fn parse_rlp(input: &[u8]) -> Option<(Rlp, &[u8])> {
    let prefix = *input.first()?;
    if prefix <= 0x7f {
        Some((Rlp::Bytes(vec![prefix]), &input[1..]))
    } else if prefix <= 0xb7 {
        take_bytes(input, 1, (prefix - 0x80) as usize).map(|(data, rest)| (Rlp::Bytes(data), rest))
    } else if prefix <= 0xbf {
        let len_of_len = (prefix - 0xb7) as usize;
        let (len, rest) = take_be_len(input, 1, len_of_len)?;
        take_bytes_from(rest, len).map(|(data, rest)| (Rlp::Bytes(data), rest))
    } else if prefix <= 0xf7 {
        let (payload, rest) = take_bytes(input, 1, (prefix - 0xc0) as usize)?;
        Some((Rlp::List(parse_sequence(&payload)?), rest))
    } else {
        let len_of_len = (prefix - 0xf7) as usize;
        let (len, rest) = take_be_len(input, 1, len_of_len)?;
        let (payload, rest) = take_bytes_from(rest, len)?;
        Some((Rlp::List(parse_sequence(&payload)?), rest))
    }
}

fn parse_sequence(mut payload: &[u8]) -> Option<Vec<Rlp>> {
    let mut items = Vec::new();
    while !payload.is_empty() {
        let (item, rest) = parse_rlp(payload)?;
        items.push(item);
        payload = rest;
    }
    Some(items)
}

fn take_bytes(input: &[u8], at: usize, len: usize) -> Option<(Vec<u8>, &[u8])> {
    let rest = input.get(at..)?;
    take_bytes_from(rest, len)
}

fn take_bytes_from(input: &[u8], len: usize) -> Option<(Vec<u8>, &[u8])> {
    if input.len() < len {
        return None;
    }
    let (data, rest) = input.split_at(len);
    Some((data.to_vec(), rest))
}

fn take_be_len(input: &[u8], at: usize, len_of_len: usize) -> Option<(usize, &[u8])> {
    let rest = input.get(at..)?;
    if rest.len() < len_of_len || len_of_len > 8 {
        return None;
    }
    let mut len = 0usize;
    for byte in &rest[..len_of_len] {
        len = len.checked_shl(8)?.checked_add(*byte as usize)?;
    }
    Some((len, &rest[len_of_len..]))
}

fn rlp_uint(item: &Rlp) -> Option<U256> {
    match item {
        Rlp::Bytes(bytes) => Some(U256::from_be_slice(bytes)),
        Rlp::List(_) => None,
    }
}

fn decode_hex(value: &str) -> Option<Vec<u8>> {
    let hex = value.strip_prefix("0x").unwrap_or(value);
    if hex.len() % 2 != 0 {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).ok())
        .collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::from("0x");
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn assert_decoder_reads_a_known_fee() {
    // RLP list: nonce 0, gas price 2, gas limit 3, 20-byte `to`, value 0,
    // empty data, v/r/s = 1. Authorized fee is 2 * 3.
    let mut raw = vec![0xdd, 0x80, 0x02, 0x03, 0x94];
    raw.extend(std::iter::repeat(0u8).take(20));
    raw.extend([0x80, 0x80, 0x01, 0x01, 0x01]);
    let fee = fee_from_raw_tx(&raw).expect("known legacy transaction");
    assert_eq!(
        fee,
        U256::from(6u64),
        "fee decoder misunderstood a legacy transaction"
    );

    // EIP-1559: type 2, then [chain id, nonce, priority fee, max fee 4, gas 5, ...].
    let typed = vec![0x02, 0xc7, 0x01, 0x80, 0x01, 0x04, 0x05, 0x80, 0x80];
    // payload length check: items 01, 80, 01, 04, 05, 80, 80 = 7 bytes, prefix 0xc0+7=0xc7.
    let fee = fee_from_raw_tx(&typed).expect("known 1559 transaction");
    assert_eq!(
        fee,
        U256::from(20u64),
        "fee decoder misunderstood a 1559 transaction"
    );
}

fn assert_fees_follow_the_accepted_cost(
    label: &str,
    opportunity: &LiquidationOpportunity,
    submissions: &[Vec<u8>],
    execution: &Result<String, String>,
    methods_seen: &[String],
) {
    let accepted = opportunity.gas_cost;
    let bound = accepted.saturating_mul(U256::from(ACCEPTED_COST_MULTIPLE));
    let mut fees = Vec::new();
    for payload in submissions {
        let fee = authorized_fee(payload).unwrap_or_else(|error| {
            panic!(
                "{label}: broadcast a transaction whose fee could not be read ({error}). methods={methods_seen:?} execution={execution:?}"
            )
        });
        fees.push(fee);
        assert!(
            fee <= bound,
            "{label}: broadcast authorizes {fee} wei after the profit check accepted a gas cost of {accepted} wei \
             (bound {bound} wei, {}x). Hot wallet under test holds {HOT_WALLET_WEI} wei. \
             Profit threshold met: {}. Execution: {execution:?}. Methods: {methods_seen:?}. Fees: {fees:?}",
            ACCEPTED_COST_MULTIPLE,
            opportunity.profit_threshold_met,
        );
    }
}

#[tokio::test]
async fn rpc_gas_quote_cannot_raise_the_signed_liquidation_fee() {
    assert_decoder_reads_a_known_fee();

    // Same quote for the profit check and for signing. The broadcast fee has to
    // stay within the cost that quote produced.
    let consistent = start_rpc();
    let (opportunity, submissions, execution) =
        liquidate_once(&consistent, CHEAP_GAS_PRICE_WEI).await;
    assert!(
        opportunity.profit_threshold_met,
        "a 1 wei gas quote on a 10 ETH debt should still look profitable, got cost {} profit {}",
        opportunity.gas_cost, opportunity.estimated_profit
    );
    assert!(
        !submissions.is_empty(),
        "the real execution path did not broadcast. execution={execution:?} methods={:?}",
        methods(&consistent.oracle)
    );
    assert_fees_follow_the_accepted_cost(
        "consistent quote",
        &opportunity,
        &submissions,
        &execution,
        &methods(&consistent.oracle),
    );

    // Profit check and the bot's earlier sample still see the cheap quote.
    // The signing read, and any read after that decision, sees a price that
    // spends a one-ETH hot wallet at the executor's gas limit. The second pass
    // is the fast path trying the same user again after its dedupe window.
    let mut attack_runs = Vec::new();
    for _ in 0..2 {
        let rpc = start_rpc();
        let run = liquidate_once(&rpc, SIGNING_GAS_PRICE_WEI).await;
        let seen = methods(&rpc.oracle);
        attack_runs.push((run, seen));
    }
    let mut violations = Vec::new();
    for (attempt, ((opportunity, submissions, execution), seen)) in attack_runs.iter().enumerate() {
        let accepted = opportunity.gas_cost;
        let bound = accepted.saturating_mul(U256::from(ACCEPTED_COST_MULTIPLE));
        if submissions.is_empty() {
            continue;
        }
        for payload in submissions {
            match authorized_fee(payload) {
                Ok(fee) if fee <= bound => {}
                Ok(fee) => violations.push(format!(
                    "attempt {} authorizes {fee} wei after the profit check accepted {accepted} wei (bound {bound}). profit_met={} execution={execution:?} methods={seen:?}",
                    attempt + 1,
                    opportunity.profit_threshold_met,
                )),
                Err(error) => violations.push(format!(
                    "attempt {} broadcast a transaction whose fee could not be read ({error}). methods={seen:?}",
                    attempt + 1
                )),
            }
        }
    }
    assert!(
        violations.is_empty(),
        "a gas quote read after the profit check raised the signed fee:\n{}",
        violations.join("\n")
    );
}
