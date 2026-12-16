use alloy_primitives::{Address, U256};
use alloy_provider::{Provider, ProviderBuilder, WsConnect};
use alloy_rpc_types::{BlockNumberOrTag, Filter, Log};
use alloy_sol_types::SolEvent;
use chrono::{DateTime, Local, Utc};
use eyre::Result;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::{error, info, warn};

use crate::models::LiquidationCall;

/// Statistics for liquidation monitoring
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LiquidationStats {
    pub total_liquidations: u64,
    pub total_debt_covered: U256,
    pub total_collateral_liquidated: U256,
    pub unique_liquidators: HashMap<Address, u64>,
    pub unique_users_liquidated: HashMap<Address, u64>,
    pub asset_pairs: HashMap<(Address, Address), u64>, // (collateral, debt) -> count
    pub hourly_liquidations: HashMap<String, u64>,     // hour string -> count
    pub last_liquidation_time: Option<DateTime<Utc>>,
    pub monitoring_started: DateTime<Utc>,
}

/// Liquidation event details for logging
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub timestamp: DateTime<Utc>,
    pub block_number: u64,
    pub transaction_hash: String,
    pub collateral_asset: Address,
    pub debt_asset: Address,
    pub user: Address,
    pub liquidator: Address,
    pub debt_to_cover: U256,
    pub liquidated_collateral_amount: U256,
    pub receive_atoken: bool,
    pub gas_used: Option<U256>,
    pub effective_gas_price: Option<U256>,
}

/// Main liquidation monitor struct
pub struct LiquidationMonitor {
    provider: Arc<dyn Provider>,
    pool_address: Address,
    stats: Arc<RwLock<LiquidationStats>>,
    events: Arc<RwLock<Vec<LiquidationEvent>>>,
    max_events_stored: usize,
    log_to_file: bool,
    file_path: Option<String>,
}

impl LiquidationMonitor {
    /// Create a new liquidation monitor
    pub async fn new(
        rpc_url: &str,
        pool_address: Address,
        max_events_stored: usize,
        log_to_file: bool,
        file_path: Option<String>,
    ) -> Result<Self> {
        // Try to connect via WebSocket first, fall back to HTTP
        let provider: Arc<dyn Provider> =
            if rpc_url.starts_with("ws://") || rpc_url.starts_with("wss://") {
                let ws_connect = WsConnect::new(rpc_url.to_string());
                let ws_provider = ProviderBuilder::new().on_ws(ws_connect).await?;
                Arc::new(ws_provider.boxed())
            } else {
                let http_provider = ProviderBuilder::new().on_http(rpc_url.parse()?);
                Arc::new(http_provider.boxed())
            };

        let stats = Arc::new(RwLock::new(LiquidationStats {
            monitoring_started: Utc::now(),
            ..Default::default()
        }));

        Ok(Self {
            provider,
            pool_address,
            stats,
            events: Arc::new(RwLock::new(Vec::new())),
            max_events_stored,
            log_to_file,
            file_path,
        })
    }

    /// Start monitoring liquidation events
    pub async fn start_monitoring(&self) -> Result<()> {
        info!(
            "🔍 Starting liquidation monitoring for pool: {}",
            self.pool_address
        );
        info!(
            "📊 Monitoring started at: {}",
            Local::now().format("%Y-%m-%d %H:%M:%S")
        );

        // Create filter for LiquidationCall events
        let event_signature = LiquidationCall::SIGNATURE_HASH;
        let filter = Filter::new()
            .address(self.pool_address)
            .event_signature(event_signature);

        // Try WebSocket first, fall back to polling on error
        match self.monitor_with_websocket(filter.clone()).await {
            Ok(_) => Ok(()),
            Err(_) => {
                info!("WebSocket not available, falling back to HTTP polling");
                self.monitor_with_polling(filter).await
            }
        }
    }

    /// Monitor using WebSocket subscription
    async fn monitor_with_websocket(&self, filter: Filter) -> Result<()> {
        info!("📡 Using WebSocket subscription for real-time monitoring");

        let subscription = self.provider.subscribe_logs(&filter).await?;
        let mut stream = subscription.into_stream();

        info!("✅ Successfully subscribed to LiquidationCall events");

        while let Some(log) = stream.next().await {
            if let Err(e) = self.process_liquidation_log(log).await {
                error!("Error processing liquidation event: {}", e);
            }
        }

        Ok(())
    }

    /// Monitor using HTTP polling
    async fn monitor_with_polling(&self, filter: Filter) -> Result<()> {
        info!("🔄 Using HTTP polling for event monitoring");

        let mut last_block = self.provider.get_block_number().await?;
        let mut poll_interval = interval(Duration::from_secs(12)); // Poll every block (~12s on Base)

        loop {
            poll_interval.tick().await;

            let current_block = match self.provider.get_block_number().await {
                Ok(block) => block,
                Err(e) => {
                    warn!("Failed to get current block number: {}", e);
                    continue;
                }
            };

            if current_block > last_block {
                // Fetch logs for the new blocks
                let from_block = last_block + 1;
                let filter = filter
                    .clone()
                    .from_block(BlockNumberOrTag::Number(from_block))
                    .to_block(BlockNumberOrTag::Number(current_block));

                match self.provider.get_logs(&filter).await {
                    Ok(logs) => {
                        for log in logs {
                            if let Err(e) = self.process_liquidation_log(log).await {
                                error!("Error processing liquidation event: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        error!(
                            "Failed to fetch logs for blocks {}-{}: {}",
                            from_block, current_block, e
                        );
                    }
                }

                last_block = current_block;
            }
        }
    }

    /// Process a liquidation log event
    async fn process_liquidation_log(&self, log: Log) -> Result<()> {
        // Convert alloy_rpc_types::Log to alloy_primitives::Log
        let primitive_log = alloy_primitives::Log {
            address: log.address(),
            data: alloy_primitives::LogData::new_unchecked(
                log.topics().to_vec(),
                log.data().data.clone(),
            ),
        };

        // Decode the LiquidationCall event
        let event = LiquidationCall::decode_log(&primitive_log, true)?;

        let block_number = log.block_number.unwrap_or(0);
        let tx_hash = log.transaction_hash.unwrap_or_default();

        // Create liquidation event record
        let liquidation_event = LiquidationEvent {
            timestamp: Utc::now(),
            block_number,
            transaction_hash: format!("{:?}", tx_hash),
            collateral_asset: event.collateralAsset,
            debt_asset: event.debtAsset,
            user: event.user,
            liquidator: event.liquidator,
            debt_to_cover: event.debtToCover,
            liquidated_collateral_amount: event.liquidatedCollateralAmount,
            receive_atoken: event.receiveAToken,
            gas_used: None, // Can be fetched from transaction receipt if needed
            effective_gas_price: None,
        };

        // Log the liquidation event
        self.log_liquidation(&liquidation_event).await;

        // Update statistics
        self.update_stats(&liquidation_event).await;

        // Store event
        self.store_event(liquidation_event).await;

        Ok(())
    }

    /// Log liquidation details
    async fn log_liquidation(&self, event: &LiquidationEvent) {
        let local_time = Local::now().format("%Y-%m-%d %H:%M:%S");

        info!("🔴 ===== LIQUIDATION DETECTED ===== 🔴");
        info!("⏰ Time: {}", local_time);
        info!("📦 Block: {}", event.block_number);
        info!("🔗 Tx: {}", event.transaction_hash);
        info!("👤 User Liquidated: {:?}", event.user);
        info!("🏦 Liquidator: {:?}", event.liquidator);
        info!("💰 Collateral Asset: {:?}", event.collateral_asset);
        info!("💸 Debt Asset: {:?}", event.debt_asset);
        info!("📉 Debt Covered: {} wei", event.debt_to_cover);
        info!(
            "📊 Collateral Liquidated: {} wei",
            event.liquidated_collateral_amount
        );
        info!("🎯 Receive aToken: {}", event.receive_atoken);

        // Calculate approximate liquidation bonus (if collateral > debt, bonus = difference)
        if event.liquidated_collateral_amount > event.debt_to_cover {
            let bonus = event.liquidated_collateral_amount - event.debt_to_cover;
            let bonus_percent = (bonus * U256::from(10000)) / event.debt_to_cover;
            info!(
                "💎 Liquidation Bonus: ~{}% (approximate)",
                bonus_percent / U256::from(100)
            );
        }

        info!("=====================================\n");

        // Optionally log to file
        if self.log_to_file {
            if let Some(ref path) = self.file_path {
                self.write_to_file(event, path).await;
            }
        }
    }

    /// Write liquidation event to file
    async fn write_to_file(&self, event: &LiquidationEvent, path: &str) {
        use tokio::fs::OpenOptions;
        use tokio::io::AsyncWriteExt;

        let json_line = match serde_json::to_string(event) {
            Ok(json) => json + "\n",
            Err(e) => {
                error!("Failed to serialize event: {}", e);
                return;
            }
        };

        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await
        {
            Ok(file) => file,
            Err(e) => {
                error!("Failed to open log file: {}", e);
                return;
            }
        };

        if let Err(e) = file.write_all(json_line.as_bytes()).await {
            error!("Failed to write to log file: {}", e);
        }
    }

    /// Update statistics
    async fn update_stats(&self, event: &LiquidationEvent) {
        let mut stats = self.stats.write().await;

        // Update basic counters
        stats.total_liquidations += 1;
        stats.total_debt_covered = stats.total_debt_covered + event.debt_to_cover;
        stats.total_collateral_liquidated =
            stats.total_collateral_liquidated + event.liquidated_collateral_amount;
        stats.last_liquidation_time = Some(event.timestamp);

        // Update unique liquidators
        *stats
            .unique_liquidators
            .entry(event.liquidator)
            .or_insert(0) += 1;

        // Update unique users liquidated
        *stats.unique_users_liquidated.entry(event.user).or_insert(0) += 1;

        // Update asset pairs
        let pair = (event.collateral_asset, event.debt_asset);
        *stats.asset_pairs.entry(pair).or_insert(0) += 1;

        // Update hourly statistics
        let hour_key = event.timestamp.format("%Y-%m-%d %H:00").to_string();
        *stats.hourly_liquidations.entry(hour_key).or_insert(0) += 1;
    }

    /// Store event in memory
    async fn store_event(&self, event: LiquidationEvent) {
        let mut events = self.events.write().await;
        events.push(event);

        // Keep only the last N events
        if events.len() > self.max_events_stored {
            let drain_count = events.len() - self.max_events_stored;
            events.drain(0..drain_count);
        }
    }

    /// Get current statistics
    pub async fn get_stats(&self) -> LiquidationStats {
        self.stats.read().await.clone()
    }

    /// Get recent events
    pub async fn get_recent_events(&self, limit: usize) -> Vec<LiquidationEvent> {
        let events = self.events.read().await;
        let start = if events.len() > limit {
            events.len() - limit
        } else {
            0
        };
        events[start..].to_vec()
    }

    /// Print statistics summary
    pub async fn print_stats_summary(&self) {
        let stats = self.stats.read().await;
        let runtime = Utc::now().signed_duration_since(stats.monitoring_started);
        let hours = runtime.num_hours();
        let minutes = runtime.num_minutes() % 60;

        info!("\n📊 ===== LIQUIDATION STATISTICS ===== 📊");
        info!("⏱️  Monitoring Duration: {}h {}m", hours, minutes);
        info!("📈 Total Liquidations: {}", stats.total_liquidations);

        if stats.total_liquidations > 0 {
            info!("💰 Total Debt Covered: {} wei", stats.total_debt_covered);
            info!(
                "🏦 Total Collateral Liquidated: {} wei",
                stats.total_collateral_liquidated
            );
            info!("👥 Unique Liquidators: {}", stats.unique_liquidators.len());
            info!(
                "🎯 Unique Users Liquidated: {}",
                stats.unique_users_liquidated.len()
            );

            // Show top liquidators
            if !stats.unique_liquidators.is_empty() {
                info!("\n🏆 Top Liquidators:");
                let mut liquidators: Vec<_> = stats.unique_liquidators.iter().collect();
                liquidators.sort_by(|a, b| b.1.cmp(a.1));
                for (addr, count) in liquidators.iter().take(5) {
                    info!("   {:?}: {} liquidations", addr, count);
                }
            }

            // Show most common asset pairs
            if !stats.asset_pairs.is_empty() {
                info!("\n💱 Most Common Asset Pairs:");
                let mut pairs: Vec<_> = stats.asset_pairs.iter().collect();
                pairs.sort_by(|a, b| b.1.cmp(a.1));
                for ((collateral, debt), count) in pairs.iter().take(5) {
                    info!(
                        "   Collateral: {:?} -> Debt: {:?}: {} times",
                        collateral, debt, count
                    );
                }
            }

            // Calculate average liquidation frequency
            if hours > 0 {
                let avg_per_hour = stats.total_liquidations as f64 / hours as f64;
                info!(
                    "\n⚡ Average Frequency: {:.2} liquidations/hour",
                    avg_per_hour
                );
            }

            if let Some(last_time) = stats.last_liquidation_time {
                info!(
                    "🕐 Last Liquidation: {}",
                    last_time.format("%Y-%m-%d %H:%M:%S UTC")
                );
            }
        } else {
            info!("ℹ️  No liquidations detected yet");
        }

        info!("=====================================\n");
    }

    /// Start periodic stats reporting
    pub async fn start_stats_reporting(self: Arc<Self>, interval_minutes: u64) {
        tokio::spawn(async move {
            let mut interval = interval(Duration::from_secs(interval_minutes * 60));
            loop {
                interval.tick().await;
                self.print_stats_summary().await;
            }
        });
    }
}

#[cfg(test)]
mod statistic_map_bounds {
    //! Security property: a configured event cap must bound memory used for
    //! liquidation statistics while the monitor keeps ingesting logs.
    //!
    //! `hourly_liquidations` is keyed by the process clock (`%Y-%m-%d %H:00`),
    //! not by fields of the log, so a single test run cannot force a distinct
    //! hour per event. That map is left to the same cap assertion only as a
    //! regression check; it is not how this attack grows memory.
    //!
    //! `analyze_historical_events` decodes logs but does not update these maps.

    use super::*;
    use crate::models::LiquidationCall;
    use alloy_primitives::{Address, B256};
    use alloy_sol_types::SolEvent;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const EVENT_CAP: usize = 4;
    const DISTINCT_LOGS: usize = 24;

    fn address_at(prefix: u8, n: u64) -> Address {
        let mut bytes = [0u8; 20];
        bytes[0] = prefix;
        bytes[12..].copy_from_slice(&n.to_be_bytes());
        Address::from(bytes)
    }

    fn attacker_logs(pool: Address, count: usize) -> Vec<Log> {
        (0..count)
            .map(|i| {
                let i = i as u64;
                let typed = alloy_primitives::Log {
                    address: pool,
                    data: LiquidationCall {
                        collateralAsset: address_at(0x11, i),
                        debtAsset: address_at(0x22, i),
                        user: address_at(0x33, i),
                        debtToCover: U256::from(1u64),
                        liquidatedCollateralAmount: U256::from(1u64),
                        liquidator: address_at(0x44, i),
                        receiveAToken: false,
                    },
                };
                let encoded = LiquidationCall::encode_log(&typed);
                let mut tx_hash = [0u8; 32];
                tx_hash[24..].copy_from_slice(&i.wrapping_add(1).to_be_bytes());
                Log {
                    inner: encoded,
                    block_hash: Some(B256::ZERO),
                    block_number: Some(2),
                    block_timestamp: None,
                    transaction_hash: Some(B256::from(tx_hash)),
                    transaction_index: Some(i),
                    log_index: Some(i),
                    removed: false,
                }
            })
            .collect()
    }

    fn logs_json(pool: Address, count: usize) -> String {
        let logs = attacker_logs(pool, count);
        serde_json::to_string(&logs).expect("serialize logs")
    }

    /// Map cardinality may include one aggregate overflow slot past the event cap.
    fn map_cardinality_limit(event_cap: usize) -> usize {
        event_cap.saturating_add(1)
    }

    fn assert_statistics_bounded(
        stats: &LiquidationStats,
        events: &[LiquidationEvent],
        event_cap: usize,
    ) {
        let limit = map_cardinality_limit(event_cap);
        assert!(
            stats.total_liquidations > event_cap as u64,
            "the monitor ingested only {} liquidation logs, which does not exceed the event cap of {}",
            stats.total_liquidations,
            event_cap
        );
        assert!(
            events.len() <= event_cap,
            "stored events grew to {} past the configured cap {}",
            events.len(),
            event_cap
        );
        assert!(
            stats.unique_liquidators.len() <= limit,
            "unique liquidator map retained {} keys after the event cap of {} (limit {})",
            stats.unique_liquidators.len(),
            event_cap,
            limit
        );
        assert!(
            stats.unique_users_liquidated.len() <= limit,
            "unique user map retained {} keys after the event cap of {} (limit {})",
            stats.unique_users_liquidated.len(),
            event_cap,
            limit
        );
        assert!(
            stats.asset_pairs.len() <= limit,
            "asset pair map retained {} keys after the event cap of {} (limit {})",
            stats.asset_pairs.len(),
            event_cap,
            limit
        );
        assert!(
            stats.hourly_liquidations.len() <= limit,
            "hourly liquidation map retained {} keys after the event cap of {} (limit {})",
            stats.hourly_liquidations.len(),
            event_cap,
            limit
        );
    }

    async fn wait_for_ingestion(monitor: &LiquidationMonitor, expected: u64) -> LiquidationStats {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let stats = monitor.get_stats().await;
            if stats.total_liquidations >= expected || std::time::Instant::now() >= deadline {
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn json_rpc_result(id: &serde_json::Value, result: serde_json::Value) -> String {
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        })
        .to_string()
    }

    fn write_http(stream: &mut TcpStream, body: &str) -> std::io::Result<()> {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes())?;
        stream.flush()
    }

    fn read_http_request(
        stream: &mut TcpStream,
        pending: &mut Vec<u8>,
    ) -> std::io::Result<Option<(String, serde_json::Value)>> {
        let mut tmp = [0u8; 8192];
        loop {
            if let Some(header_end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                let header_bytes = pending[..header_end].to_vec();
                let header = String::from_utf8_lossy(&header_bytes);
                let mut content_length = 0usize;
                for line in header.lines() {
                    let mut parts = line.splitn(2, ':');
                    if let (Some(name), Some(value)) = (parts.next(), parts.next()) {
                        if name.eq_ignore_ascii_case("content-length") {
                            content_length = value.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let body_start = header_end + 4;
                if pending.len() < body_start + content_length {
                    let n = stream.read(&mut tmp)?;
                    if n == 0 {
                        return Ok(None);
                    }
                    pending.extend_from_slice(&tmp[..n]);
                    continue;
                }
                let body = pending[body_start..body_start + content_length].to_vec();
                pending.drain(..body_start + content_length);
                let value: serde_json::Value =
                    serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                let method = value
                    .get("method")
                    .and_then(|m| m.as_str())
                    .unwrap_or("")
                    .to_string();
                return Ok(Some((method, value)));
            }
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Ok(None);
            }
            pending.extend_from_slice(&tmp[..n]);
        }
    }

    fn spawn_http_rpc(logs: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind http rpc");
        let port = listener.local_addr().expect("local addr").port();
        std::thread::spawn(move || {
            let block_calls = Mutex::new(0u32);
            for stream in listener.incoming() {
                let mut stream = match stream {
                    Ok(stream) => stream,
                    Err(_) => continue,
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_nodelay(true);
                let mut pending = Vec::new();
                loop {
                    let request = match read_http_request(&mut stream, &mut pending) {
                        Ok(Some(request)) => request,
                        _ => break,
                    };
                    let (method, value) = request;
                    let id = value.get("id").cloned().unwrap_or(serde_json::Value::Null);
                    let body = if method == "eth_blockNumber" {
                        let mut calls = block_calls.lock().expect("block counter");
                        *calls += 1;
                        let block = if *calls <= 1 { "0x1" } else { "0x2" };
                        json_rpc_result(&id, serde_json::Value::String(block.to_string()))
                    } else if method == "eth_getLogs" {
                        let parsed: serde_json::Value =
                            serde_json::from_str(&logs).expect("logs json");
                        json_rpc_result(&id, parsed)
                    } else {
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {"code": -32601, "message": format!("method {method} not used by this test")}
                        })
                        .to_string()
                    };
                    if write_http(&mut stream, &body).is_err() {
                        break;
                    }
                }
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    fn sha1(message: &[u8]) -> [u8; 20] {
        fn rol(x: u32, n: u32) -> u32 {
            x.rotate_left(n)
        }
        let bit_len = (message.len() as u64).saturating_mul(8);
        let mut data = message.to_vec();
        data.push(0x80);
        while data.len() % 64 != 56 {
            data.push(0);
        }
        data.extend_from_slice(&bit_len.to_be_bytes());
        let mut h = [
            0x6745_2301u32,
            0xEFCD_AB89,
            0x98BA_DCFE,
            0x1032_5476,
            0xC3D2_E1F0,
        ];
        for chunk in data.chunks(64) {
            let mut w = [0u32; 80];
            for i in 0..16 {
                w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
            }
            for i in 16..80 {
                w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
            }
            let mut a = h[0];
            let mut b = h[1];
            let mut c = h[2];
            let mut d = h[3];
            let mut e = h[4];
            for i in 0..80 {
                let (f, k) = match i {
                    0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                    20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                    40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                    _ => (b ^ c ^ d, 0xCA62_C1D6),
                };
                let temp = rol(a, 5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(w[i]);
                e = d;
                d = c;
                c = rol(b, 30);
                b = a;
                a = temp;
            }
            h[0] = h[0].wrapping_add(a);
            h[1] = h[1].wrapping_add(b);
            h[2] = h[2].wrapping_add(c);
            h[3] = h[3].wrapping_add(d);
            h[4] = h[4].wrapping_add(e);
        }
        let mut out = [0u8; 20];
        for (i, word) in h.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn base64_encode(data: &[u8]) -> String {
        const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        let mut i = 0;
        while i + 3 <= data.len() {
            let n = ((data[i] as u32) << 16) | ((data[i + 1] as u32) << 8) | data[i + 2] as u32;
            out.push(TABLE[((n >> 18) & 63) as usize] as char);
            out.push(TABLE[((n >> 12) & 63) as usize] as char);
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
            out.push(TABLE[(n & 63) as usize] as char);
            i += 3;
        }
        if i < data.len() {
            let remain = data.len() - i;
            let mut n = (data[i] as u32) << 16;
            if remain == 2 {
                n |= (data[i + 1] as u32) << 8;
            }
            out.push(TABLE[((n >> 18) & 63) as usize] as char);
            out.push(TABLE[((n >> 12) & 63) as usize] as char);
            if remain == 2 {
                out.push(TABLE[((n >> 6) & 63) as usize] as char);
                out.push('=');
            } else {
                out.push('=');
                out.push('=');
            }
        }
        out
    }

    fn websocket_accept(key: &str) -> String {
        let mut material = key.as_bytes().to_vec();
        material.extend_from_slice(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        base64_encode(&sha1(&material))
    }

    fn read_headers(stream: &mut TcpStream) -> std::io::Result<String> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                return Ok(String::from_utf8_lossy(&buf).into_owned());
            }
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "websocket handshake closed",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    fn header_value(headers: &str, name: &str) -> Option<String> {
        for line in headers.lines() {
            let mut parts = line.splitn(2, ':');
            if let (Some(key), Some(value)) = (parts.next(), parts.next()) {
                if key.eq_ignore_ascii_case(name) {
                    return Some(value.trim().to_string());
                }
            }
        }
        None
    }

    fn read_ws_frame(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
        let mut header = [0u8; 2];
        stream.read_exact(&mut header)?;
        let opcode = header[0] & 0x0f;
        let masked = header[1] & 0x80 != 0;
        let mut len = (header[1] & 0x7f) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext)?;
            len = u16::from_be_bytes(ext) as usize;
        } else if len == 127 {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext)?;
            len = u64::from_be_bytes(ext) as usize;
        }
        let mut mask = [0u8; 4];
        if masked {
            stream.read_exact(&mut mask)?;
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload)?;
        if masked {
            for (i, byte) in payload.iter_mut().enumerate() {
                *byte ^= mask[i % 4];
            }
        }
        Ok((opcode, payload))
    }

    fn write_ws_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
        let mut frame = Vec::with_capacity(payload.len() + 10);
        frame.push(0x80 | opcode);
        if payload.len() < 126 {
            frame.push(payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            frame.push(126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        frame.extend_from_slice(payload);
        stream.write_all(&frame)?;
        stream.flush()
    }

    fn spawn_ws_rpc(logs: Vec<serde_json::Value>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ws rpc");
        let port = listener.local_addr().expect("local addr").port();
        std::thread::spawn(move || {
            let stream = listener.incoming().next();
            let mut stream = match stream {
                Some(Ok(stream)) => stream,
                _ => return,
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
            let _ = stream.set_nodelay(true);
            let headers = match read_headers(&mut stream) {
                Ok(headers) => headers,
                Err(_) => return,
            };
            let key = header_value(&headers, "Sec-WebSocket-Key").unwrap_or_default();
            let accept = websocket_accept(&key);
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            if stream.write_all(response.as_bytes()).is_err() {
                return;
            }
            loop {
                let (opcode, payload) = match read_ws_frame(&mut stream) {
                    Ok(frame) => frame,
                    Err(_) => return,
                };
                if opcode == 0x8 {
                    return;
                }
                if opcode == 0x9 {
                    let _ = write_ws_frame(&mut stream, 0xA, &payload);
                    continue;
                }
                if opcode != 0x1 {
                    continue;
                }
                let text = String::from_utf8_lossy(&payload);
                let value: serde_json::Value = match serde_json::from_str(&text) {
                    Ok(value) => value,
                    Err(_) => continue,
                };
                let method = value.get("method").and_then(|m| m.as_str()).unwrap_or("");
                if method != "eth_subscribe" {
                    continue;
                }
                let id = value.get("id").cloned().unwrap_or(serde_json::Value::Null);
                let response = json_rpc_result(&id, serde_json::Value::String("0x1".to_string()));
                if write_ws_frame(&mut stream, 0x1, response.as_bytes()).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(200));
                for log in &logs {
                    let notification = serde_json::json!({
                        "jsonrpc": "2.0",
                        "method": "eth_subscription",
                        "params": {"subscription": "0x1", "result": log}
                    })
                    .to_string();
                    if write_ws_frame(&mut stream, 0x1, notification.as_bytes()).is_err() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                // Keep the socket open so the client can finish reading notifications.
                let _ = read_ws_frame(&mut stream);
                return;
            }
        });
        format!("ws://127.0.0.1:{port}")
    }

    async fn run_monitor_against(
        rpc_url: &str,
        pool: Address,
        log_count: usize,
    ) -> (LiquidationStats, Vec<LiquidationEvent>) {
        let monitor = LiquidationMonitor::new(rpc_url, pool, EVENT_CAP, false, None)
            .await
            .expect("connect monitor to test rpc");
        let monitor = Arc::new(monitor);
        let running = monitor.clone();
        tokio::spawn(async move {
            let _ = running.start_monitoring().await;
        });
        let stats = wait_for_ingestion(monitor.as_ref(), log_count as u64).await;
        let events = monitor.get_recent_events(log_count).await;
        (stats, events)
    }

    #[test]
    fn websocket_accept_matches_rfc6455_vector() {
        assert_eq!(
            websocket_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[tokio::test]
    async fn http_polling_bounds_statistic_maps_to_event_cap() {
        let pool = address_at(0xAA, 1);
        let url = spawn_http_rpc(logs_json(pool, DISTINCT_LOGS));
        let (stats, events) = run_monitor_against(&url, pool, DISTINCT_LOGS).await;
        assert_statistics_bounded(&stats, &events, EVENT_CAP);
    }

    #[tokio::test]
    async fn websocket_subscription_bounds_statistic_maps_to_event_cap() {
        let pool = address_at(0xAA, 2);
        let count = 10;
        let logs: Vec<serde_json::Value> =
            serde_json::from_str(&logs_json(pool, count)).expect("logs");
        let url = spawn_ws_rpc(logs);
        let (stats, events) = run_monitor_against(&url, pool, count).await;
        assert_statistics_bounded(&stats, &events, EVENT_CAP);
    }
}
