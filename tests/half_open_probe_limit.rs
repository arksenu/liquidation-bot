//! Half-open recovery must admit one liquidation probe, then reject every
//! further probe until that probe's gap has elapsed.
//!
//! These tests follow the call sequence used by both workers in `LiquidationBot`:
//! the priority processor (`run_liquidation_processor`) and the event processor
//! (`run_event_processor`). Each worker asks `is_liquidation_allowed` and, only
//! when that returns true, proceeds to execution. A non-successful attempt
//! records `record_liquidation_attempt(false, ...)` and does not call
//! `record_test_liquidation`. A denied attempt records the blocked attempt and
//! moves on to the next user.
//!
//! The assertions are the recovery limit itself. They fail while a second
//! lookup can still be granted before the attempt is recorded, and while a
//! failed or blocked attempt leaves another user free to proceed.

use alloy_primitives::U256;
use liquidation_bot::circuit_breaker::{CircuitBreaker, CircuitBreakerState};
use liquidation_bot::config::{AssetLoadingMethod, BotConfig};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Barrier;

/// 2x the 20 Gwei baseline used by the breaker. Below any reasonable gas-spike cap.
fn normal_gas_wei() -> U256 {
    U256::from(40_000_000_000u64)
}

fn recovery_config() -> BotConfig {
    BotConfig {
        rpc_url: "http://127.0.0.1:8545".to_string(),
        ws_url: "ws://127.0.0.1:8546".to_string(),
        private_key: "placeholder".to_string(),
        liquidator_contract: None,
        min_profit_threshold: U256::from(1u64),
        gas_price_multiplier: 2,
        target_user: None,
        database_url: "sqlite::memory:".to_string(),
        health_factor_threshold: U256::from(1_100_000_000_000_000_000u64),
        monitoring_interval_secs: 5,
        asset_loading_method: AssetLoadingMethod::Hardcoded,
        at_risk_scan_limit: None,
        full_rescan_interval_minutes: 60,
        archive_zero_debt_users: false,
        zero_debt_cooldown_hours: 24,
        safe_health_factor_threshold: U256::from(10_000_000_000_000_000_000u128),
        circuit_breaker_enabled: true,
        // Wide caps so a single probe is not itself a flood or a gas spike.
        // The per-minute flood rule must not be what stops the second probe.
        max_price_volatility_threshold: 50.0,
        max_liquidations_per_minute: 10_000,
        circuit_breaker_monitoring_window_secs: 1,
        circuit_breaker_cooldown_secs: 1,
        min_gas_price_multiplier: 1,
        max_gas_price_multiplier: 100,
        ws_fast_path_enabled: true,
    }
}

/// Trip the flood rule, then wait until the breaker is half-open and the
/// triggering attempts have aged out of the monitoring window. That is the
/// recovery state both workers see after the default cooldown.
async fn open_then_half_open() -> Arc<CircuitBreaker> {
    let breaker = Arc::new(CircuitBreaker::new(recovery_config()));

    for _ in 0..200 {
        breaker
            .record_liquidation_attempt(true, Some(normal_gas_wei()))
            .await
            .unwrap();
    }
    assert_eq!(
        breaker.get_state(),
        CircuitBreakerState::Open,
        "flood of attempts should open the breaker before recovery is tested"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while breaker.get_state() != CircuitBreakerState::HalfOpen {
        assert!(
            Instant::now() < deadline,
            "breaker did not enter half-open after cooldown, state={:?}",
            breaker.get_state()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Cooldown equals the monitoring window on the defaults this config scales.
    // Wait out the window so recovery is not still sitting on the original flood.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        breaker.get_state(),
        CircuitBreakerState::HalfOpen,
        "recovery must still be half-open before any probe is attempted"
    );
    breaker
}

/// One worker's decision for a single queued user.
///
/// Returns how many submissions this decision grants. A granted decision is
/// counted once for the send the worker is about to perform, and again if a
/// second lookup of the same allow check — still before the attempt is
/// recorded — also grants a send.
async fn decide_one_user(breaker: &CircuitBreaker) -> usize {
    let state_before = breaker.get_state();
    if !breaker.is_liquidation_allowed() {
        breaker.record_blocked_liquidation();
        breaker
            .record_liquidation_attempt(false, None)
            .await
            .unwrap();
        return 0;
    }

    let mut granted = 1;
    if breaker.is_liquidation_allowed() {
        granted += 1;
    }

    let liquidation_succeeded = false;
    breaker
        .record_liquidation_attempt(liquidation_succeeded, Some(normal_gas_wei()))
        .await
        .unwrap();
    // Both workers call record_test_liquidation only after a successful execution.
    if state_before == CircuitBreakerState::HalfOpen && liquidation_succeeded {
        breaker.record_test_liquidation();
    }
    granted
}

async fn drain_queue(breaker: Arc<CircuitBreaker>, users: usize) -> usize {
    let mut granted = 0;
    for _ in 0..users {
        granted += decide_one_user(&breaker).await;
    }
    granted
}

#[tokio::test]
async fn second_allow_lookup_does_not_grant_another_half_open_probe() {
    let breaker = open_then_half_open().await;

    assert!(
        breaker.is_liquidation_allowed(),
        "half-open recovery must allow the single probe"
    );
    assert!(
        !breaker.is_liquidation_allowed(),
        "a second lookup before the probe is recorded must not also be granted, state={:?}",
        breaker.get_state()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn priority_and_event_workers_cannot_both_take_the_probe() {
    let breaker = open_then_half_open().await;
    let barrier = Arc::new(Barrier::new(2));

    let claim = |breaker: Arc<CircuitBreaker>, barrier: Arc<Barrier>| async move {
        barrier.wait().await;
        breaker.is_liquidation_allowed()
    };

    let (priority_granted, event_granted) = tokio::join!(
        claim(breaker.clone(), barrier.clone()),
        claim(breaker.clone(), barrier.clone()),
    );

    let grants = usize::from(priority_granted) + usize::from(event_granted);
    assert_eq!(
        grants, 1,
        "priority worker granted={priority_granted}, event worker granted={event_granted}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_probes_do_not_admit_the_rest_of_the_queue() {
    let breaker = open_then_half_open().await;
    let barrier = Arc::new(Barrier::new(2));

    let run = |breaker: Arc<CircuitBreaker>, barrier: Arc<Barrier>| async move {
        barrier.wait().await;
        drain_queue(breaker, 30).await
    };

    let (priority_grants, event_grants) = tokio::join!(
        run(breaker.clone(), barrier.clone()),
        run(breaker.clone(), barrier.clone()),
    );
    let grants = priority_grants + event_grants;

    assert_eq!(
        grants, 1,
        "half-open recovery granted {grants} liquidation submissions (priority={priority_grants}, event={event_grants}) before the flood cap; state={:?}",
        breaker.get_state()
    );
}
