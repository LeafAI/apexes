//! Read-only public market shadow mode for native V7 on Demo or Mainnet.
//! Reads zero credentials, zero database URLs, acquires zero ownership leases,
//! and can never submit or cancel an order.

use std::time::{Duration, Instant};

use apexes_core::{
    AssetClass, Instrument, MarketDataProvider, MarketEvent, MarketType, UsdmEnvironment, Venue,
};
use apexes_market_data::{
    futures_demo::BinanceFuturesProvider, futures_demo_history::DemoMarkHistoryReader,
};
use chrono::Utc;
use clap::Args;
use futures::StreamExt;
use rust_decimal::Decimal;
use serde_json::json;

use super::{kill_switch_triggered, print};

#[cfg(test)]
const DAY_MS: i64 = 86_400_000;
const MAX_DURATION_SECONDS: u64 = 3600;
const MAX_EVENTS: u64 = 100_000;
const MAX_STALE_GAP_MS: i64 = 30_000;

#[derive(Args)]
pub(super) struct ShadowArgs {
    /// Explicit product: binance-usdm-demo or binance-usdm-mainnet.
    #[arg(long)]
    product: String,
    /// Perpetual symbol (currently BTCUSDT).
    #[arg(long, default_value = "BTCUSDT")]
    symbol: String,
    /// Bounded observation duration in seconds (1..=3600).
    #[arg(long, default_value_t = 30)]
    duration_seconds: u64,
    /// Bounded maximum admitted market events (1..=100000).
    #[arg(long, default_value_t = 500)]
    max_events: u64,
    /// Optional daily realized loss limit in USDT (> 0) to validate for live parity.
    #[arg(long)]
    max_daily_loss_usdt: Option<Decimal>,
}

/// Exact decimal UTC-day realized loss circuit breaker.
/// Resets cumulative net PnL when the UTC calendar day advances and fails closed
/// once cumulative net PnL <= -limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DailyLossGuard {
    limit_usdt: Decimal,
    utc_day: Option<i64>,
    realized_net_pnl: Decimal,
}

impl DailyLossGuard {
    pub(crate) fn new(limit_usdt: Decimal) -> Result<Self, String> {
        if limit_usdt <= Decimal::ZERO {
            return Err("max-daily-loss-usdt must be strictly positive".into());
        }
        Ok(Self {
            limit_usdt: limit_usdt.normalize(),
            utc_day: None,
            realized_net_pnl: Decimal::ZERO,
        })
    }

    #[cfg(test)]
    pub(crate) fn record_realized_pnl(&mut self, ts_ms: i64, net_pnl: Decimal) {
        let day = ts_ms.div_euclid(DAY_MS);
        match self.utc_day {
            Some(current) if day < current => (), // ignore stale prior-day event
            Some(current) if day == current => {
                self.realized_net_pnl += net_pnl;
            }
            _ => {
                self.utc_day = Some(day);
                self.realized_net_pnl = net_pnl;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn breached(&self, ts_ms: i64) -> bool {
        let day = ts_ms.div_euclid(DAY_MS);
        if self.utc_day == Some(day) {
            self.realized_net_pnl <= -self.limit_usdt
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn daily_net_pnl(&self) -> Decimal {
        self.realized_net_pnl
    }
}

fn validate_args(args: &ShadowArgs) -> Result<(UsdmEnvironment, Option<DailyLossGuard>), String> {
    let env = UsdmEnvironment::from_product(&args.product).map_err(|e| e.to_string())?;
    if args.symbol != "BTCUSDT" {
        return Err("shadow-v7 currently supports only BTCUSDT".into());
    }
    if !(1..=MAX_DURATION_SECONDS).contains(&args.duration_seconds) {
        return Err(format!(
            "duration-seconds must be in 1..={MAX_DURATION_SECONDS}"
        ));
    }
    if !(1..=MAX_EVENTS).contains(&args.max_events) {
        return Err(format!("max-events must be in 1..={MAX_EVENTS}"));
    }
    let guard = match args.max_daily_loss_usdt {
        Some(limit) => Some(DailyLossGuard::new(limit)?),
        None => None,
    };
    Ok((env, guard))
}

fn btc_usdt_instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".to_owned()),
        Some("USDT".to_owned()),
        Decimal::new(1, 1),
        Decimal::new(1, 3),
        Decimal::ONE,
    )
    .expect("valid static BTCUSDT perpetual instrument")
}

pub(super) async fn run(args: ShadowArgs) -> Result<u8, String> {
    let (env, guard) = validate_args(&args)?;
    if kill_switch_triggered(env)? {
        return Err(format!("kill switch active for {}", env.product()));
    }

    let reader = DemoMarkHistoryReader::new_for_environment(env).map_err(|e| e.to_string())?;
    let history = reader.bootstrap().await.map_err(|e| e.to_string())?;
    let warmup_ready = history.has_momentum_warmup();
    let latest_funding = history
        .settled_before(Utc::now().timestamp_millis())
        .map(|f| json!({"time_ms": f.settlement.time_ms, "rate": f.settlement.rate.to_string()}));

    let provider = BinanceFuturesProvider::new(env);
    let instrument = btc_usdt_instrument();
    let mut stream = provider
        .subscribe(&[instrument])
        .await
        .map_err(|e| format!("shadow public feed refused: {e}"))?;

    let deadline = Instant::now() + Duration::from_secs(args.duration_seconds);
    let mut events: u64 = 0;
    let mut trades: u64 = 0;
    let mut ticks: u64 = 0;
    let mut marks: u64 = 0;
    let mut stale_events: u64 = 0;
    let mut last_mark: Option<String> = None;
    let mut last_bid: Option<String> = None;
    let mut last_ask: Option<String> = None;
    let mut stopped_by_kill_switch = false;
    let mut stream_ended = false;

    while events < args.max_events {
        if kill_switch_triggered(env)? {
            stopped_by_kill_switch = true;
            break;
        }
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        match tokio::time::timeout(remaining.min(Duration::from_secs(1)), stream.next()).await {
            Err(_) => continue,
            Ok(None) => {
                stream_ended = true;
                break;
            }
            Ok(Some(event)) => {
                events += 1;
                let now_ms = Utc::now().timestamp_millis();
                match event {
                    MarketEvent::Trade(t) => {
                        trades += 1;
                        if now_ms.saturating_sub(t.timestamp.timestamp_millis()) > MAX_STALE_GAP_MS
                        {
                            stale_events += 1;
                        }
                    }
                    MarketEvent::Tick(t) => {
                        ticks += 1;
                        last_bid = Some(t.bid_price.to_string());
                        last_ask = Some(t.ask_price.to_string());
                        if now_ms.saturating_sub(t.timestamp.timestamp_millis()) > MAX_STALE_GAP_MS
                        {
                            stale_events += 1;
                        }
                    }
                    MarketEvent::MarkPrice(m) => {
                        marks += 1;
                        last_mark = Some(m.mark_price.to_string());
                        if now_ms.saturating_sub(m.timestamp.timestamp_millis()) > MAX_STALE_GAP_MS
                        {
                            stale_events += 1;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    print(json!({
        "mode": "shadow-v7",
        "shadow_only": true,
        "orders_submitted": 0,
        "credentials_read": false,
        "database_accessed": false,
        "product": env.product(),
        "symbol": args.symbol,
        "warmup_ready": warmup_ready,
        "history_contiguous_tail_bars": history.contiguous_tail_bars(),
        "history_missing_bars": history.missing_bars(),
        "latest_settled_funding": latest_funding,
        "events_observed": events,
        "trades": trades,
        "ticks": ticks,
        "marks": marks,
        "stale_events": stale_events,
        "last_bid": last_bid,
        "last_ask": last_ask,
        "last_mark": last_mark,
        "max_daily_loss_usdt": guard.map(|_| args.max_daily_loss_usdt.unwrap().to_string()),
        "stopped_by_kill_switch": stopped_by_kill_switch,
        "stream_ended": stream_ended,
    }))?;
    Ok(if stopped_by_kill_switch || stream_ended {
        1
    } else {
        0
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn daily_loss_guard_rejects_non_positive_limit() {
        assert!(DailyLossGuard::new(Decimal::ZERO).is_err());
        assert!(DailyLossGuard::new(dec!(-10)).is_err());
        assert!(DailyLossGuard::new(dec!(25.5)).is_ok());
    }

    #[test]
    fn daily_loss_guard_triggers_at_exact_limit_and_resets_next_utc_day() {
        let mut g = DailyLossGuard::new(dec!(100)).unwrap();
        let day1 = 1_796_083_200_000_i64; // exact UTC midnight
        g.record_realized_pnl(day1 + 1000, dec!(-40));
        assert!(!g.breached(day1 + 2000));
        g.record_realized_pnl(day1 + 3000, dec!(-60));
        assert!(g.breached(day1 + 4000));
        assert_eq!(g.daily_net_pnl(), dec!(-100));

        // Stale prior-day fill cannot overwrite current day state
        g.record_realized_pnl(day1 - 1000, dec!(500));
        assert!(g.breached(day1 + 5000));

        // Next UTC day resets cleanly
        let day2 = day1 + DAY_MS;
        assert!(!g.breached(day2));
        g.record_realized_pnl(day2 + 1000, dec!(-10));
        assert_eq!(g.daily_net_pnl(), dec!(-10));
        assert!(!g.breached(day2 + 2000));
    }

    #[test]
    fn shadow_args_validate_product_and_bounds() {
        let ok = ShadowArgs {
            product: "binance-usdm-mainnet".into(),
            symbol: "BTCUSDT".into(),
            duration_seconds: 10,
            max_events: 100,
            max_daily_loss_usdt: Some(dec!(50)),
        };
        assert_eq!(validate_args(&ok).unwrap().0, UsdmEnvironment::Mainnet);

        let bad_product = ShadowArgs {
            product: "binance-spot-testnet".into(),
            symbol: "BTCUSDT".into(),
            duration_seconds: 10,
            max_events: 100,
            max_daily_loss_usdt: None,
        };
        assert!(validate_args(&bad_product).is_err());

        let zero_loss = ShadowArgs {
            product: "binance-usdm-demo".into(),
            symbol: "BTCUSDT".into(),
            duration_seconds: 10,
            max_events: 100,
            max_daily_loss_usdt: Some(Decimal::ZERO),
        };
        assert!(validate_args(&zero_loss).is_err());
    }
}
