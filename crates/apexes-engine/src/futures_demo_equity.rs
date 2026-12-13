//! Read-only, in-session V7 accounting derived from committed terminal
//! receipts. No funding inference, authenticated refresh, order creation,
//! recovery or strategy registration. Model equity is not venue equity.
use apexes_market_data::futures_demo_history::{BAR_MS, DemoMarkHistory};
use rust_decimal::Decimal;
use serde::Serialize;

const MAX_CAPTURE_DELAY_MS: i64 = 30_000;
const COOLDOWN_MS: i64 = 12 * 60 * 60 * 1000;
const DRAWDOWN_LIMIT: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoEquityError {
    #[error("V7 equity diagnostic requires the original quiet owned demo session")]
    Scope,
    #[error("V7 equity diagnostic requires a fresh reconciled account projection")]
    Account,
    #[error("V7 settled accounting arithmetic or position episode is inconsistent")]
    Accounting,
    #[error("V7 close valuation unavailable or outside the observation window")]
    History,
    #[error("V7 close valuation would use a fill at or after the selected boundary")]
    FutureFill,
    #[error("V7 equity tracking must begin before the first committed fill")]
    Bootstrap,
    #[error("V7 close boundary already observed or regressed")]
    Duplicate,
    #[error("V7 close equity coverage interrupted; diagnostic cannot resume")]
    Continuity,
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, DemoEquityError> {
    a.checked_add(b)
        .filter(|v| v.checked_sub(a) == Some(b) && v.checked_sub(b) == Some(a))
        .ok_or(DemoEquityError::Accounting)
}

fn sub(a: Decimal, b: Decimal) -> Result<Decimal, DemoEquityError> {
    a.checked_sub(b)
        .filter(|v| v.checked_add(b) == Some(a) && a.checked_sub(*v) == Some(b))
        .ok_or(DemoEquityError::Accounting)
}

/// Cumulative fill-only accounting. Copy-on-validation: the lifecycle
/// commits this together with the verified wallet and position, never
/// during an incomplete fill prefix or an unverified account change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SettledLedger {
    startup_wallet: Decimal,
    realized: Decimal,
    fees: Decimal,
    episode_wallet: Option<Decimal>,
    last_closed_net: Option<Decimal>,
    cooldown_until_ms: Option<i64>,
    fill_count: u64,
    signed_position: Decimal,
    last_fill_ms: Option<i64>,
    funding_enabled: bool,
    funding_net: Decimal,
    funding_count: i64,
    last_funding_observed: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SettledFillDelta {
    pub previous_quantity: Decimal,
    pub next_quantity: Decimal,
    pub previous_wallet: Decimal,
    pub next_wallet: Decimal,
    pub realized: Decimal,
    pub fee: Decimal,
    pub time_ms: i64,
}

impl SettledLedger {
    pub(crate) fn new(startup_wallet: Decimal) -> Self {
        Self {
            startup_wallet,
            realized: Decimal::ZERO,
            fees: Decimal::ZERO,
            episode_wallet: None,
            last_closed_net: None,
            cooldown_until_ms: None,
            fill_count: 0,
            signed_position: Decimal::ZERO,
            last_fill_ms: None,
            funding_enabled: false,
            funding_net: Decimal::ZERO,
            funding_count: 0,
            last_funding_observed: None,
        }
    }

    pub(crate) fn enable_funding(&mut self) -> Result<(), DemoEquityError> {
        if self.funding_enabled || self.fill_count != 0 || !self.signed_position.is_zero() {
            return Err(DemoEquityError::Bootstrap);
        }
        self.funding_enabled = true;
        Ok(())
    }

    pub(crate) fn apply_funding(
        &mut self,
        record: &apexes_oms::futures_demo_ownership::v7_funding::FundingRecord,
    ) -> Result<(), DemoEquityError> {
        if !self.funding_enabled
            || self.signed_position.is_zero()
            || record.signed_position != self.signed_position
            || self.funding_count.checked_add(1) != Some(record.sequence)
            || i64::try_from(self.fill_count).ok() != Some(record.fill_count)
            || self.wallet()? != record.wallet_before_usdt
            || self.last_fill_ms.is_none_or(|t| t >= record.settlement_ms)
            || self
                .last_funding_observed
                .is_some_and(|t| t >= record.settlement_ms)
            || record.observed_at_ms < record.settlement_ms
        {
            return Err(DemoEquityError::Accounting);
        }
        let mut next = *self;
        next.funding_net = add(next.funding_net, record.amount_usdt)?;
        next.funding_count = record.sequence;
        next.last_funding_observed = Some(record.observed_at_ms);
        if next.wallet()? != record.wallet_after_usdt || record.wallet_after_usdt < Decimal::ZERO {
            return Err(DemoEquityError::Accounting);
        }
        *self = next;
        Ok(())
    }

    pub(crate) fn apply_fill(&mut self, delta: SettledFillDelta) -> Result<(), DemoEquityError> {
        let SettledFillDelta {
            previous_quantity,
            next_quantity,
            previous_wallet,
            next_wallet,
            realized,
            fee,
            time_ms,
        } = delta;
        if time_ms <= 0
            || self.signed_position != previous_quantity
            || self.last_fill_ms.is_some_and(|last| time_ms < last)
            || self
                .last_funding_observed
                .is_some_and(|last| time_ms <= last)
            || fee < Decimal::ZERO
            || (previous_quantity.is_zero() != self.episode_wallet.is_none())
            || (previous_quantity.is_zero() && next_quantity.is_zero())
            || (previous_quantity > Decimal::ZERO && next_quantity < Decimal::ZERO)
            || (previous_quantity < Decimal::ZERO && next_quantity > Decimal::ZERO)
            || self.wallet()? != previous_wallet
        {
            return Err(DemoEquityError::Accounting);
        }
        let mut next = *self;
        next.realized = add(next.realized, realized)?;
        next.fees = add(next.fees, fee)?;
        next.fill_count = next
            .fill_count
            .checked_add(1)
            .ok_or(DemoEquityError::Accounting)?;
        if next.wallet()? != next_wallet {
            return Err(DemoEquityError::Accounting);
        }
        if previous_quantity.is_zero() {
            next.episode_wallet = Some(previous_wallet);
        }
        if next_quantity.is_zero() {
            let entry_wallet = next
                .episode_wallet
                .take()
                .ok_or(DemoEquityError::Accounting)?;
            let net = sub(next_wallet, entry_wallet)?;
            next.last_closed_net = Some(net);
            if net < Decimal::ZERO {
                let until = time_ms
                    .checked_add(COOLDOWN_MS)
                    .ok_or(DemoEquityError::Accounting)?;
                next.cooldown_until_ms =
                    Some(next.cooldown_until_ms.map_or(until, |p| p.max(until)));
            }
        }
        next.signed_position = next_quantity;
        next.last_fill_ms = Some(time_ms);
        *self = next;
        Ok(())
    }

    pub(crate) fn wallet(self) -> Result<Decimal, DemoEquityError> {
        add(
            sub(add(self.startup_wallet, self.realized)?, self.fees)?,
            self.funding_net,
        )
    }
}

/// The validated input is assembled inside the lifecycle from the same
/// owned account and committed position basis, not from serialized JSON.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CloseInputs {
    pub wallet: Decimal,
    pub position: Decimal,
    pub average_entry: Option<Decimal>,
    pub last_fill_ms: Option<i64>,
    pub boundary_ms: i64,
    pub mark_close: Decimal,
    pub history_observed_ms: i64,
    pub account_received_ms: i64,
    pub evaluated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct V7EquityDiagnostic {
    pub product: &'static str,
    pub symbol: String,
    pub boundary_ms: i64,
    pub evaluated_at_ms: i64,
    pub history_observed_ms: i64,
    pub account_received_ms: i64,
    pub startup_wallet_usdt: Decimal,
    pub settled_wallet_usdt: Decimal,
    pub cumulative_realized_pnl_usdt: Decimal,
    pub cumulative_fees_usdt: Decimal,
    pub cumulative_fill_net_usdt: Decimal,
    pub signed_position: Decimal,
    pub local_average_entry: Option<Decimal>,
    pub completed_mark_close: Decimal,
    pub modeled_unrealized_pnl_usdt: Decimal,
    pub modeled_close_equity_usdt: Decimal,
    pub modeled_peak_equity_usdt: Decimal,
    pub modeled_drawdown_usdt: Decimal,
    pub risk_locked_at_boundary_ms: Option<i64>,
    pub last_closed_episode_net_usdt: Option<Decimal>,
    pub loss_cooldown_until_ms: Option<i64>,
    pub loss_cooldown_active: bool,
    pub committed_fill_count: u64,
    pub committed_funding_count: i64,
    // None is intentional: unsupported income must not be represented
    // as zero funding or silently estimated from a public rate.
    pub authenticated_funding_usdt: Option<Decimal>,
    pub funding_reconciliation_supported: bool,
    pub exchange_equity_verified: bool,
    pub live_execution_authorized: bool,
}

/// Only a complete close from the fixed public history is eligible.
/// Capture time is not backdated to the close. Refuse historical queries
/// or the previous interval if a newer boundary is already eligible.
pub(crate) fn completed_close(
    history: &DemoMarkHistory,
    now: i64,
) -> Result<(i64, Decimal, i64), DemoEquityError> {
    let boundary = history.end_exclusive_ms();
    let observed = history.observed_at_ms();
    let last = history.bars().last().ok_or(DemoEquityError::History)?;
    if boundary <= 0
        || boundary % BAR_MS != 0
        || last.open_ms.checked_add(BAR_MS) != Some(boundary)
        || last.close_ms.checked_add(1) != Some(boundary)
        || last.close <= Decimal::ZERO
        || observed < boundary
        || now < observed
        || now.saturating_sub(boundary) > MAX_CAPTURE_DELAY_MS
    {
        return Err(DemoEquityError::History);
    }
    Ok((boundary, last.close, observed))
}

/// Single lifecycle-local cursor, not a checkpoint or a resume token.
/// Missing an interval permanently invalidates this diagnostic. A stale
/// or rejected observation cannot overwrite the prior peak or risk lock.
#[derive(Debug, Default)]
pub(crate) struct V7EquityTracker {
    last_boundary: Option<i64>,
    peak: Option<Decimal>,
    locked_at: Option<i64>,
    interrupted: bool,
}

impl V7EquityTracker {
    pub(crate) fn restore(
        checkpoint: &crate::futures_demo_v7_checkpoint::Checkpoint,
        ledger: SettledLedger,
    ) -> Result<Self, DemoEquityError> {
        let (boundary, peak, locked, cooldown) = checkpoint.restored_risk();
        let (wallet, position) = checkpoint.restored_account();
        if !ledger.funding_enabled
            || ledger.signed_position != position
            || ledger.wallet()? != wallet
            || ledger.cooldown_until_ms != cooldown
            || (position.is_zero() && wallet > peak)
            || ledger.last_fill_ms.is_some_and(|t| t >= boundary)
            || ledger.last_funding_observed.is_some_and(|t| t >= boundary)
        {
            return Err(DemoEquityError::Accounting);
        }
        Ok(Self {
            last_boundary: Some(boundary),
            peak: Some(peak),
            locked_at: locked,
            interrupted: false,
        })
    }

    pub(crate) fn observe(
        &mut self,
        symbol: &str,
        ledger: SettledLedger,
        input: CloseInputs,
    ) -> Result<V7EquityDiagnostic, DemoEquityError> {
        use DemoEquityError::*;
        if self.interrupted {
            return Err(Continuity);
        }
        if input.boundary_ms <= 0
            || input.boundary_ms % BAR_MS != 0
            || input.mark_close <= Decimal::ZERO
            || input.history_observed_ms < input.boundary_ms
            || input.evaluated_at_ms < input.history_observed_ms
            || input.evaluated_at_ms < input.account_received_ms
            || input.evaluated_at_ms.saturating_sub(input.boundary_ms) > MAX_CAPTURE_DELAY_MS
        {
            return Err(History);
        }
        if let Some(last) = self.last_boundary {
            if input.boundary_ms <= last {
                return Err(Duplicate);
            }
            if last.checked_add(BAR_MS) != Some(input.boundary_ms) {
                self.interrupted = true;
                return Err(Continuity);
            }
        } else if ledger.fill_count != 0 || !input.position.is_zero() {
            return Err(Bootstrap);
        }
        if input.last_fill_ms.is_some_and(|t| t >= input.boundary_ms) {
            return Err(FutureFill);
        }
        if ledger.wallet()? != input.wallet
            || ledger.signed_position != input.position
            || ledger.last_fill_ms != input.last_fill_ms
            || (input.position.is_zero() != input.average_entry.is_none())
            || (input.position.is_zero() != ledger.episode_wallet.is_none())
            || (ledger.fill_count == 0) != input.last_fill_ms.is_none()
            || ledger
                .last_funding_observed
                .is_some_and(|t| t > input.account_received_ms)
            || input
                .last_fill_ms
                .is_some_and(|t| t > input.account_received_ms)
        {
            return Err(Account);
        }
        let unrealized = if let Some(entry) = input.average_entry {
            if entry <= Decimal::ZERO {
                return Err(Account);
            }
            sub(input.mark_close, entry)?
                .checked_mul(input.position)
                .ok_or(Accounting)?
        } else {
            Decimal::ZERO
        };
        // This is a local basis mark-to-market estimate, not the venue's
        // authenticated unrealized PnL or liquidation calculation.
        let equity = add(input.wallet, unrealized)?;
        let peak = self.peak.unwrap_or(ledger.startup_wallet).max(equity);
        let drawdown = sub(peak, equity)?;
        let locked_at = self
            .locked_at
            .or_else(|| (drawdown >= DRAWDOWN_LIMIT).then_some(input.boundary_ms));
        let fill_net = sub(ledger.realized, ledger.fees)?;
        let report = V7EquityDiagnostic {
            product: "binance-usdm-demo",
            symbol: symbol.to_owned(),
            boundary_ms: input.boundary_ms,
            evaluated_at_ms: input.evaluated_at_ms,
            history_observed_ms: input.history_observed_ms,
            account_received_ms: input.account_received_ms,
            startup_wallet_usdt: ledger.startup_wallet,
            settled_wallet_usdt: input.wallet,
            cumulative_realized_pnl_usdt: ledger.realized,
            cumulative_fees_usdt: ledger.fees,
            cumulative_fill_net_usdt: fill_net,
            signed_position: input.position,
            local_average_entry: input.average_entry,
            completed_mark_close: input.mark_close,
            modeled_unrealized_pnl_usdt: unrealized,
            modeled_close_equity_usdt: equity,
            modeled_peak_equity_usdt: peak,
            modeled_drawdown_usdt: drawdown,
            risk_locked_at_boundary_ms: locked_at,
            last_closed_episode_net_usdt: ledger.last_closed_net,
            loss_cooldown_until_ms: ledger.cooldown_until_ms,
            loss_cooldown_active: ledger
                .cooldown_until_ms
                .is_some_and(|t| input.evaluated_at_ms < t),
            committed_fill_count: ledger.fill_count,
            committed_funding_count: ledger.funding_count,
            authenticated_funding_usdt: ledger.funding_enabled.then_some(ledger.funding_net),
            funding_reconciliation_supported: ledger.funding_enabled,
            exchange_equity_verified: false,
            live_execution_authorized: false,
        };
        self.last_boundary = Some(input.boundary_ms);
        self.peak = Some(peak);
        self.locked_at = locked_at;
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const BOUNDARY: i64 = 1_800_000_000_000 / BAR_MS * BAR_MS;

    fn flat(boundary: i64, wallet: Decimal) -> CloseInputs {
        CloseInputs {
            wallet,
            position: Decimal::ZERO,
            average_entry: None,
            last_fill_ms: None,
            boundary_ms: boundary,
            mark_close: dec!(50000),
            history_observed_ms: boundary + 4000,
            account_received_ms: boundary + 4500,
            evaluated_at_ms: boundary + 5000,
        }
    }

    fn opened(side: i8) -> SettledLedger {
        let mut ledger = SettledLedger::new(dec!(100));
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: Decimal::ZERO,
                next_quantity: Decimal::from(side) * dec!(0.001),
                previous_wallet: dec!(100),
                next_wallet: dec!(99.9),
                realized: Decimal::ZERO,
                fee: dec!(0.1),
                time_ms: BOUNDARY + 10_000,
            })
            .unwrap();
        ledger
    }

    fn position(side: i8, boundary: i64, mark: Decimal) -> CloseInputs {
        CloseInputs {
            position: Decimal::from(side) * dec!(0.001),
            average_entry: Some(dec!(50000)),
            last_fill_ms: Some(BOUNDARY + 10_000),
            mark_close: mark,
            ..flat(boundary, dec!(99.9))
        }
    }

    #[test]
    fn funding_receipt_is_included_in_episode_loss_and_duplicate_refused() {
        use apexes_oms::futures_demo_ownership::v7_funding::FundingRecord;
        let mut ledger = SettledLedger::new(dec!(100));
        ledger.enable_funding().unwrap();
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: Decimal::ZERO,
                next_quantity: dec!(0.001),
                previous_wallet: dec!(100),
                next_wallet: dec!(99.9),
                realized: Decimal::ZERO,
                fee: dec!(0.1),
                time_ms: BOUNDARY + 1000,
            })
            .unwrap();
        let record = FundingRecord {
            sequence: 1,
            owner_sha256: "a".repeat(64),
            epoch: 1,
            session_id: uuid::Uuid::new_v4(),
            transaction_id: 1,
            settlement_ms: BOUNDARY + 10_000,
            observed_at_ms: BOUNDARY + 11_000,
            fill_count: 1,
            signed_position: dec!(0.001),
            amount_usdt: dec!(-0.3),
            wallet_before_usdt: dec!(99.9),
            wallet_after_usdt: dec!(99.6),
        };
        ledger.apply_funding(&record).unwrap();
        assert_eq!(ledger.wallet().unwrap(), dec!(99.6));
        assert!(ledger.apply_funding(&record).is_err());
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: dec!(0.001),
                next_quantity: Decimal::ZERO,
                previous_wallet: dec!(99.6),
                next_wallet: dec!(99.75),
                realized: dec!(0.2),
                fee: dec!(0.05),
                time_ms: BOUNDARY + 15_000,
            })
            .unwrap();
        assert_eq!(ledger.last_closed_net, Some(dec!(-0.25)));
        assert_eq!(ledger.funding_count, 1);
        assert_eq!(
            ledger.cooldown_until_ms,
            Some(BOUNDARY + 15_000 + COOLDOWN_MS)
        );
    }

    #[test]
    fn flat_bootstrap_never_claims_funding_equity_or_execution_verification() {
        let mut tracker = V7EquityTracker::default();
        let r = tracker
            .observe(
                "BTCUSDT",
                SettledLedger::new(dec!(100)),
                flat(BOUNDARY, dec!(100)),
            )
            .unwrap();
        assert_eq!(r.modeled_close_equity_usdt, dec!(100));
        assert_eq!(r.modeled_drawdown_usdt, Decimal::ZERO);
        assert_eq!(r.authenticated_funding_usdt, None);
        assert!(!r.funding_reconciliation_supported);
        assert!(!r.exchange_equity_verified);
        assert!(!r.live_execution_authorized);
    }

    #[test]
    fn long_and_short_mark_equity_and_sticky_drawdown_lock() {
        for side in [1_i8, -1_i8] {
            let mut tracker = V7EquityTracker::default();
            tracker
                .observe(
                    "BTCUSDT",
                    SettledLedger::new(dec!(100)),
                    flat(BOUNDARY, dec!(100)),
                )
                .unwrap();
            let ledger = opened(side);
            let favorable = dec!(50000) + Decimal::from(side) * dec!(1000);
            let adverse = dec!(50000) - Decimal::from(side) * dec!(9000);
            let first = tracker
                .observe(
                    "BTCUSDT",
                    ledger,
                    position(side, BOUNDARY + BAR_MS, favorable),
                )
                .unwrap();
            assert_eq!(first.modeled_unrealized_pnl_usdt, dec!(1));
            assert_eq!(first.modeled_close_equity_usdt, dec!(100.9));
            assert_eq!(first.modeled_peak_equity_usdt, dec!(100.9));
            let second = tracker
                .observe(
                    "BTCUSDT",
                    ledger,
                    position(side, BOUNDARY + 2 * BAR_MS, adverse),
                )
                .unwrap();
            assert_eq!(second.modeled_drawdown_usdt, dec!(10));
            assert_eq!(
                second.risk_locked_at_boundary_ms,
                Some(BOUNDARY + 2 * BAR_MS)
            );
            let recovered = tracker
                .observe(
                    "BTCUSDT",
                    ledger,
                    position(side, BOUNDARY + 3 * BAR_MS, favorable),
                )
                .unwrap();
            assert_eq!(recovered.modeled_drawdown_usdt, Decimal::ZERO);
            assert_eq!(
                recovered.risk_locked_at_boundary_ms,
                second.risk_locked_at_boundary_ms
            );
        }
    }

    #[test]
    fn partial_reduction_retains_episode_and_full_close_uses_actual_net() {
        let mut ledger = opened(1);
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: dec!(0.001),
                next_quantity: dec!(0.0004),
                previous_wallet: dec!(99.9),
                next_wallet: dec!(100.4),
                realized: dec!(0.6),
                fee: dec!(0.1),
                time_ms: BOUNDARY + 20_000,
            })
            .unwrap();
        assert_eq!(ledger.episode_wallet, Some(dec!(100)));
        assert_eq!(ledger.last_closed_net, None);
        assert_eq!(ledger.cooldown_until_ms, None);
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: dec!(0.0004),
                next_quantity: Decimal::ZERO,
                previous_wallet: dec!(100.4),
                next_wallet: dec!(99.95),
                realized: dec!(-0.4),
                fee: dec!(0.05),
                time_ms: BOUNDARY + 30_000,
            })
            .unwrap();
        assert_eq!(ledger.realized, dec!(0.2));
        assert_eq!(ledger.fees, dec!(0.25));
        assert_eq!(ledger.last_closed_net, Some(dec!(-0.05)));
        assert_eq!(
            ledger.cooldown_until_ms,
            Some(BOUNDARY + 30_000 + COOLDOWN_MS)
        );
        assert_eq!(ledger.episode_wallet, None);
        assert_eq!(ledger.fill_count, 3);
    }

    #[test]
    fn losing_close_cooldown_includes_entry_fee_and_expires_at_exact_time() {
        let mut tracker = V7EquityTracker::default();
        tracker
            .observe(
                "BTCUSDT",
                SettledLedger::new(dec!(100)),
                flat(BOUNDARY, dec!(100)),
            )
            .unwrap();
        let mut ledger = opened(-1);
        ledger
            .apply_fill(SettledFillDelta {
                previous_quantity: dec!(-0.001),
                next_quantity: Decimal::ZERO,
                previous_wallet: dec!(99.9),
                next_wallet: dec!(99.85),
                realized: dec!(0.05),
                fee: dec!(0.1),
                time_ms: BOUNDARY + 15_000,
            })
            .unwrap();
        let expiry = BOUNDARY + 15_000 + COOLDOWN_MS;
        for i in 1..=49 {
            let r = tracker
                .observe(
                    "BTCUSDT",
                    ledger,
                    CloseInputs {
                        last_fill_ms: Some(BOUNDARY + 15_000),
                        evaluated_at_ms: BOUNDARY + i * BAR_MS + 15_000,
                        ..flat(BOUNDARY + i * BAR_MS, dec!(99.85))
                    },
                )
                .unwrap();
            assert_eq!(r.loss_cooldown_active, r.evaluated_at_ms < expiry);
            assert_eq!(r.last_closed_episode_net_usdt, Some(dec!(-0.15)));
            assert_eq!(r.loss_cooldown_until_ms, Some(expiry));
        }
    }

    #[test]
    fn rejected_fill_does_not_change_cumulative_ledger() {
        let ledger = opened(1);
        let base = SettledFillDelta {
            previous_quantity: dec!(0.001),
            next_quantity: Decimal::ZERO,
            previous_wallet: dec!(99.9),
            next_wallet: dec!(98.8),
            realized: dec!(-1),
            fee: dec!(0.1),
            time_ms: BOUNDARY + 20_000,
        };
        for bad in [
            SettledFillDelta {
                previous_quantity: Decimal::ZERO,
                ..base
            },
            SettledFillDelta {
                next_quantity: dec!(-0.001),
                ..base
            },
            SettledFillDelta {
                fee: dec!(-0.1),
                ..base
            },
            SettledFillDelta {
                next_wallet: dec!(99),
                ..base
            },
            SettledFillDelta {
                previous_wallet: dec!(100),
                ..base
            },
            SettledFillDelta { time_ms: 0, ..base },
            SettledFillDelta {
                time_ms: BOUNDARY + 9_999,
                ..base
            },
            SettledFillDelta {
                previous_quantity: dec!(0.002),
                ..base
            },
        ] {
            let mut trial = ledger;
            assert_eq!(trial.apply_fill(bad), Err(DemoEquityError::Accounting));
            assert_eq!(trial, ledger);
        }
    }

    #[test]
    fn duplicate_regression_and_gap_cannot_reset_peak_or_resume() {
        let mut tracker = V7EquityTracker::default();
        let ledger = SettledLedger::new(dec!(100));
        tracker
            .observe("BTCUSDT", ledger, flat(BOUNDARY, dec!(100)))
            .unwrap();
        for boundary in [BOUNDARY, BOUNDARY - BAR_MS] {
            assert_eq!(
                tracker.observe("BTCUSDT", ledger, flat(boundary, dec!(100))),
                Err(DemoEquityError::Duplicate)
            );
        }
        assert_eq!(tracker.last_boundary, Some(BOUNDARY));
        assert_eq!(
            tracker.observe("BTCUSDT", ledger, flat(BOUNDARY + 2 * BAR_MS, dec!(100))),
            Err(DemoEquityError::Continuity)
        );
        assert_eq!(
            tracker.observe("BTCUSDT", ledger, flat(BOUNDARY + BAR_MS, dec!(100))),
            Err(DemoEquityError::Continuity)
        );
    }

    #[test]
    fn bootstrap_and_future_fill_and_bad_timing_refuse_without_publishing() {
        let mut tracker = V7EquityTracker::default();
        let ledger = opened(1);
        assert_eq!(
            tracker.observe(
                "BTCUSDT",
                ledger,
                position(1, BOUNDARY + BAR_MS, dec!(50000))
            ),
            Err(DemoEquityError::Bootstrap)
        );
        let flat_ledger = SettledLedger::new(dec!(100));
        for input in [
            CloseInputs {
                history_observed_ms: BOUNDARY - 1,
                ..flat(BOUNDARY, dec!(100))
            },
            CloseInputs {
                evaluated_at_ms: BOUNDARY + 30001,
                ..flat(BOUNDARY, dec!(100))
            },
            CloseInputs {
                account_received_ms: BOUNDARY + 5001,
                ..flat(BOUNDARY, dec!(100))
            },
            CloseInputs {
                mark_close: Decimal::ZERO,
                ..flat(BOUNDARY, dec!(100))
            },
        ] {
            assert_eq!(
                tracker.observe("BTCUSDT", flat_ledger, input),
                Err(DemoEquityError::History)
            );
        }
        assert_eq!(tracker.last_boundary, None);
        tracker
            .observe("BTCUSDT", flat_ledger, flat(BOUNDARY, dec!(100)))
            .unwrap();
        let next = BOUNDARY + BAR_MS;
        let bad = CloseInputs {
            last_fill_ms: Some(next),
            ..position(1, next, dec!(50000))
        };
        assert_eq!(
            tracker.observe("BTCUSDT", ledger, bad),
            Err(DemoEquityError::FutureFill)
        );
        let bad = CloseInputs {
            wallet: dec!(100),
            ..position(1, next, dec!(50000))
        };
        assert_eq!(
            tracker.observe("BTCUSDT", ledger, bad),
            Err(DemoEquityError::Account)
        );
        let bad = CloseInputs {
            average_entry: None,
            ..position(1, next, dec!(50000))
        };
        assert_eq!(
            tracker.observe("BTCUSDT", ledger, bad),
            Err(DemoEquityError::Account)
        );
        assert_eq!(tracker.last_boundary, Some(BOUNDARY));
        assert!(
            tracker
                .observe("BTCUSDT", ledger, position(1, next, dec!(50000)))
                .is_ok()
        );
    }
}
