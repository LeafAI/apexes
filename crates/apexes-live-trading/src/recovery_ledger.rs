//! Offline closed-account cash-flow continuity, not a restart authorization.
use crate::spot_recovery::SpotWalletBalance;
use crate::{RecoveryEvidenceWindow, WalletEvidence};
use apexes_core::{AssetClass, Fill, Instrument, Side, Venue};
use apexes_oms::CoherentRecoverySnapshot;
use apexes_strategy::checkpoint::CheckpointReceipt;
use rust_decimal::Decimal;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct OpeningWalletEvidence {
    pub predecessor: CheckpointReceipt,
    pub wallet: WalletEvidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LedgerContinuityError {
    #[error("opening evidence does not bind to the selected predecessor and owner")]
    Identity,
    #[error("opening evidence interval is not before execution history")]
    Interval,
    #[error("opening and closing wallet asset coverage or amounts are invalid")]
    Balance,
    #[error("invalid or unsupported historical execution scope or fee")]
    Execution,
    #[error("cash-flow arithmetic cannot be represented exactly")]
    Arithmetic,
    #[error("cash-flow history implies negative holdings")]
    Negative,
    #[error("closing balance differs from opening balance plus durable cash flows")]
    Mismatch,
    #[error("independently retained position evidence differs from the journal preview")]
    PositionMismatch,
    #[error("actual captured ledger is missing or differs from qualified independent evidence")]
    CapturedLedgerMismatch,
    #[error("captured realized P&L differs from the independently reconstructed journal")]
    RealizedPnlMismatch,
    #[error("captured fee attribution differs from independently reconstructed evidence")]
    FeeMismatch,
    #[error("isolated ledger fill application failed or exact closing state differed")]
    ApplicationMismatch,
    #[error("opening ledger snapshot is incomplete or cannot be restored exactly")]
    RestoreMismatch,
    #[error(
        "retained equity sample differs from independently replayed local ledger inputs or is unqualified"
    )]
    EquityMismatch,
    #[error("retained risk fill callback coverage or independently replayed inputs differ")]
    RiskFillMismatch,
    #[error("retained margin tick coverage or independently replayed status differs")]
    MarginTickMismatch,
}

/// Independently restore and replay one adjacent retained Spot-ledger handoff.
/// The reconstructed state is returned as an isolated candidate; this does not
/// grant startup, risk progression, or order-admission authority.
/// Restore one retained capture's opening ledger, replay its exact market/fill
/// prefix, and return the closing Spot ledger only after evidence equality.
/// Unlike an adjacent-run handoff this does not claim predecessor continuity;
/// the caller must bind the capture to its independently selected checkpoint.
pub fn restore_captured_ledger_candidate(
    capture: &apexes_backtest::observation_receipt::CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<apexes_backtest::ledger::PortfolioLedger, LedgerContinuityError> {
    crate::recovery_ledger_application::restore_capture(capture, instruments, fills)
}

/// Select only OMS fills applied after this capture's retained opening ledger.
/// Coherent OMS snapshots can include older durable fill rows already folded
/// into the opening fee journal; replaying those rows again would double-apply
/// them. The observation-prefix IDs are the exact current-run applied set.
pub(crate) fn select_capture_fills(
    capture: &apexes_backtest::observation_receipt::CapturedObservations,
    fills: &[Fill],
) -> Result<Vec<Fill>, LedgerContinuityError> {
    use LedgerContinuityError as E;
    capture
        .validate_for_recovery()
        .map_err(|_| E::CapturedLedgerMismatch)?;
    let opening = capture.opening_ledger.as_ref().ok_or(E::RestoreMismatch)?;
    let opening_fees = opening
        .ledger
        .fee_valuation
        .as_ref()
        .ok_or(E::FeeMismatch)?;
    let opening_decisions = opening_fees.decisions.as_deref().ok_or(E::FeeMismatch)?;
    let closing_decisions = capture
        .ledger
        .as_ref()
        .and_then(|ledger| ledger.fee_valuation.as_ref())
        .and_then(|fees| fees.decisions.as_deref())
        .ok_or(E::FeeMismatch)?;
    if closing_decisions.get(..opening_decisions.len()) != Some(opening_decisions) {
        return Err(E::FeeMismatch);
    }
    let baseline: HashMap<_, _> = opening_decisions
        .iter()
        .map(|decision| (decision.fill_id, decision))
        .collect();
    let prefixes = capture
        .fill_observation_prefixes
        .as_deref()
        .unwrap_or_default();
    let current = prefixes
        .iter()
        .map(|prefix| prefix.fill_id)
        .collect::<std::collections::HashSet<_>>();
    if baseline.len() != opening_decisions.len()
        || current.len() != prefixes.len()
        || current.iter().any(|id| baseline.contains_key(id))
        || fills.len() != baseline.len() + current.len()
    {
        return Err(E::FeeMismatch);
    }
    let mut seen = std::collections::HashSet::new();
    let mut selected = Vec::with_capacity(current.len());
    for fill in fills {
        if !seen.insert(fill.id) {
            return Err(E::FeeMismatch);
        }
        if let Some(decision) = baseline.get(&fill.id) {
            let account = opening_fees
                .accounts
                .iter()
                .find(|account| account.symbol == fill.symbol)
                .ok_or(E::FeeMismatch)?;
            let asset = fill
                .fee_currency
                .as_deref()
                .unwrap_or(account.quote.as_str());
            if decision.venue != fill.venue
                || decision.symbol != fill.symbol
                || decision.filled_at != fill.filled_at
                || decision.price != fill.price
                || decision.fee != fill.fee
                || decision.asset != asset
            {
                return Err(E::FeeMismatch);
            }
        } else if current.contains(&fill.id) {
            selected.push(fill.clone());
        } else {
            return Err(E::FeeMismatch);
        }
    }
    if selected.len() != current.len() {
        return Err(E::FeeMismatch);
    }
    Ok(selected)
}

pub fn restore_ledger_handoff_candidate(
    predecessor: &apexes_backtest::observation_receipt::CapturedObservations,
    successor: &apexes_backtest::observation_receipt::CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<apexes_backtest::ledger::PortfolioLedger, LedgerContinuityError> {
    crate::recovery_ledger_application::restore_handoff(predecessor, successor, instruments, fills)
}

pub fn compare_restored_ledger_handoff(
    predecessor: &apexes_backtest::observation_receipt::CapturedObservations,
    successor: &apexes_backtest::observation_receipt::CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), LedgerContinuityError> {
    crate::recovery_ledger_application::compare_restored_handoff(
        predecessor,
        successor,
        instruments,
        fills,
    )
}

/// Independently retained closing position evidence. Only a read-only
/// comparison is supported; this cannot seed a ledger or authorize startup.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosingSpotPosition {
    pub symbol: String,
    pub quantity: Decimal,
    pub average_entry_price: Decimal,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosingPositionEvidence {
    pub version: u32,
    pub owner_fingerprint: String,
    pub boundary: apexes_oms::CoherentCheckpointReceipt,
    pub captured_at: chrono::DateTime<chrono::Utc>,
    /// Explicit complete scope, including instruments with no position.
    pub symbols: Vec<String>,
    /// Sorted nonzero strategy-owned positions, not account inventory.
    pub positions: Vec<ClosingSpotPosition>,
}

impl ClosingPositionEvidence {
    pub(crate) fn compare(
        &self,
        boundary: &apexes_oms::CoherentCheckpointReceipt,
        owner: &str,
        instruments: &[Instrument],
        wallet: &WalletEvidence,
        preview: &crate::CoherentRecoveryPreview,
    ) -> Result<(), LedgerContinuityError> {
        use LedgerContinuityError as E;
        if self.version != 1
            || &self.boundary != boundary
            || self.owner_fingerprint != owner
            || preview.cursor != boundary.checkpoint.cursor
        {
            return Err(E::Identity);
        }
        if self.captured_at < wallet.window.started_at
            || self.captured_at > wallet.window.finished_at
            || self.captured_at < boundary.checkpoint.cursor.observed_at
        {
            return Err(E::Interval);
        }
        if instruments.is_empty()
            || instruments.len() > 128
            || self.symbols.len() != instruments.len()
            || self.positions.len() > self.symbols.len()
        {
            return Err(E::Execution);
        }
        let mut symbols = instruments
            .iter()
            .map(|i| i.symbol.as_str())
            .collect::<Vec<_>>();
        symbols.sort_unstable();
        if self
            .symbols
            .iter()
            .map(String::as_str)
            .ne(symbols.iter().copied())
            || !self.symbols.windows(2).all(|w| w[0] < w[1])
            || self
                .symbols
                .iter()
                .any(|s| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
            || instruments
                .iter()
                .any(|i| i.venue != Venue::Binance || i.asset_class != AssetClass::Spot)
            || !self.positions.windows(2).all(|w| w[0].symbol < w[1].symbol)
            || self.positions.iter().any(|p| {
                self.symbols.binary_search(&p.symbol).is_err()
                    || p.quantity <= Decimal::ZERO
                    || p.average_entry_price <= Decimal::ZERO
            })
        {
            return Err(E::Execution);
        }
        if preview.owned_positions.len() != self.positions.len()
            || self.positions.iter().any(|p| {
                preview.owned_positions.get(&p.symbol).is_none_or(|v| {
                    v.symbol != p.symbol
                        || v.quantity != p.quantity
                        || v.average_entry_price != p.average_entry_price
                        || v.leverage.is_some()
                        || v.margin_mode.is_some()
                        || !v.allocated_margin.is_zero()
                })
            })
        {
            return Err(E::PositionMismatch);
        }
        Ok(())
    }
}

/// Compare only the supported basic maps. Exact asset coverage is
/// required; unrelated account holdings must not be inferred as local
/// ledger state. Realized P&L and fee history remain unqualified.
pub(crate) fn compare_captured_ledger(
    captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
    instruments: &[Instrument],
    preview: &crate::CoherentRecoveryPreview,
) -> Result<(), LedgerContinuityError> {
    use LedgerContinuityError as E;
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    captured
        .validate(&scope)
        .map_err(|_| E::CapturedLedgerMismatch)?;
    if captured.balances.len() != preview.wallet_balances.len()
        || captured.balances.iter().any(|(asset, amount)| {
            preview
                .wallet_balances
                .get(asset)
                .is_none_or(|balance| balance.free != *amount || !balance.locked.is_zero())
        })
    {
        return Err(E::CapturedLedgerMismatch);
    }
    let nonzero = captured.positions.iter().filter(|p| !p.quantity.is_zero());
    if nonzero.clone().count() != preview.owned_positions.len()
        || nonzero
            .into_iter()
            .any(|p| preview.owned_positions.get(&p.symbol) != Some(p))
    {
        return Err(E::CapturedLedgerMismatch);
    }
    Ok(())
}

/// Independent offline gross realized P&L check for an explicitly
/// restricted fee-free Spot journal. Refuse ambiguous chronology or
/// unrepresentable arithmetic; never approximate missing evidence.
pub(crate) fn compare_realized_pnl(
    captured: &apexes_backtest::ledger_evidence::LedgerEvidence,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), LedgerContinuityError> {
    use LedgerContinuityError as E;
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    captured
        .validate(&scope)
        .map_err(|_| E::CapturedLedgerMismatch)?;
    if fills.len() > 8192
        || instruments
            .iter()
            .any(|i| i.venue != Venue::Binance || i.asset_class != AssetClass::Spot)
    {
        return Err(E::Execution);
    }
    let mut positions: HashMap<&str, (Decimal, Decimal, chrono::DateTime<chrono::Utc>)> =
        HashMap::new();
    let mut realized: HashMap<String, Decimal> = HashMap::new();
    for f in fills {
        if f.venue != Venue::Binance
            || f.leverage.is_some()
            || f.margin_mode.is_some()
            || !f.fee.is_zero()
            || f.price <= Decimal::ZERO
            || f.quantity <= Decimal::ZERO
            || !scope.iter().any(|(v, s)| *v == f.venue && s == &f.symbol)
        {
            return Err(E::Execution);
        }
        let entry = positions.entry(&f.symbol);
        let (quantity, average, last) = match entry {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert((Decimal::ZERO, Decimal::ZERO, f.filled_at))
            }
            std::collections::hash_map::Entry::Occupied(v) => {
                if v.get().2 >= f.filled_at {
                    return Err(E::Execution);
                }
                v.into_mut()
            }
        };
        match f.side {
            Side::Buy => {
                let cost = exact_add(
                    exact_mul(*quantity, *average)?,
                    exact_mul(f.quantity, f.price)?,
                )?;
                *quantity = exact_add(*quantity, f.quantity)?;
                let price = cost.checked_div(*quantity).ok_or(E::Arithmetic)?;
                if exact_mul(price, *quantity)? != cost {
                    return Err(E::Arithmetic);
                }
                *average = price;
            }
            Side::Sell => {
                if f.quantity > *quantity {
                    return Err(E::Execution);
                }
                let pnl = exact_mul(exact_add(f.price, -*average)?, f.quantity)?;
                let total = realized.entry(f.symbol.clone()).or_default();
                *total = exact_add(*total, pnl)?;
                *quantity = exact_add(*quantity, -f.quantity)?;
            }
        }
        *last = f.filled_at;
    }
    let mut expected = realized.into_iter().collect::<Vec<_>>();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    if captured.realized_pnl != expected {
        return Err(E::RealizedPnlMismatch);
    }
    Ok(())
}

fn exact_decimal(mut n: i128, mut scale: u32) -> Result<Decimal, LedgerContinuityError> {
    while scale > 0 && n % 10 == 0 {
        n /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(n, scale).map_err(|_| LedgerContinuityError::Arithmetic)
}

pub(crate) fn exact_add(a: Decimal, b: Decimal) -> Result<Decimal, LedgerContinuityError> {
    let a = a.normalize();
    let b = b.normalize();
    let scale = a.scale().max(b.scale());
    let scaled = |v: Decimal| v.mantissa().checked_mul(10_i128.pow(scale - v.scale()));
    let n = scaled(a)
        .and_then(|a| scaled(b).and_then(|b| a.checked_add(b)))
        .ok_or(LedgerContinuityError::Arithmetic)?;
    exact_decimal(n, scale)
}

pub(crate) fn exact_mul(a: Decimal, b: Decimal) -> Result<Decimal, LedgerContinuityError> {
    let a = a.normalize();
    let b = b.normalize();
    let n = a
        .mantissa()
        .checked_mul(b.mantissa())
        .ok_or(LedgerContinuityError::Arithmetic)?;
    exact_decimal(n, a.scale() + b.scale())
}

fn apply(
    balances: &mut HashMap<String, Decimal>,
    asset: &str,
    delta: Decimal,
) -> Result<(), LedgerContinuityError> {
    let amount = balances
        .get_mut(asset)
        .ok_or(LedgerContinuityError::Balance)?;
    *amount = exact_add(*amount, delta)?;
    Ok(())
}

/// Derive closing account balances from the independent opening evidence
/// and exact journal. No deposit, withdrawal, transfer, rebate, or other
/// unexplained movement is inferred. This is not proof of provenance.
pub(crate) fn validate_ledger_continuity(
    opening: &OpeningWalletEvidence,
    closing: &WalletEvidence,
    selection: (&CheckpointReceipt, &str),
    evidence: &RecoveryEvidenceWindow,
    snapshot: &CoherentRecoverySnapshot,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), LedgerContinuityError> {
    use LedgerContinuityError as E;
    let (predecessor, owner) = selection;
    let initial = &opening.wallet;
    if &opening.predecessor != predecessor
        || initial.owner_fingerprint != owner
        || initial.venue != Venue::Binance
        || initial.asset_class != AssetClass::Spot
        || !initial.account_wide_complete
    {
        return Err(E::Identity);
    }
    let earliest = snapshot
        .orders
        .iter()
        .map(|o| o.created_at)
        .chain(fills.iter().map(|f| f.filled_at))
        .chain(std::iter::once(evidence.terminal_window.started_at))
        .min()
        .ok_or(E::Interval)?;
    if initial.window.started_at < predecessor.cursor.observed_at
        || initial.window.finished_at < initial.window.started_at
        || initial.window.finished_at > earliest
    {
        return Err(E::Interval);
    }
    compare_account_cash_flows(initial, closing, instruments, fills)
}

/// Pure cash-flow comparison shared by historical diagnostic callers.
/// Identity, time and journal selection are checked by the caller.
pub(crate) fn compare_account_cash_flows(
    initial: &WalletEvidence,
    closing: &WalletEvidence,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), LedgerContinuityError> {
    use LedgerContinuityError as E;
    let valid = |b: &SpotWalletBalance| b.free >= Decimal::ZERO && b.locked.is_zero();
    if initial.balances.len() > 1024
        || initial.balances.len() != closing.balances.len()
        || initial
            .balances
            .iter()
            .any(|(asset, b)| !valid(b) || closing.balances.get(asset).is_none_or(|b| !valid(b)))
    {
        return Err(E::Balance);
    }
    let mut balances: HashMap<_, _> = initial
        .balances
        .iter()
        .map(|(a, b)| (a.clone(), b.free))
        .collect();
    let scope: HashMap<_, _> = instruments.iter().map(|i| (i.symbol.as_str(), i)).collect();
    if scope.len() != instruments.len() || scope.is_empty() {
        return Err(E::Execution);
    }
    for f in fills {
        let i = scope.get(f.symbol.as_str()).ok_or(E::Execution)?;
        let (base, quote) = i
            .base_currency
            .as_deref()
            .zip(i.quote_currency.as_deref())
            .ok_or(E::Execution)?;
        if i.venue != Venue::Binance
            || i.asset_class != AssetClass::Spot
            || f.venue != i.venue
            || base == quote
            || f.leverage.is_some()
            || f.margin_mode.is_some()
            || f.price <= Decimal::ZERO
            || f.quantity <= Decimal::ZERO
            || f.fee < Decimal::ZERO
        {
            return Err(E::Execution);
        }
        let notional = exact_mul(f.quantity, f.price)?;
        match f.side {
            Side::Buy => {
                apply(&mut balances, base, f.quantity)?;
                apply(&mut balances, quote, -notional)?;
            }
            Side::Sell => {
                apply(&mut balances, base, -f.quantity)?;
                apply(&mut balances, quote, notional)?;
            }
        }
        if !f.fee.is_zero() {
            apply(
                &mut balances,
                f.fee_currency.as_deref().ok_or(E::Execution)?,
                -f.fee,
            )?;
        }
        // Apply all legs of a fill before checking the resulting holdings.
        if balances.values().any(|v| *v < Decimal::ZERO) {
            return Err(E::Negative);
        }
    }
    if balances
        .iter()
        .any(|(asset, value)| closing.balances.get(asset).is_none_or(|b| b.free != *value))
    {
        return Err(E::Mismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EvidenceWindow, OpenOrderCoverage};
    use apexes_backtest::observation_receipt::CapturedObservations;
    use apexes_core::{FillId, MarketType, OrderId};
    use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, StateIdentity};
    use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
    use chrono::{DateTime, Utc};
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    struct CheckpointProbe {
        value: u64,
        restore_enabled: bool,
        fail_restore: bool,
        source_sha256: Option<String>,
    }

    impl Strategy for CheckpointProbe {
        fn on_market_event(
            &mut self,
            _: &apexes_core::MarketEvent,
            _: &StrategyContext,
        ) -> Vec<OrderIntent> {
            Vec::new()
        }

        fn checkpoint_schema_version(&self) -> Option<u32> {
            Some(1)
        }

        fn checkpoint_source_sha256(&self) -> Option<&str> {
            self.source_sha256.as_deref()
        }

        fn checkpoint_payload(
            &self,
        ) -> Result<String, apexes_strategy::checkpoint::CheckpointError> {
            Ok(self.value.to_string())
        }

        fn restore_checkpoint(
            &mut self,
            state: &apexes_strategy::checkpoint::ValidatedState<'_>,
        ) -> Result<(), apexes_strategy::checkpoint::CheckpointError> {
            if self.fail_restore {
                return Err(apexes_strategy::checkpoint::CheckpointError::Payload);
            }
            if self.restore_enabled {
                self.value = state
                    .payload()
                    .parse()
                    .map_err(|_| apexes_strategy::checkpoint::CheckpointError::Payload)?;
            }
            Ok(())
        }
    }

    fn atomic_input<'a>(
        bytes: &'a [u8],
        receipt: &'a CheckpointReceipt,
        source_sha256: Option<&'a str>,
        predecessor: &'a CapturedObservations,
        successor: &'a CapturedObservations,
        instruments: &'a [Instrument],
        fills: &'a [Fill],
    ) -> crate::AtomicStrategyLedgerInput<'a> {
        crate::AtomicStrategyLedgerInput::new(
            bytes,
            receipt,
            source_sha256,
            predecessor,
            successor,
            instruments,
            fills,
        )
    }

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap()
    }

    fn wallet(at: DateTime<Utc>, amounts: &[(&str, Decimal)]) -> WalletEvidence {
        WalletEvidence {
            window: EvidenceWindow {
                started_at: at,
                finished_at: at,
            },
            owner_fingerprint: "owner".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            account_wide_complete: true,
            balances: amounts
                .iter()
                .map(|(a, v)| {
                    (
                        a.to_string(),
                        SpotWalletBalance {
                            free: *v,
                            locked: Decimal::ZERO,
                        },
                    )
                })
                .collect(),
        }
    }

    fn fixture() -> (
        OpeningWalletEvidence,
        WalletEvidence,
        RecoveryEvidenceWindow,
        CoherentRecoverySnapshot,
        Vec<Instrument>,
        Vec<Fill>,
    ) {
        let predecessor = CheckpointReceipt {
            identity: StateIdentity {
                strategy: "test".into(),
                revision: "1".into(),
                config_sha256: "a".repeat(64),
                scope: "scope".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: 1,
                observed_at: at(0),
            },
            envelope_sha256: "b".repeat(64),
        };
        let opening = OpeningWalletEvidence {
            predecessor,
            wallet: wallet(
                at(1),
                &[("BTC", dec!(4)), ("USDT", dec!(1000)), ("BNB", dec!(1))],
            ),
        };
        let close = wallet(
            at(15),
            &[
                ("BTC", dec!(4.49)),
                ("USDT", dec!(959)),
                ("BNB", dec!(0.99)),
            ],
        );
        let evidence = RecoveryEvidenceWindow {
            terminal_window: EvidenceWindow {
                started_at: at(10),
                finished_at: at(11),
            },
            terminal_owner_fingerprint: "owner".into(),
            terminal_evidence_complete: true,
            terminal_orders: vec![],
            open_orders: OpenOrderCoverage {
                window: EvidenceWindow {
                    started_at: at(11),
                    finished_at: at(12),
                },
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                owner_fingerprint: "owner".into(),
                account_wide_complete: true,
                open_order_count: 0,
                foreign_order_count: 0,
            },
        };
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let fill = |side, qty, price, fee, asset: &str, t| Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            price,
            quantity: qty,
            fee,
            fee_currency: Some(asset.into()),
            filled_at: at(t),
            leverage: None,
            margin_mode: None,
        };
        let fills = vec![
            fill(Side::Buy, dec!(1), dec!(100), dec!(0.01), "BTC", 2),
            fill(Side::Sell, dec!(0.5), dec!(120), dec!(1), "USDT", 3),
            fill(Side::Buy, dec!(0.01), dec!(100), dec!(0.01), "BNB", 4),
        ];
        // Third fill contributes +0.01 BTC and -1 USDT.
        let mut close = close;
        close.balances.get_mut("BTC").unwrap().free = dec!(4.50);
        close.balances.get_mut("USDT").unwrap().free = dec!(958);
        (
            opening,
            close,
            evidence,
            CoherentRecoverySnapshot {
                ems: None,
                fill_delivery_order: vec![],
                terminal_delivery_order: vec![],
                accepted_intents: vec![],
                capture: None,
                envelope: vec![],
                orders: vec![],
                fills: vec![],
            },
            vec![instrument],
            fills,
        )
    }

    #[test]
    fn restored_opening_ledger_replays_successor_and_preserves_fee_history() {
        use apexes_backtest::{
            ledger::PortfolioLedger,
            observation_receipt::{
                CapturedObservations, CompletedObservation, FillObservationPrefix,
                ObservationClock, ObservationReceipt, OpeningLedgerSnapshot,
            },
        };
        use apexes_core::{MarketEvent, TradeEvent};

        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let instruments = vec![instrument.clone()];
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let by_symbol = HashMap::from([("BTCUSDT".into(), instrument)]);
        let make_fill = |side, price, quantity, fee, time| Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            price,
            quantity,
            fee,
            fee_currency: Some("USDT".into()),
            filled_at: time,
            leverage: None,
            margin_mode: None,
        };
        let mut opening_ledger = PortfolioLedger::new(
            by_symbol.clone(),
            HashMap::from([("USDT".into(), dec!(1000))]),
        );
        let buy = make_fill(Side::Buy, dec!(100), dec!(1), dec!(0.1), at(-2));
        opening_ledger.observe_spot_price("BTCUSDT", at(-2), dec!(100));
        opening_ledger.apply_fill(&buy).unwrap();
        let sell = make_fill(Side::Sell, dec!(110), dec!(0.5), dec!(0.1), at(-1));
        opening_ledger.observe_spot_price("BTCUSDT", at(-1), dec!(110));
        opening_ledger.apply_fill(&sell).unwrap();
        opening_ledger.observe_spot_price("BTCUSDT", at(2), dec!(115));
        let opening_evidence = opening_ledger.inspect_evidence().unwrap();
        assert_eq!(
            opening_evidence.realized_pnl,
            vec![("BTCUSDT".into(), dec!(5))]
        );
        assert_eq!(opening_evidence.positions[0].quantity, dec!(0.5));

        let predecessor_record = CompletedObservation {
            cursor: StateCursor {
                ordinal: 11,
                observed_at: at(2),
            },
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(115),
                quantity: dec!(1),
                side: None,
                trade_id: Some("prior".into()),
                timestamp: at(2),
            }),
        };
        let predecessor = CapturedObservations {
            receipt: ObservationReceipt::build(
                StateCursor {
                    ordinal: 10,
                    observed_at: at(0),
                },
                predecessor_record.cursor,
                ObservationClock::SourceAvailability,
                &scope,
                std::slice::from_ref(&predecessor_record),
            )
            .unwrap(),
            scope: scope.clone(),
            records: vec![predecessor_record],
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(opening_evidence.clone()),
            opening_ledger: None,
            fill_observation_prefixes: None,
            opening_risk: None,
            closing_risk_captured_at: Some(at(3)),
            equity_observations: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
        };

        let next_fill = make_fill(Side::Buy, dec!(120), dec!(0.5), dec!(0.05), at(5));
        let successor_record = CompletedObservation {
            cursor: StateCursor {
                ordinal: 12,
                observed_at: at(5),
            },
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(120),
                quantity: dec!(0.5),
                side: None,
                trade_id: Some("successor".into()),
                timestamp: at(5),
            }),
        };
        let mut expected = PortfolioLedger::restore_from_snapshot(
            by_symbol.clone(),
            &apexes_backtest::ledger_restore::LedgerRestoreSnapshot::from_evidence(
                &opening_evidence,
            )
            .unwrap(),
        )
        .unwrap();
        expected.observe_spot_price("BTCUSDT", at(5), dec!(120));
        expected.apply_fill(&next_fill).unwrap();
        assert_eq!(expected.positions()["BTCUSDT"].quantity, dec!(1.0));
        let successor = CapturedObservations {
            receipt: ObservationReceipt::build(
                predecessor.receipt.through,
                successor_record.cursor,
                ObservationClock::SourceAvailability,
                &scope,
                std::slice::from_ref(&successor_record),
            )
            .unwrap(),
            scope: scope.clone(),
            records: vec![successor_record],
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(expected.inspect_evidence().unwrap()),
            opening_ledger: Some(OpeningLedgerSnapshot {
                captured_at: at(4),
                ledger: opening_evidence.clone(),
            }),
            fill_observation_prefixes: Some(vec![FillObservationPrefix {
                fill_id: next_fill.id,
                observations: 1,
            }]),
            opening_risk: None,
            closing_risk_captured_at: Some(at(6)),
            equity_observations: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
        };

        // A coherent OMS snapshot may retain the historical buy/sell fills
        // already represented in the opening ledger's fee decision journal.
        // Only the successor prefix is replayed; baseline rows are not applied twice.
        assert_eq!(
            select_capture_fills(&successor, &[buy.clone(), sell.clone(), next_fill.clone()],)
                .unwrap(),
            vec![next_fill.clone()]
        );
        assert_eq!(
            select_capture_fills(&successor, &[buy.clone(), sell.clone()]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut no_new_fills = successor.clone();
        no_new_fills.ledger = Some(opening_evidence.clone());
        no_new_fills.fill_observation_prefixes = None;
        assert!(
            select_capture_fills(&no_new_fills, &[buy.clone(), sell.clone()])
                .unwrap()
                .is_empty(),
            "a later boundary with no new fills must accept the cumulative baseline rows",
        );
        assert_eq!(
            select_capture_fills(
                &successor,
                &[
                    buy.clone(),
                    sell.clone(),
                    next_fill.clone(),
                    next_fill.clone()
                ],
            ),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut unrelated = next_fill.clone();
        unrelated.id = FillId(Uuid::new_v4());
        assert_eq!(
            select_capture_fills(&successor, &[buy.clone(), sell.clone(), unrelated]),
            Err(LedgerContinuityError::FeeMismatch)
        );

        // The coherent OMS snapshot is cumulative. The opening ledger has
        // already accounted for the predecessor's buy/sell fills, so only
        // the successor's prefixed fill is replayed from its opening snapshot.
        let successor_fills =
            select_capture_fills(&successor, &[buy.clone(), sell.clone(), next_fill.clone()])
                .unwrap();
        compare_restored_ledger_handoff(&predecessor, &successor, &instruments, &successor_fills)
            .unwrap();
        let restored_capture = restore_captured_ledger_candidate(
            &successor,
            &instruments,
            std::slice::from_ref(&next_fill),
        )
        .unwrap();
        assert_eq!(
            restored_capture.inspect_evidence().unwrap(),
            *successor.ledger.as_ref().unwrap(),
        );

        let mut missing_opening = successor.clone();
        missing_opening.opening_ledger = None;
        assert!(matches!(
            restore_captured_ledger_candidate(
                &missing_opening,
                &instruments,
                std::slice::from_ref(&next_fill)
            ),
            Err(LedgerContinuityError::CapturedLedgerMismatch)
        ));

        let mut invalid_receipt = successor.clone();
        invalid_receipt.receipt.through.ordinal += 1;
        assert!(matches!(
            restore_captured_ledger_candidate(
                &invalid_receipt,
                &instruments,
                std::slice::from_ref(&next_fill)
            ),
            Err(LedgerContinuityError::CapturedLedgerMismatch)
        ));

        let mut missing_fill_prefix = successor.clone();
        missing_fill_prefix.fill_observation_prefixes = None;
        assert!(matches!(
            restore_captured_ledger_candidate(
                &missing_fill_prefix,
                &instruments,
                std::slice::from_ref(&next_fill)
            ),
            Err(LedgerContinuityError::FeeMismatch)
        ));

        let mut changed_closing = successor.clone();
        changed_closing.ledger.as_mut().unwrap().balances[0].1 += dec!(1);
        assert!(matches!(
            restore_captured_ledger_candidate(
                &changed_closing,
                &instruments,
                std::slice::from_ref(&next_fill)
            ),
            Err(LedgerContinuityError::ApplicationMismatch)
        ));

        let wrong_instrument = Instrument {
            symbol: "ETHUSDT".into(),
            ..instruments[0].clone()
        };
        assert!(matches!(
            restore_captured_ledger_candidate(
                &successor,
                &[wrong_instrument],
                std::slice::from_ref(&next_fill)
            ),
            Err(LedgerContinuityError::Execution)
        ));

        let mut changed = successor.clone();
        changed.ledger.as_mut().unwrap().balances[0].1 += dec!(1);
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &changed,
                &instruments,
                std::slice::from_ref(&next_fill),
            ),
            Err(LedgerContinuityError::ApplicationMismatch),
        );

        let mut missing_prefix = successor.clone();
        missing_prefix.fill_observation_prefixes = None;
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &missing_prefix,
                &instruments,
                &[buy.clone(), sell.clone(), next_fill.clone()],
            ),
            Err(LedgerContinuityError::FeeMismatch),
        );

        let mut early_opening = successor.clone();
        early_opening.opening_ledger.as_mut().unwrap().captured_at = at(2);
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &early_opening,
                &instruments,
                std::slice::from_ref(&next_fill),
            ),
            Err(LedgerContinuityError::CapturedLedgerMismatch),
        );

        let mut incomplete_opening = predecessor.clone();
        let mut incomplete_evidence = incomplete_opening.ledger.clone().unwrap();
        incomplete_evidence.fee_valuation = None;
        incomplete_opening.ledger = Some(incomplete_evidence.clone());
        let mut incomplete_successor = successor.clone();
        incomplete_successor.opening_ledger.as_mut().unwrap().ledger = incomplete_evidence;
        incomplete_successor.fill_observation_prefixes = None;
        assert_eq!(
            compare_restored_ledger_handoff(
                &incomplete_opening,
                &incomplete_successor,
                &instruments,
                &[],
            ),
            Err(LedgerContinuityError::RestoreMismatch),
        );

        let mut mismatched_opening = successor.clone();
        mismatched_opening
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .balances[0]
            .1 += dec!(1);
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &mismatched_opening,
                &instruments,
                std::slice::from_ref(&next_fill),
            ),
            Err(LedgerContinuityError::CapturedLedgerMismatch),
        );

        let mut wrong_fill = next_fill.clone();
        wrong_fill.price += dec!(1);
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &successor,
                &instruments,
                std::slice::from_ref(&wrong_fill),
            ),
            Err(LedgerContinuityError::ApplicationMismatch),
        );

        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &successor,
                &instruments,
                &[next_fill.clone(), next_fill.clone()],
            ),
            Err(LedgerContinuityError::FeeMismatch),
        );

        let mut wrong_scope = instruments.clone();
        wrong_scope[0].venue = Venue::Coinbase;
        assert_eq!(
            compare_restored_ledger_handoff(
                &predecessor,
                &successor,
                &wrong_scope,
                std::slice::from_ref(&next_fill),
            ),
            Err(LedgerContinuityError::Execution),
        );

        let successor_two_record = CompletedObservation {
            cursor: StateCursor {
                ordinal: 13,
                observed_at: at(7),
            },
            event: MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                mark_price: dec!(120),
                timestamp: at(7),
                funding: None,
            }),
        };
        let successor_two_ledger = successor.ledger.clone().unwrap();
        let mut successor_two = successor.clone();
        successor_two.receipt = ObservationReceipt::build(
            successor.receipt.through,
            successor_two_record.cursor,
            ObservationClock::SourceAvailability,
            &scope,
            std::slice::from_ref(&successor_two_record),
        )
        .unwrap();
        successor_two.records = vec![successor_two_record];
        successor_two.ledger = Some(successor_two_ledger.clone());
        successor_two.opening_ledger = Some(OpeningLedgerSnapshot {
            captured_at: at(6),
            ledger: successor_two_ledger,
        });
        successor_two.fill_observation_prefixes = Some(Vec::new());
        successor_two.closing_risk_captured_at = Some(at(8));

        let identity = StateIdentity {
            strategy: "checkpoint-probe".into(),
            revision: "v1".into(),
            config_sha256: "a".repeat(64),
            scope: "spot:account-a:BTCUSDT".into(),
            payload_version: 1,
        };
        let cursor = predecessor.receipt.through;
        let checkpoint_bytes = apexes_strategy::checkpoint::capture(
            &CheckpointProbe {
                value: 42,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            identity.clone(),
            cursor,
        )
        .unwrap();
        let receipt =
            apexes_strategy::checkpoint::verify_checkpoint(&checkpoint_bytes, &identity, cursor)
                .unwrap();
        let fill_slice = std::slice::from_ref(&next_fill);
        crate::inspect_atomic_strategy_ledger_handoff(
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            atomic_input(
                &checkpoint_bytes,
                &receipt,
                None,
                &predecessor,
                &successor,
                &instruments,
                fill_slice,
            ),
        )
        .unwrap();

        let prepared = crate::prepare_atomic_strategy_ledger_handoff(
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            atomic_input(
                &checkpoint_bytes,
                &receipt,
                None,
                &predecessor,
                &successor,
                &instruments,
                fill_slice,
            ),
        )
        .unwrap();
        assert_eq!(prepared.strategy().value, 42);
        assert_eq!(prepared.receipt(), &receipt);
        assert_eq!(
            prepared.ledger().inspect_evidence().unwrap(),
            *successor.ledger.as_ref().unwrap(),
        );
        let (prepared_strategy, prepared_ledger, prepared_receipt) = prepared.into_parts();
        assert_eq!(prepared_strategy.value, 42);
        assert_eq!(prepared_receipt, receipt);
        assert_eq!(
            prepared_ledger.inspect_evidence().unwrap(),
            *successor.ledger.as_ref().unwrap(),
        );

        let chain_input = crate::AtomicStrategyLedgerInput::from_segments(
            &checkpoint_bytes,
            &receipt,
            None,
            vec![
                crate::AtomicStrategyLedgerSegment::new(
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
                crate::AtomicStrategyLedgerSegment::new(
                    &successor,
                    &successor_two,
                    &instruments,
                    &[],
                ),
            ],
        );
        let chain_candidate = crate::prepare_atomic_strategy_ledger_handoff(
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            chain_input,
        )
        .unwrap();
        assert_eq!(chain_candidate.strategy().value, 42);
        assert_eq!(
            chain_candidate.ledger().inspect_evidence().unwrap(),
            *successor_two.ledger.as_ref().unwrap(),
        );

        // Three independently selected checkpoints and two exact ledger
        // segments prove repeated offline restoration across two restarts.
        let checkpoint_one_bytes = apexes_strategy::checkpoint::capture(
            &CheckpointProbe {
                value: 42,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            identity.clone(),
            predecessor.receipt.through,
        )
        .unwrap();
        let checkpoint_two_bytes = apexes_strategy::checkpoint::capture(
            &CheckpointProbe {
                value: 43,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            identity.clone(),
            successor.receipt.through,
        )
        .unwrap();
        let checkpoint_three_bytes = apexes_strategy::checkpoint::capture(
            &CheckpointProbe {
                value: 44,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: None,
            },
            identity.clone(),
            successor_two.receipt.through,
        )
        .unwrap();
        let checkpoint_one_receipt = apexes_strategy::checkpoint::verify_checkpoint(
            &checkpoint_one_bytes,
            &identity,
            predecessor.receipt.through,
        )
        .unwrap();
        let checkpoint_two_receipt = apexes_strategy::checkpoint::verify_checkpoint(
            &checkpoint_two_bytes,
            &identity,
            successor.receipt.through,
        )
        .unwrap();
        let checkpoint_three_receipt = apexes_strategy::checkpoint::verify_checkpoint(
            &checkpoint_three_bytes,
            &identity,
            successor_two.receipt.through,
        )
        .unwrap();
        let repeatable_input = crate::RepeatableAtomicStrategyLedgerInput::new(
            vec![
                crate::AtomicStrategyCheckpoint::new(
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    &checkpoint_one_bytes,
                    &checkpoint_one_receipt,
                    None,
                ),
                crate::AtomicStrategyCheckpoint::new(
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    &checkpoint_two_bytes,
                    &checkpoint_two_receipt,
                    None,
                ),
                crate::AtomicStrategyCheckpoint::new(
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    CheckpointProbe {
                        value: 0,
                        restore_enabled: true,
                        fail_restore: false,
                        source_sha256: None,
                    },
                    &checkpoint_three_bytes,
                    &checkpoint_three_receipt,
                    None,
                ),
            ],
            vec![
                crate::AtomicStrategyLedgerSegment::new(
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
                crate::AtomicStrategyLedgerSegment::new(
                    &successor,
                    &successor_two,
                    &instruments,
                    &[],
                ),
            ],
        );
        let repeatable =
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(repeatable_input).unwrap();
        assert_eq!(repeatable.strategy().value, 44);
        assert_eq!(repeatable.receipts().len(), 3);
        assert_eq!(repeatable.receipts()[0], checkpoint_one_receipt);
        assert_eq!(repeatable.receipts()[1], checkpoint_two_receipt);
        assert_eq!(repeatable.receipts()[2], checkpoint_three_receipt);
        assert_eq!(
            repeatable.ledger().inspect_evidence().unwrap(),
            *successor_two.ledger.as_ref().unwrap(),
        );
        let (repeatable_strategy, repeatable_ledger, repeatable_receipts) = repeatable.into_parts();
        assert_eq!(repeatable_strategy.value, 44);
        assert_eq!(repeatable_receipts.len(), 3);
        assert_eq!(
            repeatable_ledger.inspect_evidence().unwrap(),
            *successor_two.ledger.as_ref().unwrap(),
        );

        let mut wrong_intermediate_cursor = checkpoint_two_receipt.clone();
        wrong_intermediate_cursor.cursor.ordinal += 1;
        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_two_bytes,
                            &wrong_intermediate_cursor,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            None,
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &successor,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::RestartChain)
        ));

        let mut corrupt_intermediate = checkpoint_two_bytes.clone();
        let corrupt_last = corrupt_intermediate.len() - 1;
        corrupt_intermediate[corrupt_last] = if corrupt_intermediate[corrupt_last] == b'0' {
            b'1'
        } else {
            b'0'
        };
        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &corrupt_intermediate,
                            &checkpoint_two_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            None,
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &successor,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Strategy(_))
        ));

        let source_pin = "c".repeat(64);
        let other_source = "d".repeat(64);
        let probe = |source_sha256: String, fail_restore: bool| CheckpointProbe {
            value: 0,
            restore_enabled: true,
            fail_restore,
            source_sha256: Some(source_sha256),
        };
        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            probe(source_pin.clone(), false),
                            probe(source_pin.clone(), false),
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            Some(&source_pin),
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            probe(other_source.clone(), false),
                            probe(other_source.clone(), false),
                            &checkpoint_two_bytes,
                            &checkpoint_two_receipt,
                            Some(&source_pin),
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            probe(source_pin.clone(), false),
                            probe(source_pin.clone(), false),
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            Some(&source_pin),
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &successor,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::SourceMismatch)
        ));

        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: true,
                                source_sha256: None
                            },
                            &checkpoint_two_bytes,
                            &checkpoint_two_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            None,
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &successor,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Strategy(_))
        ));

        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![crate::AtomicStrategyCheckpoint::new(
                        CheckpointProbe {
                            value: 0,
                            restore_enabled: true,
                            fail_restore: false,
                            source_sha256: None
                        },
                        CheckpointProbe {
                            value: 0,
                            restore_enabled: true,
                            fail_restore: false,
                            source_sha256: None
                        },
                        &checkpoint_one_bytes,
                        &checkpoint_one_receipt,
                        None,
                    )],
                    Vec::new(),
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::RestartChain)
        ));

        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_two_bytes,
                            &checkpoint_two_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            None,
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &changed,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::SegmentChain)
        ));

        assert!(matches!(
            crate::prepare_repeatable_atomic_strategy_ledger_recovery(
                crate::RepeatableAtomicStrategyLedgerInput::new(
                    vec![
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_one_bytes,
                            &checkpoint_one_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: false,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_two_bytes,
                            &checkpoint_two_receipt,
                            None,
                        ),
                        crate::AtomicStrategyCheckpoint::new(
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            CheckpointProbe {
                                value: 0,
                                restore_enabled: true,
                                fail_restore: false,
                                source_sha256: None
                            },
                            &checkpoint_three_bytes,
                            &checkpoint_three_receipt,
                            None,
                        ),
                    ],
                    vec![
                        crate::AtomicStrategyLedgerSegment::new(
                            &predecessor,
                            &successor,
                            &instruments,
                            fill_slice
                        ),
                        crate::AtomicStrategyLedgerSegment::new(
                            &successor,
                            &successor_two,
                            &instruments,
                            &[]
                        ),
                    ],
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::StrategyRoundTrip)
        ));

        let empty_chain = crate::AtomicStrategyLedgerInput::from_segments(
            &checkpoint_bytes,
            &receipt,
            None,
            Vec::new(),
        );
        assert!(matches!(
            crate::prepare_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                empty_chain,
            ),
            Err(crate::AtomicStrategyLedgerError::SegmentChain)
        ));

        let broken_chain = crate::AtomicStrategyLedgerInput::from_segments(
            &checkpoint_bytes,
            &receipt,
            None,
            vec![
                crate::AtomicStrategyLedgerSegment::new(
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
                crate::AtomicStrategyLedgerSegment::new(
                    &changed,
                    &successor_two,
                    &instruments,
                    &[],
                ),
            ],
        );
        assert!(matches!(
            crate::prepare_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                broken_chain,
            ),
            Err(crate::AtomicStrategyLedgerError::SegmentChain)
        ));

        let reordered_chain = crate::AtomicStrategyLedgerInput::from_segments(
            &checkpoint_bytes,
            &receipt,
            None,
            vec![
                crate::AtomicStrategyLedgerSegment::new(
                    &successor,
                    &successor_two,
                    &instruments,
                    &[],
                ),
                crate::AtomicStrategyLedgerSegment::new(
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
            ],
        );
        assert!(matches!(
            crate::prepare_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                reordered_chain,
            ),
            Err(crate::AtomicStrategyLedgerError::Receipt
                | crate::AtomicStrategyLedgerError::SegmentChain)
        ));

        let mut oversized_segments = Vec::new();
        for _ in 0..65 {
            oversized_segments.push(crate::AtomicStrategyLedgerSegment::new(
                &predecessor,
                &successor,
                &instruments,
                fill_slice,
            ));
        }
        assert!(matches!(
            crate::prepare_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                crate::AtomicStrategyLedgerInput::from_segments(
                    &checkpoint_bytes,
                    &receipt,
                    None,
                    oversized_segments,
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::SegmentChain)
        ));

        let mut changed_receipt = receipt.clone();
        changed_receipt.envelope_sha256 = "c".repeat(64);
        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &changed_receipt,
                    None,
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Receipt)
        ));

        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: false,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &receipt,
                    None,
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::StrategyRoundTrip)
        ));

        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: true,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &receipt,
                    None,
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Strategy(
                apexes_strategy::checkpoint::CheckpointError::Payload
            ))
        ));

        let mut wrong_cursor = receipt.clone();
        wrong_cursor.cursor.ordinal += 1;
        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &wrong_cursor,
                    None,
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Receipt)
        ));

        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &receipt,
                    Some(&"b".repeat(64)),
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::SourceMismatch)
        ));

        let mut corrupt_checkpoint = checkpoint_bytes.clone();
        let last = corrupt_checkpoint.len() - 1;
        corrupt_checkpoint[last] = if corrupt_checkpoint[last] == b'0' {
            b'1'
        } else {
            b'0'
        };
        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &corrupt_checkpoint,
                    &receipt,
                    None,
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Strategy(_))
        ));

        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &receipt,
                    None,
                    &predecessor,
                    &changed,
                    &instruments,
                    fill_slice
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Ledger(
                LedgerContinuityError::ApplicationMismatch
            ))
        ));
        assert!(matches!(
            crate::prepare_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: None
                },
                atomic_input(
                    &checkpoint_bytes,
                    &receipt,
                    None,
                    &predecessor,
                    &changed,
                    &instruments,
                    fill_slice
                ),
            ),
            Err(crate::AtomicStrategyLedgerError::Ledger(
                LedgerContinuityError::ApplicationMismatch
            ))
        ));

        let source_sha256 = "d".repeat(64);
        let source_strategy = CheckpointProbe {
            value: 42,
            restore_enabled: true,
            fail_restore: false,
            source_sha256: Some(source_sha256.clone()),
        };
        let source_bytes =
            apexes_strategy::checkpoint::capture(&source_strategy, identity.clone(), cursor)
                .unwrap();
        let source_receipt =
            apexes_strategy::checkpoint::verify_checkpoint(&source_bytes, &identity, cursor)
                .unwrap();
        let selection = crate::RecoverySelection::new_source_pinned(
            "a".repeat(64),
            source_receipt,
            HashMap::new(),
            source_sha256.clone(),
        )
        .unwrap();
        let selected_input = crate::AtomicStrategyLedgerInput::from_selection(
            &source_bytes,
            &selection,
            &predecessor,
            &successor,
            &instruments,
            fill_slice,
        )
        .unwrap();
        let prepared_source = crate::prepare_atomic_strategy_ledger_handoff(
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: Some(source_sha256.clone()),
            },
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: Some(source_sha256.clone()),
            },
            selected_input,
        )
        .unwrap();
        assert_eq!(prepared_source.strategy().value, 42);
        assert_eq!(prepared_source.receipt(), selection.receipt());
        assert_eq!(
            prepared_source.ledger().inspect_evidence().unwrap(),
            *successor.ledger.as_ref().unwrap(),
        );

        let source_chain_input = crate::AtomicStrategyLedgerInput::from_selection_segments(
            &source_bytes,
            &selection,
            vec![
                crate::AtomicStrategyLedgerSegment::new(
                    &predecessor,
                    &successor,
                    &instruments,
                    fill_slice,
                ),
                crate::AtomicStrategyLedgerSegment::new(
                    &successor,
                    &successor_two,
                    &instruments,
                    &[],
                ),
            ],
        )
        .unwrap();
        let prepared_source_chain = crate::prepare_atomic_strategy_ledger_handoff(
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: Some(source_sha256.clone()),
            },
            CheckpointProbe {
                value: 0,
                restore_enabled: true,
                fail_restore: false,
                source_sha256: Some(source_sha256.clone()),
            },
            source_chain_input,
        )
        .unwrap();
        assert_eq!(prepared_source_chain.strategy().value, 42);
        assert_eq!(
            prepared_source_chain.ledger().inspect_evidence().unwrap(),
            *successor_two.ledger.as_ref().unwrap(),
        );

        let mismatched_source_input = crate::AtomicStrategyLedgerInput::from_selection(
            &source_bytes,
            &selection,
            &predecessor,
            &successor,
            &instruments,
            fill_slice,
        )
        .unwrap();
        assert!(matches!(
            crate::inspect_atomic_strategy_ledger_handoff(
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: Some(source_sha256.clone())
                },
                CheckpointProbe {
                    value: 0,
                    restore_enabled: true,
                    fail_restore: false,
                    source_sha256: Some("e".repeat(64))
                },
                mismatched_source_input,
            ),
            Err(crate::AtomicStrategyLedgerError::SourceMismatch)
        ));
    }

    #[test]
    fn isolated_application_reproduces_full_ledger_and_refuses_changed_application_order() {
        use apexes_backtest::{
            ledger::PortfolioLedger,
            observation_receipt::{
                CapturedObservations, CompletedObservation, FillObservationPrefix,
                ObservationClock, ObservationReceipt, OpeningLedgerSnapshot, RiskFillObservation,
            },
        };
        use apexes_core::{MarketEvent, TradeEvent};
        let (opening, _, _, _, instruments, fills) = fixture();
        let allocation = crate::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: opening.predecessor.clone(),
            owner_fingerprint: "owner".into(),
            captured_at: opening.wallet.window.finished_at,
            balances: vec![("BTC".into(), dec!(4)), ("USDT".into(), dec!(1000))],
        };
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let mut records = Vec::new();
        let mut ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            HashMap::from([("USDT".into(), dec!(1360))]),
        );
        let opening_fill = Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Buy,
            price: dec!(90),
            quantity: dec!(4),
            fee: Decimal::ZERO,
            fee_currency: Some("USDT".into()),
            filled_at: at(0),
            leverage: None,
            margin_mode: None,
        };
        ledger.observe_spot_price("BTCUSDT", at(0), dec!(90));
        ledger.apply_fill(&opening_fill).unwrap();
        let opening_ledger = ledger.inspect_evidence().unwrap();
        assert_eq!(opening_ledger.balances, allocation.balances);
        assert_eq!(opening_ledger.positions[0].quantity, dec!(4));
        let mut prefixes = Vec::new();
        let mut callbacks = Vec::new();
        for (i, fill) in fills.iter().enumerate() {
            let event = MarketEvent::Trade(TradeEvent {
                symbol: fill.symbol.clone(),
                venue: fill.venue,
                price: fill.price,
                quantity: fill.quantity,
                side: None,
                trade_id: None,
                timestamp: fill.filled_at,
            });
            let cursor = StateCursor {
                ordinal: 2 + i as u64,
                observed_at: fill.filled_at,
            };
            records.push(CompletedObservation { cursor, event });
            ledger.observe_spot_price(&fill.symbol, fill.filled_at, fill.price);
            ledger.apply_fill(fill).unwrap();
            prefixes.push(FillObservationPrefix {
                fill_id: fill.id,
                observations: i + 1,
            });
            let mut positions = ledger
                .positions()
                .iter()
                .map(|(s, p)| (s.clone(), p.quantity))
                .collect::<Vec<_>>();
            let mut balances = ledger
                .balances()
                .iter()
                .map(|(s, b)| (s.clone(), *b))
                .collect::<Vec<_>>();
            positions.sort_by(|a, b| a.0.cmp(&b.0));
            balances.sort_by(|a, b| a.0.cmp(&b.0));
            callbacks.push(RiskFillObservation {
                fill_id: fill.id,
                observations: i + 1,
                applied_fills: i + 1,
                positions,
                balances,
            });
        }
        let receipt = ObservationReceipt::build(
            opening.predecessor.cursor,
            StateCursor {
                ordinal: 4,
                observed_at: fills[2].filled_at,
            },
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap();
        let capture = CapturedObservations {
            receipt,
            scope,
            records,
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(ledger.inspect_evidence().unwrap()),
            opening_ledger: Some(OpeningLedgerSnapshot {
                captured_at: at(1),
                ledger: opening_ledger.clone(),
            }),
            fill_observation_prefixes: Some(prefixes),
            opening_risk: None,
            closing_risk_captured_at: Some(at(5)),
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
            equity_observations: None,
        };
        let compare = |capture: &apexes_backtest::observation_receipt::CapturedObservations| {
            crate::recovery_ledger_application::compare_applied_ledger(
                capture,
                &instruments,
                &opening,
                &allocation,
                &fills,
            )
        };
        compare(&capture).unwrap();
        let replay = |capture: &CapturedObservations| {
            crate::recovery_ledger_application::compare_replayed_risk_fills(
                capture,
                &instruments,
                &opening,
                &allocation,
                &fills,
            )
        };
        let mut qualified = capture.clone();
        qualified.registered_risk = Some(
            apexes_risk::CompositeRiskChecker::new()
                .inspect_registered_state()
                .unwrap(),
        );
        qualified.risk_fill_observations = Some(callbacks);
        replay(&qualified).unwrap();
        let mut changed = qualified.clone();
        changed.risk_fill_observations.as_mut().unwrap()[0].balances[0].1 += dec!(1);
        assert_eq!(
            replay(&changed),
            Err(LedgerContinuityError::RiskFillMismatch)
        );
        let mut changed = qualified.clone();
        changed.risk_fill_observations.as_mut().unwrap().remove(0);
        assert_eq!(
            replay(&changed),
            Err(LedgerContinuityError::RiskFillMismatch)
        );
        let replay_margin = |capture: &CapturedObservations| {
            crate::recovery_ledger_application::compare_replayed_margin_ticks(
                capture,
                &instruments,
                &opening,
                &allocation,
                &fills,
            )
        };
        let mut margin = qualified.clone();
        margin.margin_ticks = Some(
            margin
                .records
                .iter()
                .enumerate()
                .map(
                    |(i, r)| apexes_backtest::observation_receipt::MarginTickObservation {
                        observation: i + 1,
                        applied_fills: i + 1,
                        funding_boundary: DateTime::from_timestamp(
                            (r.cursor.observed_at.timestamp() / 28800) * 28800,
                            0,
                        )
                        .unwrap(),
                        statuses: vec![],
                    },
                )
                .collect(),
        );
        replay_margin(&margin).unwrap();
        let mut wrong = margin.clone();
        wrong.margin_ticks.as_mut().unwrap()[0].statuses.push((
            "BTCUSDT".into(),
            apexes_strategy::PositionMarginStatus {
                margin_ratio: Some(dec!(1)),
                liquidation_price: None,
            },
        ));
        assert!(wrong.encode_durable().is_ok());
        assert_eq!(
            replay_margin(&wrong),
            Err(LedgerContinuityError::MarginTickMismatch)
        );
        let mut wrong = margin.clone();
        wrong.margin_ticks.as_mut().unwrap().remove(0);
        assert_eq!(
            replay_margin(&wrong),
            Err(LedgerContinuityError::MarginTickMismatch)
        );
        margin.margin_ticks = None;
        assert_eq!(
            replay_margin(&margin),
            Err(LedgerContinuityError::MarginTickMismatch)
        );
        let mut changed = qualified;
        changed.risk_fill_observations = None;
        assert_eq!(
            replay(&changed),
            Err(LedgerContinuityError::RiskFillMismatch)
        );
        let mut altered_opening = capture.clone();
        altered_opening
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .balances[0]
            .1 += dec!(1);
        assert_eq!(
            compare(&altered_opening),
            Err(LedgerContinuityError::Balance)
        );
        let mut incomplete_opening = capture.clone();
        incomplete_opening
            .opening_ledger
            .as_mut()
            .unwrap()
            .ledger
            .fee_valuation = None;
        assert_eq!(
            compare(&incomplete_opening),
            Err(LedgerContinuityError::RestoreMismatch),
        );

        let mut altered = capture.clone();
        altered.ledger.as_mut().unwrap().balances[0].1 += dec!(1);
        assert_eq!(
            compare(&altered),
            Err(LedgerContinuityError::ApplicationMismatch)
        );
        let mut altered = capture.clone();
        altered.fill_observation_prefixes.as_mut().unwrap()[1].fill_id = fills[0].id;
        assert_eq!(compare(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = capture;
        altered.fill_observation_prefixes = None;
        assert_eq!(compare(&altered), Err(LedgerContinuityError::FeeMismatch));
    }

    #[test]
    fn independent_equity_replay_checks_prefix_balances_and_causal_marks() {
        use apexes_backtest::{
            ledger::PortfolioLedger,
            observation_receipt::{
                CapturedObservations, CompletedObservation, EquityBalanceInput, EquityObservation,
                FillObservationPrefix, ObservationClock, ObservationReceipt,
            },
        };
        use apexes_core::{MarkPriceUpdate, MarketEvent};
        let (opening, _, _, _, instruments, mut fills) = fixture();
        fills.truncate(1);
        fills[0].fee = dec!(0);
        fills[0].fee_currency = None;
        let allocation = crate::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: opening.predecessor.clone(),
            owner_fingerprint: "owner".into(),
            captured_at: opening.wallet.window.finished_at,
            balances: vec![("BTC".into(), dec!(4)), ("USDT".into(), dec!(1000))],
        };
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let records = [dec!(100), dec!(120)]
            .into_iter()
            .enumerate()
            .map(|(i, price)| {
                let timestamp = at(2 + i as i64);
                CompletedObservation {
                    cursor: StateCursor {
                        ordinal: 2 + i as u64,
                        observed_at: timestamp,
                    },
                    event: MarketEvent::MarkPrice(MarkPriceUpdate {
                        symbol: "BTCUSDT".into(),
                        venue: Venue::Binance,
                        mark_price: price,
                        timestamp,
                        funding: None,
                    }),
                }
            })
            .collect::<Vec<_>>();
        let through = records[1].cursor;
        let receipt = ObservationReceipt::build(
            opening.predecessor.cursor,
            through,
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap();
        let mut ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            allocation.balances.iter().cloned().collect(),
        );
        ledger.apply_fill(&fills[0]).unwrap();
        let sample = |observation, applied_fills, btc, usdt, price, valuation| EquityObservation {
            observation,
            applied_fills,
            funding_boundary: DateTime::from_timestamp((at(2).timestamp() / 28800) * 28800, 0)
                .unwrap(),
            inputs: vec![
                EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: btc,
                    mark: Some(price),
                },
                EquityBalanceInput {
                    asset: "USDT".into(),
                    balance: usdt,
                    mark: None,
                },
            ],
            valuation: Some(valuation),
            dispatched: valuation,
        };
        let capture = CapturedObservations {
            receipt,
            scope,
            records,
            registered_risk: Some(
                apexes_risk::CompositeRiskChecker::new()
                    .inspect_registered_state()
                    .unwrap(),
            ),
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(ledger.inspect_evidence().unwrap()),
            opening_ledger: None,
            fill_observation_prefixes: Some(vec![FillObservationPrefix {
                fill_id: fills[0].id,
                observations: 1,
            }]),
            opening_risk: None,
            closing_risk_captured_at: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
            equity_observations: Some(vec![
                sample(1, 0, dec!(4), dec!(1000), dec!(100), dec!(1400)),
                sample(2, 1, dec!(5), dec!(900), dec!(120), dec!(1500)),
            ]),
        };
        let compare = |c: &CapturedObservations| {
            crate::recovery_ledger_application::compare_replayed_equity(
                c,
                &instruments,
                &opening,
                &allocation,
                &fills,
            )
        };
        compare(&capture).unwrap();
        let mut changed = capture.clone();
        // Self-consistent arithmetic, but the mark belongs to the next event.
        changed.equity_observations.as_mut().unwrap()[0] =
            sample(1, 0, dec!(4), dec!(1000), dec!(120), dec!(1480));
        assert!(changed.encode_durable().is_ok());
        assert_eq!(
            compare(&changed),
            Err(LedgerContinuityError::EquityMismatch)
        );
        let mut changed = capture.clone();
        changed.equity_observations.as_mut().unwrap()[0] =
            sample(1, 0, dec!(5), dec!(900), dec!(100), dec!(1400));
        assert!(changed.encode_durable().is_ok());
        assert_eq!(
            compare(&changed),
            Err(LedgerContinuityError::EquityMismatch)
        );
        let mut changed = capture.clone();
        let first = &mut changed.equity_observations.as_mut().unwrap()[0];
        first.inputs[0].mark = None;
        first.valuation = Some(dec!(1004));
        first.dispatched = dec!(1004);
        assert!(changed.encode_durable().is_ok());
        assert_eq!(
            compare(&changed),
            Err(LedgerContinuityError::EquityMismatch)
        );
        // A fully self-consistent, independently rehashed consumer-time
        // history may still contain an old opening mark. Keep the source
        // times unchanged; only consumer availability advances.
        for (age, expected) in [
            (300, Ok(())),
            (301, Err(LedgerContinuityError::EquityMismatch)),
        ] {
            let mut delayed = capture.clone();
            for record in &mut delayed.records {
                record.cursor.observed_at += chrono::TimeDelta::seconds(age);
            }
            let through = delayed.records.last().unwrap().cursor;
            delayed.receipt = ObservationReceipt::build(
                capture.receipt.predecessor,
                through,
                ObservationClock::ConsumerUtc,
                &delayed.scope,
                &delayed.records,
            )
            .unwrap();
            for (sample, record) in delayed
                .equity_observations
                .as_mut()
                .unwrap()
                .iter_mut()
                .zip(&delayed.records)
            {
                sample.funding_boundary = DateTime::from_timestamp(
                    (record.cursor.observed_at.timestamp() / 28800) * 28800,
                    0,
                )
                .unwrap();
            }
            assert!(delayed.encode_durable().is_ok());
            assert_eq!(compare(&delayed), expected);
        }
        let tick = |timestamp| {
            MarketEvent::Tick(apexes_core::Tick {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bid_price: dec!(119),
                bid_size: dec!(1),
                ask_price: dec!(121),
                ask_size: dec!(1),
                timestamp,
            })
        };
        // Rehash every candidate from its independently selected event
        // history. The captured equity is arithmetically consistent even
        // when its causal source is expired or regressed.
        let candidate = |event: MarketEvent, available, price: Decimal| {
            let mut c = capture.clone();
            c.records[1].event = event;
            c.records[1].cursor.observed_at = available;
            c.receipt = ObservationReceipt::build(
                capture.receipt.predecessor,
                c.records[1].cursor,
                ObservationClock::ConsumerUtc,
                &c.scope,
                &c.records,
            )
            .unwrap();
            let mut second = sample(2, 1, dec!(5), dec!(900), price, dec!(900) + dec!(5) * price);
            second.funding_boundary =
                DateTime::from_timestamp((available.timestamp() / 28800) * 28800, 0).unwrap();
            c.equity_observations.as_mut().unwrap()[1] = second;
            assert!(c.encode_durable().is_ok());
            c
        };
        let mark = |timestamp, mark_price| {
            MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                mark_price,
                timestamp,
                funding: None,
            })
        };
        for (event, available, price, expected) in [
            // No intervening mark: the first source remains usable exactly
            // through the five-minute limit, not a second longer.
            (tick(at(302)), at(302), dec!(100), Ok(())),
            (
                tick(at(303)),
                at(303),
                dec!(100),
                Err(LedgerContinuityError::EquityMismatch),
            ),
            // A newer mark arriving after the old one expires is valid at
            // this sample, provided no earlier sample used an expired mark.
            (mark(at(303), dec!(120)), at(303), dec!(120), Ok(())),
            // An unchanged source time never refreshes a mark.
            (mark(at(2), dec!(100)), at(302), dec!(100), Ok(())),
            (
                mark(at(2), dec!(100)),
                at(303),
                dec!(100),
                Err(LedgerContinuityError::EquityMismatch),
            ),
            // Arrival ordering cannot legitimize older or conflicting sources.
            (
                mark(at(1), dec!(120)),
                at(3),
                dec!(120),
                Err(LedgerContinuityError::EquityMismatch),
            ),
            (
                mark(at(2), dec!(120)),
                at(3),
                dec!(120),
                Err(LedgerContinuityError::EquityMismatch),
            ),
            // A replacement can itself be too old.
            (
                mark(at(3), dec!(120)),
                at(304),
                dec!(120),
                Err(LedgerContinuityError::EquityMismatch),
            ),
        ] {
            assert_eq!(compare(&candidate(event, available, price)), expected);
        }

        // A quote-only opening does not need a mark, but the first
        // subsequent nonquote balance must have one. No trade or tick
        // may substitute for a missing risk mark.
        let mut opening_quote = opening.clone();
        opening_quote.wallet.balances.get_mut("BTC").unwrap().free = dec!(0);
        let mut allocation_quote = allocation.clone();
        allocation_quote.balances[0].1 = dec!(0);
        let mut quote_ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            allocation_quote.balances.iter().cloned().collect(),
        );
        quote_ledger.apply_fill(&fills[0]).unwrap();
        let mut missing = capture.clone();
        missing.ledger = Some(quote_ledger.inspect_evidence().unwrap());
        missing.records[0].event = tick(at(2));
        missing.records[1].event = tick(at(3));
        missing.receipt = ObservationReceipt::build(
            capture.receipt.predecessor,
            missing.records[1].cursor,
            ObservationClock::SourceAvailability,
            &missing.scope,
            &missing.records,
        )
        .unwrap();
        let mut first = sample(1, 0, dec!(0), dec!(1000), dec!(100), dec!(1000));
        first.inputs.remove(0);
        let mut second = sample(2, 1, dec!(1), dec!(900), dec!(1), dec!(901));
        second.inputs[0].mark = None;
        missing.equity_observations = Some(vec![first, second]);
        assert!(missing.encode_durable().is_ok());
        assert_eq!(
            crate::recovery_ledger_application::compare_replayed_equity(
                &missing,
                &instruments,
                &opening_quote,
                &allocation_quote,
                &fills,
            ),
            Err(LedgerContinuityError::EquityMismatch)
        );
        let mut legacy = capture;
        legacy.equity_observations = None;
        assert_eq!(compare(&legacy), Err(LedgerContinuityError::EquityMismatch));
    }

    #[test]
    fn multi_asset_opening_equity_preview_requires_complete_causal_marks_without_cold_authority() {
        use crate::recovery_ledger_application::{
            compare_applied_ledger, compare_replayed_equity, preview_opening_equity,
        };
        use crate::{CoherentInspectionError, OpeningObservationEvidence};
        use apexes_backtest::{
            ledger::PortfolioLedger,
            observation_receipt::{
                CapturedObservations, CompletedObservation, EquityBalanceInput, EquityObservation,
                ObservationClock, ObservationReceipt,
            },
        };
        use apexes_core::{MarkPriceUpdate, MarketEvent};

        let (mut opening, _, _, _, mut instruments, _) = fixture();
        opening.wallet.owner_fingerprint = "a".repeat(64);
        opening.predecessor.cursor.ordinal = 3;
        instruments.push(
            Instrument::new(
                "BNBUSDT",
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some("BNB".into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.001),
                dec!(1),
            )
            .unwrap(),
        );
        let allocation = crate::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: opening.predecessor.clone(),
            owner_fingerprint: opening.wallet.owner_fingerprint.clone(),
            captured_at: opening.wallet.window.finished_at,
            balances: vec![
                ("BNB".into(), dec!(1)),
                ("BTC".into(), dec!(4)),
                ("USDT".into(), dec!(1000)),
            ],
        };
        let scope = instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let record = |ordinal, time, symbol: &str, price| CompletedObservation {
            cursor: StateCursor {
                ordinal,
                observed_at: at(time),
            },
            event: MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: symbol.into(),
                venue: Venue::Binance,
                mark_price: price,
                timestamp: at(time),
                funding: None,
            }),
        };
        let history = |records: &[CompletedObservation]| {
            let receipt = ObservationReceipt::build(
                StateCursor {
                    ordinal: opening.predecessor.cursor.ordinal - records.len() as u64,
                    observed_at: at(-400),
                },
                opening.predecessor.cursor,
                ObservationClock::SourceAvailability,
                &scope,
                records,
            )
            .unwrap();
            OpeningObservationEvidence::new(
                opening.wallet.owner_fingerprint.clone(),
                opening.predecessor.clone(),
                receipt,
            )
            .unwrap()
        };
        let first = record(4, 2, "BTCUSDT", dec!(110));
        let ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            allocation.balances.iter().cloned().collect(),
        );
        let cold_marks = HashMap::from([("BTC".into(), dec!(110))]);
        let retained_equity = ledger.equity(&cold_marks).unwrap();
        assert_eq!(retained_equity, dec!(1441));
        let retained = EquityObservation {
            observation: 1,
            applied_fills: 0,
            funding_boundary: DateTime::from_timestamp((at(2).timestamp() / 28800) * 28800, 0)
                .unwrap(),
            inputs: vec![
                EquityBalanceInput {
                    asset: "BNB".into(),
                    balance: dec!(1),
                    mark: None,
                },
                EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: dec!(4),
                    mark: Some(dec!(110)),
                },
                EquityBalanceInput {
                    asset: "USDT".into(),
                    balance: dec!(1000),
                    mark: None,
                },
            ],
            valuation: Some(retained_equity),
            dispatched: retained_equity,
        };
        let capture = CapturedObservations {
            receipt: ObservationReceipt::build(
                opening.predecessor.cursor,
                first.cursor,
                ObservationClock::SourceAvailability,
                &scope,
                std::slice::from_ref(&first),
            )
            .unwrap(),
            scope: scope.clone(),
            records: vec![first.clone()],
            registered_risk: Some(
                apexes_risk::CompositeRiskChecker::new()
                    .inspect_registered_state()
                    .unwrap(),
            ),
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(ledger.inspect_evidence().unwrap()),
            opening_ledger: None,
            fill_observation_prefixes: Some(vec![]),
            opening_risk: None,
            closing_risk_captured_at: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
            equity_observations: Some(vec![retained.clone()]),
        };
        assert!(capture.encode_durable().is_ok());
        compare_applied_ledger(&capture, &instruments, &opening, &allocation, &[]).unwrap();
        assert_eq!(
            compare_replayed_equity(&capture, &instruments, &opening, &allocation, &[]),
            Err(LedgerContinuityError::EquityMismatch)
        );
        let records = vec![
            record(2, -10, "BTCUSDT", dec!(100)),
            record(3, 0, "BNBUSDT", dec!(300)),
        ];
        let selected = history(&records);
        // Reconstruct every sample from the independently selected marks.
        // The original cold inputs are independently scripted below.
        use crate::recovery_ledger_application::{
            project_no_order_equity, reconstruct_opening_marks,
        };
        let run_history = |candidate: &CapturedObservations, counts| {
            let projection = reconstruct_opening_marks(
                &instruments,
                &opening,
                &allocation,
                (&selected, &records),
            )
            .unwrap();
            project_no_order_equity(
                projection,
                opening.predecessor.cursor,
                opening.wallet.window.finished_at,
                candidate,
                counts,
            )
        };
        let candidate = |next: CompletedObservation, last: CompletedObservation| {
            let mut candidate = capture.clone();
            candidate.records.extend([next, last]);
            candidate.receipt = ObservationReceipt::build(
                opening.predecessor.cursor,
                candidate.records.last().unwrap().cursor,
                ObservationClock::ConsumerUtc,
                &scope,
                &candidate.records,
            )
            .unwrap();
            let mut cold_marks = HashMap::new();
            candidate.equity_observations = Some(
                candidate
                    .records
                    .iter()
                    .enumerate()
                    .map(|(i, record)| {
                        let MarketEvent::MarkPrice(m) = &record.event else {
                            unreachable!()
                        };
                        let asset = if m.symbol == "BTCUSDT" { "BTC" } else { "BNB" };
                        cold_marks.insert(asset.to_string(), m.mark_price);
                        let mut sample = retained.clone();
                        sample.observation = i + 1;
                        sample.funding_boundary = DateTime::from_timestamp(
                            (record.cursor.observed_at.timestamp() / 28800) * 28800,
                            0,
                        )
                        .unwrap();
                        for input in &mut sample.inputs {
                            input.mark = cold_marks.get(&input.asset).copied();
                        }
                        sample.dispatched = ledger.equity(&cold_marks).unwrap();
                        sample.valuation = Some(sample.dispatched);
                        sample
                    })
                    .collect(),
            );
            assert!(candidate.encode_durable().is_ok());
            candidate
        };
        // At age exactly 300 the BNB mark still qualifies. Replace it
        // at the next sample, preserving the BTC source.
        let good = candidate(
            record(5, 300, "BTCUSDT", dec!(120)),
            record(6, 301, "BNBUSDT", dec!(310)),
        );
        let projected = run_history(&good, (0, 0)).unwrap();
        assert_eq!(
            projected.iter().map(|s| s.first_equity).collect::<Vec<_>>(),
            vec![dec!(1740), dec!(1780), dec!(1790)]
        );
        assert_eq!(
            projected[1].first_mark_sources,
            vec![("BNB".into(), at(0)), ("BTC".into(), at(300))]
        );
        assert_eq!(
            projected[2].first_mark_sources,
            vec![("BNB".into(), at(301)), ("BTC".into(), at(300))]
        );
        assert_eq!(
            projected[2].first_inputs,
            projected[2].retained_first.inputs
        );
        // Replay an independently applied quote-fee buy followed by a
        // native-fee partial sale, preserving the pre-start BNB mark.
        use crate::recovery_ledger_application::project_executed_equity;
        use apexes_backtest::observation_receipt::FillObservationPrefix;
        let (_, _, _, _, _, mut executed_fills) = fixture();
        executed_fills.truncate(2);
        executed_fills[0].fee = dec!(0.10);
        executed_fills[0].fee_currency = Some("USDT".into());
        executed_fills[1].quantity = dec!(0.5);
        executed_fills[1].price = dec!(110);
        executed_fills[1].fee = dec!(0.0005);
        executed_fills[1].fee_currency = Some("BTC".into());
        let mut executed = candidate(
            record(5, 3, "BTCUSDT", dec!(120)),
            record(6, 4, "BNBUSDT", dec!(310)),
        );
        let mut executed_ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            allocation.balances.iter().cloned().collect(),
        );
        let samples = executed.equity_observations.as_mut().unwrap();
        for (i, sample) in samples.iter_mut().enumerate().skip(1) {
            executed_ledger.apply_fill(&executed_fills[i - 1]).unwrap();
            sample.applied_fills = i;
            for input in &mut sample.inputs {
                input.balance = executed_ledger.balances()[&input.asset];
            }
            sample.valuation = Some(
                sample
                    .inputs
                    .iter()
                    .map(|r| r.balance * r.mark.unwrap_or(dec!(1)))
                    .sum(),
            );
            sample.dispatched = sample.valuation.unwrap();
        }
        executed.ledger = Some(executed_ledger.inspect_evidence().unwrap());
        executed.fill_observation_prefixes = Some(vec![
            FillObservationPrefix {
                fill_id: executed_fills[0].id,
                observations: 1,
            },
            FillObservationPrefix {
                fill_id: executed_fills[1].id,
                observations: 2,
            },
        ]);
        assert!(executed.encode_durable().is_ok());
        compare_applied_ledger(
            &executed,
            &instruments,
            &opening,
            &allocation,
            &executed_fills,
        )
        .unwrap();
        let run_execution = |candidate: &CapturedObservations, fills: &[Fill], counts| {
            let projection = reconstruct_opening_marks(
                &instruments,
                &opening,
                &allocation,
                (&selected, &records),
            )
            .unwrap();
            project_executed_equity(
                projection,
                opening.wallet.window.finished_at,
                candidate,
                fills,
                counts,
            )
        };
        let replay = run_execution(&executed, &executed_fills, (2, 2)).unwrap();
        // Independently preserve actual callback rows from the ledger, not
        // from the counterfactual equity replay.
        use apexes_backtest::observation_receipt::RiskFillObservation;
        let mut callback_capture = executed.clone();
        let mut callback_ledger = PortfolioLedger::new(
            instruments
                .iter()
                .map(|i| (i.symbol.clone(), i.clone()))
                .collect(),
            allocation.balances.iter().cloned().collect(),
        );
        let callbacks = executed_fills
            .iter()
            .enumerate()
            .map(|(i, f)| {
                callback_ledger.apply_fill(f).unwrap();
                let mut positions = callback_ledger
                    .positions()
                    .iter()
                    .map(|(s, p)| (s.clone(), p.quantity))
                    .collect::<Vec<_>>();
                let mut balances = callback_ledger
                    .balances()
                    .iter()
                    .map(|(s, v)| (s.clone(), *v))
                    .collect::<Vec<_>>();
                positions.sort_by(|a, b| a.0.cmp(&b.0));
                balances.sort_by(|a, b| a.0.cmp(&b.0));
                RiskFillObservation {
                    fill_id: f.id,
                    observations: i + 1,
                    applied_fills: i + 1,
                    positions,
                    balances,
                }
            })
            .collect::<Vec<_>>();
        callback_capture.risk_fill_observations = Some(callbacks.clone());
        assert!(callback_capture.encode_durable().is_ok());
        let run_callbacks = |candidate: &CapturedObservations| {
            let projection = reconstruct_opening_marks(
                &instruments,
                &opening,
                &allocation,
                (&selected, &records),
            )
            .unwrap();
            crate::recovery_ledger_application::project_execution(
                projection,
                opening.wallet.window.finished_at,
                candidate,
                &executed_fills,
                (2, 2),
                true,
            )
        };
        let (sample_replay, callback_replay) = run_callbacks(&callback_capture).unwrap();
        assert_eq!(sample_replay, replay);
        assert_eq!(callback_replay.len(), 2);
        assert_eq!(callback_replay[0].retained, callbacks[0]);
        assert_eq!(callback_replay[1].retained, callbacks[1]);
        assert_eq!(callback_replay[0].equity, dec!(1749.90));
        assert_eq!(callback_replay[1].equity, dec!(1794.84));
        assert_eq!(
            callback_replay[0].cursor,
            callback_capture.records[0].cursor
        );
        assert_eq!(
            callback_replay[1].cursor,
            callback_capture.records[1].cursor
        );
        assert_eq!(
            callback_replay[0].sources,
            vec![("BNB".into(), at(0)), ("BTC".into(), at(2))]
        );
        assert_eq!(
            callback_replay[1].sources,
            vec![("BNB".into(), at(0)), ("BTC".into(), at(3))]
        );
        let mut wrong = callback_capture.clone();
        wrong.risk_fill_observations.as_mut().unwrap()[0].balances[0].1 += dec!(1);
        assert!(wrong.encode_durable().is_ok());
        assert!(run_callbacks(&wrong).is_err());
        let mut wrong = callback_capture.clone();
        wrong.risk_fill_observations.as_mut().unwrap()[0].positions[0].1 += dec!(1);
        assert!(wrong.encode_durable().is_ok());
        assert!(run_callbacks(&wrong).is_err());
        let mut missing = callback_capture.clone();
        missing.risk_fill_observations.as_mut().unwrap().pop();
        assert!(missing.encode_durable().is_ok());
        assert!(run_callbacks(&missing).is_err());
        let mut wrong = callback_capture.clone();
        wrong.risk_fill_observations.as_mut().unwrap().reverse();
        assert!(run_callbacks(&wrong).is_err());
        assert!(run_callbacks(&executed).is_err());

        assert_eq!(replay[0].first_equity, dec!(1740));
        assert_eq!(replay[1].first_equity, dec!(1799.90));
        assert_eq!(replay[2].first_equity, dec!(1804.84));
        assert_eq!(replay[1].first_inputs[1].balance, dec!(5));
        assert_eq!(replay[1].first_inputs[2].balance, dec!(899.90));
        assert_eq!(replay[2].first_inputs[1].balance, dec!(4.4995));
        assert_eq!(replay[2].first_inputs[2].balance, dec!(954.90));
        assert_eq!(
            replay[1].first_mark_sources,
            vec![("BNB".into(), at(0)), ("BTC".into(), at(3))]
        );
        assert_eq!(
            replay[2].first_mark_sources,
            vec![("BNB".into(), at(4)), ("BTC".into(), at(3))]
        );
        assert_eq!(replay[1].retained_first.valuation, Some(dec!(1500.90)));
        assert_eq!(replay[2].retained_first.valuation, Some(dec!(1804.84)));
        let mut shuffled = executed_fills.clone();
        shuffled.reverse();
        assert_eq!(replay, run_execution(&executed, &shuffled, (2, 2)).unwrap());
        let mut invalid = executed.clone();
        invalid.equity_observations.as_mut().unwrap()[1].inputs[1].balance += dec!(1);
        assert!(run_execution(&invalid, &executed_fills, (2, 2)).is_err());
        invalid = executed.clone();
        invalid.fill_observation_prefixes.as_mut().unwrap()[1].fill_id = executed_fills[0].id;
        assert!(run_execution(&invalid, &executed_fills, (2, 2)).is_err());
        invalid = executed.clone();
        invalid.fill_observation_prefixes = None;
        assert!(run_execution(&invalid, &executed_fills, (2, 2)).is_err());
        assert!(run_execution(&executed, &executed_fills, (2, 1)).is_err());
        let mut external = executed_fills.clone();
        external[0].fee_currency = Some("BNB".into());
        assert!(run_execution(&executed, &external, (2, 2)).is_err());
        // A later update to another asset cannot rescue a stale BNB mark.
        let expired = candidate(
            record(5, 300, "BTCUSDT", dec!(120)),
            record(6, 301, "BTCUSDT", dec!(125)),
        );
        assert!(matches!(
            run_history(&expired, (0, 0)),
            Err(CoherentInspectionError::Ledger(
                LedgerContinuityError::EquityMismatch
            ))
        ));
        let mut reordered = record(6, 301, "BTCUSDT", dec!(125));
        let MarketEvent::MarkPrice(m) = &mut reordered.event else {
            unreachable!()
        };
        m.timestamp = at(299);
        let reordered = candidate(record(5, 300, "BTCUSDT", dec!(120)), reordered);
        assert!(run_history(&reordered, (0, 0)).is_err());
        let mut duplicate = record(5, 300, "BTCUSDT", dec!(110));
        let MarketEvent::MarkPrice(m) = &mut duplicate.event else {
            unreachable!()
        };
        m.timestamp = at(2);
        let duplicate = candidate(duplicate, record(6, 303, "BNBUSDT", dec!(310)));
        assert!(run_history(&duplicate, (0, 0)).is_err());
        assert!(run_history(&good, (1, 0)).is_err());
        assert!(run_history(&good, (1, 1)).is_err());
        let mut bad = good.clone();
        bad.fill_observation_prefixes = None;
        assert!(run_history(&bad, (0, 0)).is_err());
        bad = good.clone();
        bad.fill_observation_prefixes = Some(vec![
            apexes_backtest::observation_receipt::FillObservationPrefix {
                fill_id: FillId(Uuid::new_v4()),
                observations: 2,
            },
        ]);
        assert!(run_history(&bad, (0, 0)).is_err());
        bad = good.clone();
        bad.equity_observations.as_mut().unwrap()[1].applied_fills = 1;
        assert!(run_history(&bad, (0, 0)).is_err());
        bad = good.clone();
        bad.equity_observations.as_mut().unwrap().pop();
        assert!(run_history(&bad, (0, 0)).is_err());
        bad = good.clone();
        bad.equity_observations.as_mut().unwrap()[1].inputs[0].balance = dec!(2);
        assert!(run_history(&bad, (0, 0)).is_err());

        let inspect = |evidence: &OpeningObservationEvidence,
                       records: &[CompletedObservation],
                       sample: &EquityObservation| {
            preview_opening_equity(
                &instruments,
                &opening,
                &allocation,
                (evidence, records),
                &first,
                sample,
            )
        };
        let preview = inspect(&selected, &records, &retained).unwrap();
        assert_eq!(preview.first_equity, dec!(1740));
        assert_eq!(preview.first_observed_at, at(2));
        assert_eq!(
            preview.first_mark_sources,
            vec![("BNB".into(), at(0)), ("BTC".into(), at(2))]
        );
        let mut expected = retained.inputs.clone();
        expected[0].mark = Some(dec!(300));
        assert_eq!(preview.first_inputs, expected);
        assert_eq!(preview.retained_first, retained);
        assert!(!preview.matches_retained());

        // Rehashed histories are still insufficient without complete,
        // unambiguous fresh coverage, both at the checkpoint and first sample.
        for invalid in [
            vec![record(3, 0, "BTCUSDT", dec!(100))],
            vec![record(3, 0, "BNBUSDT", dec!(300))], // first BTC update cannot repair incomplete pre-start history
            vec![
                record(2, -301, "BTCUSDT", dec!(100)),
                record(3, 0, "BNBUSDT", dec!(300)),
            ],
            vec![
                record(2, -299, "BNBUSDT", dec!(300)),
                record(3, 0, "BTCUSDT", dec!(100)),
            ],
            vec![
                record(2, -10, "BTCUSDT", dec!(100)),
                record(3, 0, "BNBUSDT", dec!(0)),
            ],
        ] {
            assert!(matches!(
                inspect(&history(&invalid), &invalid, &retained),
                Err(CoherentInspectionError::Ledger(
                    LedgerContinuityError::EquityMismatch
                ))
            ));
        }
        let altered = vec![
            record(2, -10, "BTCUSDT", dec!(100)),
            record(3, 0, "BNBUSDT", dec!(301)),
        ];
        assert!(inspect(&selected, &altered, &retained).is_err());
        let mut changed = retained.clone();
        changed.inputs[0].balance = dec!(2);
        changed.valuation = Some(dec!(1442));
        changed.dispatched = dec!(1442);
        assert!(matches!(
            inspect(&selected, &records, &changed),
            Err(CoherentInspectionError::Ledger(
                LedgerContinuityError::EquityMismatch
            ))
        ));
        changed = retained.clone();
        changed.applied_fills = 1;
        assert!(inspect(&selected, &records, &changed).is_err());
        // Even a numerically matching hypothetical sample has no effect
        // on the actual cold replay gate.
        let mut hypothetical = retained.clone();
        hypothetical.inputs = expected;
        hypothetical.valuation = Some(dec!(1740));
        hypothetical.dispatched = dec!(1740);
        assert!(
            inspect(&selected, &records, &hypothetical)
                .unwrap()
                .matches_retained()
        );
        let mut fabricated = capture;
        fabricated.equity_observations = Some(vec![hypothetical]);
        assert_eq!(
            compare_replayed_equity(&fabricated, &instruments, &opening, &allocation, &[]),
            Err(LedgerContinuityError::EquityMismatch)
        );
    }

    #[test]
    fn external_fee_classification_matches_independent_opening_asset_coverage() {
        use crate::OpeningTrackedAssetEvidence;
        use crate::recovery_fee_ownership::compare_external_fee_ownership;
        use apexes_backtest::ledger::PortfolioLedger;
        let (opening, closing, _, _, instruments, fills) = fixture();
        let mut allocation = OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: opening.predecessor.clone(),
            owner_fingerprint: "owner".into(),
            captured_at: opening.wallet.window.finished_at,
            balances: vec![("BTC".into(), dec!(4)), ("USDT".into(), dec!(1000))],
        };
        let capture = |a: &OpeningTrackedAssetEvidence| {
            let mut ledger = PortfolioLedger::new(
                instruments
                    .iter()
                    .map(|i| (i.symbol.clone(), i.clone()))
                    .collect(),
                a.balances.iter().cloned().collect(),
            );
            for fill in &fills {
                ledger.apply_fill(fill).unwrap();
            }
            ledger.inspect_evidence().unwrap()
        };
        let external = capture(&allocation);
        assert_eq!(
            external.balances,
            vec![("BTC".into(), dec!(4.50)), ("USDT".into(), dec!(958))]
        );
        let fees = external.fee_valuation.as_ref().unwrap();
        assert!(fees.decisions.as_ref().unwrap()[2].external_fee);
        assert_eq!(
            fees.accounts[0].external_fees,
            vec![("BNB".into(), dec!(0.01))]
        );
        compare_external_fee_ownership(
            &allocation,
            &opening,
            &closing,
            &external,
            &instruments,
            &fills,
        )
        .unwrap();
        // A syntactically self-consistent alteration still fails independent
        // classification even when the underlying fee quantity is unchanged.
        let mut altered = external.clone();
        let fees = altered.fee_valuation.as_mut().unwrap();
        fees.accounts[0].external_fees.clear();
        fees.decisions.as_mut().unwrap()[2].external_fee = false;
        assert_eq!(
            compare_external_fee_ownership(
                &allocation,
                &opening,
                &closing,
                &altered,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut altered = external.clone();
        altered.fee_valuation.as_mut().unwrap().decisions = None;
        assert_eq!(
            compare_external_fee_ownership(
                &allocation,
                &opening,
                &closing,
                &altered,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut wrong = allocation.clone();
        wrong.owner_fingerprint = "wrong".into();
        assert_eq!(
            compare_external_fee_ownership(
                &wrong,
                &opening,
                &closing,
                &external,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::Identity)
        );
        wrong = allocation.clone();
        wrong.captured_at = at(2);
        assert_eq!(
            compare_external_fee_ownership(
                &wrong,
                &opening,
                &closing,
                &external,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::Interval)
        );
        wrong = allocation.clone();
        wrong.balances[1].1 = dec!(999);
        assert_eq!(
            compare_external_fee_ownership(
                &wrong,
                &opening,
                &closing,
                &external,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::Balance)
        );
        let mut tied = fills.clone();
        tied[2].filled_at = tied[1].filled_at;
        assert_eq!(
            compare_external_fee_ownership(
                &allocation,
                &opening,
                &closing,
                &external,
                &instruments,
                &tied
            ),
            Err(LedgerContinuityError::Execution)
        );
        allocation.balances.insert(0, ("BNB".into(), dec!(1)));
        assert_eq!(
            compare_external_fee_ownership(
                &allocation,
                &opening,
                &closing,
                &external,
                &instruments,
                &fills
            ),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let internal = capture(&allocation);
        assert_eq!(internal.balances[0], ("BNB".into(), dec!(0.99)));
        assert!(
            !internal
                .fee_valuation
                .as_ref()
                .unwrap()
                .decisions
                .as_ref()
                .unwrap()[2]
                .external_fee
        );
        compare_external_fee_ownership(
            &allocation,
            &opening,
            &closing,
            &internal,
            &instruments,
            &fills,
        )
        .unwrap();
    }

    #[test]
    fn third_asset_fee_evidence_requires_exact_causal_complete_rates() {
        use crate::{ThirdAssetFeeEvidence, ThirdAssetFeeRate};
        use apexes_backtest::fee_evidence::{FeeAccountEvidence, FeeValuationEvidence};
        let (opening, _, _, _, instruments, fills) = fixture();
        let boundary = apexes_oms::CoherentCheckpointReceipt {
            version: 1,
            checkpoint: opening.predecessor,
            run_scope: Uuid::new_v4(),
            last_intent: 3,
            fill_sequence: 3,
            terminal_sequence: 3,
            order_count: 3,
            fill_count: 3,
            journal_sha256: "c".repeat(64),
            capture_sha256: Some("d".repeat(64)),
            ems: None,
        };
        let captured = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: Some(FeeValuationEvidence {
                version: 1,
                accounts: vec![FeeAccountEvidence {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    base: "BTC".into(),
                    quote: "USDT".into(),
                    gross_quantity: dec!(0.51),
                    entry: dec!(100),
                    gross_realized: dec!(10),
                    fees: vec![
                        ("BNB".into(), dec!(0.01)),
                        ("BTC".into(), dec!(0.01)),
                        ("USDT".into(), dec!(1)),
                    ],
                    external_fees: vec![],
                    historical_fee: dec!(5),
                    missing_execution_valuations: 0,
                }],
                prices: vec![],
                decisions: None,
            }),
        };
        let evidence = ThirdAssetFeeEvidence {
            version: 1,
            boundary: boundary.clone(),
            owner_fingerprint: "owner".into(),
            rates: vec![ThirdAssetFeeRate {
                fill_id: fills[2].id,
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                asset: "BNB".into(),
                quote: "USDT".into(),
                observed_at: at(3),
                rate: dec!(300),
            }],
        };
        let check = |e: &ThirdAssetFeeEvidence| {
            e.compare(&boundary, "owner", &captured, &instruments, &fills)
        };
        check(&evidence).unwrap();
        let mut changed = evidence.clone();
        changed.rates[0].rate = dec!(301);
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed = evidence.clone();
        changed.rates[0].observed_at = at(5);
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed.rates[0].observed_at = at(-297);
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed = evidence.clone();
        changed.rates[0].quote = "BTC".into();
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed = evidence.clone();
        changed.rates.push(changed.rates[0].clone());
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed = evidence.clone();
        let mut extra = changed.rates[0].clone();
        extra.fill_id = fills[0].id;
        changed.rates.push(extra);
        changed.rates.sort_by_key(|r| r.fill_id.0);
        assert_eq!(check(&changed), Err(LedgerContinuityError::FeeMismatch));
        changed = evidence.clone();
        changed.rates.clear();
        assert_eq!(check(&changed), Err(LedgerContinuityError::Execution));
        changed = evidence.clone();
        changed.boundary.journal_sha256 = "e".repeat(64);
        assert_eq!(check(&changed), Err(LedgerContinuityError::Identity));
        changed = evidence.clone();
        changed.owner_fingerprint = "different".into();
        assert_eq!(check(&changed), Err(LedgerContinuityError::Identity));
        let mut changed_capture = captured.clone();
        changed_capture.fee_valuation.as_mut().unwrap().accounts[0].external_fees =
            vec![("BNB".into(), dec!(0.01))];
        assert_eq!(
            evidence.compare(&boundary, "owner", &changed_capture, &instruments, &fills),
            Err(LedgerContinuityError::FeeMismatch)
        );
    }

    #[test]
    fn exact_fee_decisions_reject_offsetting_rate_errors_and_missing_zero_fill() {
        use crate::{ThirdAssetFeeEvidence, ThirdAssetFeeRate};
        use apexes_backtest::fee_evidence::{
            FeeAccountEvidence, FeeDecisionEvidence, FeeDecisionSource as Source,
            FeeValuationEvidence,
        };
        let (opening, _, _, _, instruments, mut fills) = fixture();
        let mut extra = fills[2].clone();
        extra.id = FillId(Uuid::new_v4());
        extra.filled_at = at(5);
        fills.push(extra);
        let mut zero = fills[0].clone();
        zero.id = FillId(Uuid::new_v4());
        zero.filled_at = at(6);
        zero.fee = Decimal::ZERO;
        zero.fee_currency = None;
        fills.push(zero);
        let boundary = apexes_oms::CoherentCheckpointReceipt {
            version: 1,
            checkpoint: opening.predecessor,
            run_scope: Uuid::new_v4(),
            last_intent: 5,
            fill_sequence: 5,
            terminal_sequence: 5,
            order_count: 5,
            fill_count: 5,
            journal_sha256: "c".repeat(64),
            capture_sha256: Some("d".repeat(64)),
            ems: None,
        };
        let row = |f: &Fill, source: Source, value: Decimal| FeeDecisionEvidence {
            fill_id: f.id,
            venue: f.venue,
            symbol: f.symbol.clone(),
            asset: f.fee_currency.clone().unwrap_or("USDT".into()),
            filled_at: f.filled_at,
            price: f.price,
            fee: f.fee,
            external_fee: false,
            value: Some(value),
            source,
        };
        let decisions = vec![
            row(&fills[0], Source::Base, dec!(1)),
            row(&fills[1], Source::Quote, dec!(1)),
            row(
                &fills[2],
                Source::Observed {
                    observed_at: at(3),
                    rate: dec!(300),
                },
                dec!(3),
            ),
            row(
                &fills[3],
                Source::Observed {
                    observed_at: at(4),
                    rate: dec!(400),
                },
                dec!(4),
            ),
            row(&fills[4], Source::Zero, Decimal::ZERO),
        ];
        let mut rates = vec![
            ThirdAssetFeeRate {
                fill_id: fills[2].id,
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                asset: "BNB".into(),
                quote: "USDT".into(),
                observed_at: at(3),
                rate: dec!(300),
            },
            ThirdAssetFeeRate {
                fill_id: fills[3].id,
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                asset: "BNB".into(),
                quote: "USDT".into(),
                observed_at: at(4),
                rate: dec!(400),
            },
        ];
        rates.sort_by_key(|r| r.fill_id.0);
        let evidence = ThirdAssetFeeEvidence {
            version: 1,
            boundary: boundary.clone(),
            owner_fingerprint: "owner".into(),
            rates,
        };
        let captured = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: Some(FeeValuationEvidence {
                version: 1,
                accounts: vec![FeeAccountEvidence {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    base: "BTC".into(),
                    quote: "USDT".into(),
                    gross_quantity: dec!(1.52),
                    entry: dec!(100),
                    gross_realized: dec!(10),
                    fees: vec![
                        ("BNB".into(), dec!(0.02)),
                        ("BTC".into(), dec!(0.01)),
                        ("USDT".into(), dec!(1)),
                    ],
                    external_fees: vec![],
                    historical_fee: dec!(9),
                    missing_execution_valuations: 0,
                }],
                prices: vec![],
                decisions: Some(decisions),
            }),
        };
        let check = |c: &apexes_backtest::ledger_evidence::LedgerEvidence| {
            evidence.compare_decisions(&boundary, "owner", c, &instruments, &fills)
        };
        check(&captured).unwrap();
        let mut altered = captured.clone();
        let rows = altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap();
        rows[2].source = Source::Observed {
            observed_at: at(3),
            rate: dec!(400),
        };
        rows[2].value = Some(dec!(4));
        rows[3].source = Source::Observed {
            observed_at: at(4),
            rate: dec!(300),
        };
        rows[3].value = Some(dec!(3));
        evidence
            .compare(&boundary, "owner", &altered, &instruments, &fills)
            .unwrap();
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = captured.clone();
        altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()[2]
            .source = Source::Observed {
            observed_at: at(2),
            rate: dec!(300),
        };
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = captured.clone();
        altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()[2]
            .source = Source::Provided;
        assert_eq!(
            check(&altered),
            Err(LedgerContinuityError::CapturedLedgerMismatch)
        );
        let mut altered = captured.clone();
        altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()[2]
            .source = Source::ProvidedWithEvidence {
            source_id: "caller-supplied".into(),
            evidence_sha256: "a".repeat(64),
            observed_at: at(3),
            rate: dec!(300),
        };
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = captured.clone();
        altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()[4]
            .fill_id = FillId(Uuid::new_v4());
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = captured.clone();
        altered
            .fee_valuation
            .as_mut()
            .unwrap()
            .decisions
            .as_mut()
            .unwrap()
            .pop();
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
        let mut altered = captured.clone();
        altered.fee_valuation.as_mut().unwrap().decisions = None;
        assert_eq!(check(&altered), Err(LedgerContinuityError::FeeMismatch));
    }

    #[test]
    fn direct_fee_evidence_checks_exact_amounts_and_subtotal() {
        use crate::recovery_fee::compare_direct_fees;
        use apexes_backtest::fee_evidence::{FeeAccountEvidence, FeeValuationEvidence};
        let (_, _, _, _, instruments, fills) = fixture();
        let mut captured = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: Some(FeeValuationEvidence {
                version: 1,
                accounts: vec![FeeAccountEvidence {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    base: "BTC".into(),
                    quote: "USDT".into(),
                    gross_quantity: dec!(0.5),
                    entry: dec!(100),
                    gross_realized: dec!(10),
                    fees: vec![("BTC".into(), dec!(0.01)), ("USDT".into(), dec!(1))],
                    external_fees: vec![],
                    historical_fee: dec!(2),
                    missing_execution_valuations: 0,
                }],
                prices: vec![],
                decisions: None,
            }),
        };
        compare_direct_fees(&captured, &instruments, &fills[..2]).unwrap();
        assert_eq!(
            compare_direct_fees(&captured, &instruments, &fills),
            Err(LedgerContinuityError::Execution)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].historical_fee = dec!(3);
        assert_eq!(
            compare_direct_fees(&changed, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].fees[0].1 = dec!(0.02);
        assert_eq!(
            compare_direct_fees(&changed, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].missing_execution_valuations = 1;
        assert_eq!(
            compare_direct_fees(&changed, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].external_fees =
            vec![("BTC".into(), dec!(0.01))];
        assert_eq!(
            compare_direct_fees(&changed, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut changed = captured.clone();
        changed.fee_valuation.as_mut().unwrap().accounts[0].quote = "USD".into();
        assert_eq!(
            compare_direct_fees(&changed, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
        let mut changed_fills = fills[..2].to_vec();
        changed_fills[0].fee_currency = None;
        assert_eq!(
            compare_direct_fees(&captured, &instruments, &changed_fills),
            Err(LedgerContinuityError::Execution)
        );
        captured.fee_valuation = None;
        assert_eq!(
            compare_direct_fees(&captured, &instruments, &fills[..2]),
            Err(LedgerContinuityError::FeeMismatch)
        );
    }

    #[test]
    fn realized_pnl_reconciles_weighted_cost_and_multiple_closes() {
        let (_, _, _, _, instruments, mut fills) = fixture();
        for fill in &mut fills {
            fill.fee = Decimal::ZERO;
            fill.fee_currency = None;
        }
        fills[0].quantity = dec!(1);
        fills[0].price = dec!(100);
        fills[1].side = Side::Buy;
        fills[1].quantity = dec!(1);
        fills[1].price = dec!(120);
        fills[2].side = Side::Sell;
        fills[2].quantity = dec!(1);
        fills[2].price = dec!(130);
        let mut close = fills[2].clone();
        close.id = FillId(Uuid::new_v4());
        close.filled_at = at(5);
        close.price = dec!(100);
        fills.push(close);
        let mut captured = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![],
            realized_pnl: vec![("BTCUSDT".into(), dec!(10))],
            fee_valuation: None,
        };
        compare_realized_pnl(&captured, &instruments, &fills).unwrap();
        captured.realized_pnl[0].1 = dec!(11);
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &fills),
            Err(LedgerContinuityError::RealizedPnlMismatch)
        );
        captured.realized_pnl.clear();
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &fills),
            Err(LedgerContinuityError::RealizedPnlMismatch)
        );
        compare_realized_pnl(&captured, &instruments, &fills[..2]).unwrap();
    }

    #[test]
    fn realized_pnl_refuses_fee_ambiguous_time_and_inexact_average() {
        let (_, _, _, _, instruments, mut fills) = fixture();
        let captured = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: vec![],
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: None,
        };
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &fills),
            Err(LedgerContinuityError::Execution)
        );
        for f in &mut fills {
            f.fee = Decimal::ZERO;
        }
        let mut pair = fills[..2].to_vec();
        pair[1].filled_at = pair[0].filled_at;
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &pair),
            Err(LedgerContinuityError::Execution)
        );
        pair[1].filled_at = at(3);
        pair[1].side = Side::Buy;
        pair[0].quantity = dec!(2);
        pair[0].price = dec!(1);
        pair[1].quantity = dec!(1);
        pair[1].price = dec!(2);
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &pair),
            Err(LedgerContinuityError::Arithmetic)
        );
        pair[1].side = Side::Sell;
        pair[1].quantity = dec!(3);
        assert_eq!(
            compare_realized_pnl(&captured, &instruments, &pair),
            Err(LedgerContinuityError::Execution)
        );
    }

    #[test]
    fn all_three_fee_assets_and_both_trade_sides_reconcile() {
        let (o, c, e, s, i, f) = fixture();
        validate_ledger_continuity(&o, &c, (&o.predecessor, "owner"), &e, &s, &i, &f).unwrap();
    }

    #[test]
    fn unexplained_balance_change_and_missing_asset_refused() {
        let (o, mut c, e, s, i, f) = fixture();
        c.balances.get_mut("USDT").unwrap().free += dec!(1);
        assert_eq!(
            validate_ledger_continuity(&o, &c, (&o.predecessor, "owner"), &e, &s, &i, &f),
            Err(LedgerContinuityError::Mismatch)
        );
        c.balances.remove("BNB");
        assert_eq!(
            validate_ledger_continuity(&o, &c, (&o.predecessor, "owner"), &e, &s, &i, &f),
            Err(LedgerContinuityError::Balance)
        );
    }

    #[test]
    fn opening_must_bind_to_original_receipt_and_precede_executions() {
        let (mut o, c, e, s, i, f) = fixture();
        let p = o.predecessor.clone();
        o.predecessor.envelope_sha256 = "c".repeat(64);
        assert_eq!(
            validate_ledger_continuity(&o, &c, (&p, "owner"), &e, &s, &i, &f),
            Err(LedgerContinuityError::Identity)
        );
        o.predecessor = p.clone();
        o.wallet.window.finished_at = at(3);
        assert_eq!(
            validate_ledger_continuity(&o, &c, (&p, "owner"), &e, &s, &i, &f),
            Err(LedgerContinuityError::Interval)
        );
    }

    #[test]
    fn negative_intermediate_account_holdings_refused() {
        let (mut o, c, e, s, i, f) = fixture();
        o.wallet.balances.get_mut("USDT").unwrap().free = dec!(50);
        assert_eq!(
            validate_ledger_continuity(&o, &c, (&o.predecessor, "owner"), &e, &s, &i, &f),
            Err(LedgerContinuityError::Negative)
        );
    }

    #[test]
    fn exact_arithmetic_refuses_unrepresentable_precision_and_overflow() {
        assert_eq!(
            exact_mul(dec!(0.000000000000001), dec!(0.000000000000001)),
            Err(LedgerContinuityError::Arithmetic)
        );
        assert_eq!(
            exact_add(Decimal::MAX, Decimal::ONE),
            Err(LedgerContinuityError::Arithmetic)
        );
        assert_eq!(exact_mul(dec!(1.20), dec!(0.25)).unwrap(), dec!(0.30));
        assert_eq!(exact_add(dec!(1.01), dec!(-0.001)).unwrap(), dec!(1.009));
    }
}
