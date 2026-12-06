//! F04.05 — reconstruct an isolated cold-start Spot ledger from exact,
//! independently qualified opening allocation and retained application order.
//! Return only isolated candidates; live claims are handled by startup orchestration.
use crate::{LedgerContinuityError as E, OpeningTrackedAssetEvidence, OpeningWalletEvidence};
use apexes_backtest::{
    ledger::PortfolioLedger,
    observation_receipt::{
        CapturedObservations, CompletedObservation, EquityBalanceInput, EquityObservation,
    },
};
use apexes_core::{AssetClass, Fill, Instrument, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

fn balances_match(actual: &HashMap<String, Decimal>, expected: &BTreeMap<String, Decimal>) -> bool {
    actual
        .iter()
        .all(|(asset, amount)| expected.get(asset).copied().unwrap_or(Decimal::ZERO) == *amount)
        && expected
            .iter()
            .all(|(asset, amount)| actual.get(asset).copied().unwrap_or(Decimal::ZERO) == *amount)
}

fn observe(
    ledger: &mut PortfolioLedger,
    records: &[CompletedObservation],
    instruments: &HashMap<String, Instrument>,
    marks: &mut HashMap<String, Decimal>,
    mut equity_sources: Option<&mut HashMap<String, DateTime<Utc>>>,
) -> Result<(), E> {
    for record in records {
        match &record.event {
            MarketEvent::Trade(trade) => {
                ledger.observe_spot_price(&trade.symbol, trade.timestamp, trade.price);
            }
            MarketEvent::MarkPrice(update) => {
                let instrument = instruments.get(&update.symbol);
                let base = instrument.and_then(|i| i.base_currency.as_ref());
                if let Some(sources) = equity_sources.as_deref_mut() {
                    let base = base.ok_or(E::EquityMismatch)?;
                    if instrument.is_none_or(|i| i.venue != update.venue)
                        || update.mark_price <= Decimal::ZERO
                        || !bounded(update.mark_price)
                        || update.timestamp > record.cursor.observed_at
                        || sources.get(base).is_some_and(|previous| {
                            update.timestamp < *previous
                                || (update.timestamp == *previous
                                    && marks.get(base) != Some(&update.mark_price))
                        })
                    {
                        return Err(E::EquityMismatch);
                    }
                    // An identical duplicate does not renew source freshness.
                    sources.insert(base.clone(), update.timestamp);
                }
                if let Some(base) = base {
                    marks.insert(base.clone(), update.mark_price);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// This deliberately conservative numeric envelope bounds the unchecked
/// Decimal intermediates in the ordinary ledger implementation. The
/// independent cash flow and P&L checks must also have succeeded first.
/// Reject rather than approximate or panic for unqualified magnitudes.
fn bounded(value: Decimal) -> bool {
    value.abs() <= Decimal::from(1_000_000_000_u64) && value.normalize().scale() <= 12
}

/// A nonzero opening nonquote balance needs a fresh mark in the
/// independently selected first completed observation. Reporting prices
/// and trade prints cannot stand in for the risk mark map. The same
/// five-minute bound as closing fee marks applies to source age.
fn qualify_opening_marks(
    first: &CompletedObservation,
    ledger: &PortfolioLedger,
    instruments: &HashMap<String, Instrument>,
    quote: &str,
) -> Result<(), E> {
    for (asset, balance) in ledger.balances() {
        if asset == quote || balance.is_zero() {
            continue;
        }
        let MarketEvent::MarkPrice(mark) = &first.event else {
            return Err(E::EquityMismatch);
        };
        if !instruments.get(&mark.symbol).is_some_and(|i| {
            i.venue == mark.venue && i.base_currency.as_deref() == Some(asset.as_str())
        }) || mark.mark_price <= Decimal::ZERO
            || !bounded(mark.mark_price)
            || mark.timestamp > first.cursor.observed_at
            || first.cursor.observed_at - mark.timestamp > TimeDelta::minutes(5)
        {
            return Err(E::EquityMismatch);
        }
    }
    Ok(())
}

/// Restore the successor's retained opening ledger into an isolated Spot
/// projection, replay its exact observation/fill order, and compare the full
/// closing state. The candidate is returned only after exact equality; it does
/// not grant startup authority or install state into a live runtime.
pub(crate) fn restore_handoff(
    predecessor: &CapturedObservations,
    successor: &CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<PortfolioLedger, E> {
    predecessor
        .qualify_ledger_handoff(successor)
        .map_err(|_| E::CapturedLedgerMismatch)?;
    restore_capture(successor, instruments, fills)
}

pub(crate) fn restore_capture(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<PortfolioLedger, E> {
    capture
        .validate_for_recovery()
        .map_err(|_| E::CapturedLedgerMismatch)?;
    let opening = capture
        .opening_ledger
        .as_ref()
        .ok_or(E::CapturedLedgerMismatch)?;
    let prefixes = capture
        .fill_observation_prefixes
        .as_deref()
        .unwrap_or_default();
    if instruments.is_empty()
        || instruments.len() > 128
        || instruments.iter().any(|instrument| {
            instrument.venue != Venue::Binance || instrument.asset_class != AssetClass::Spot
        })
        || capture.records.len() > 8192
        || fills.len() > 8192
    {
        return Err(E::Execution);
    }
    if prefixes.len() != fills.len() {
        return Err(E::FeeMismatch);
    }
    let by_symbol: HashMap<_, _> = instruments
        .iter()
        .map(|instrument| (instrument.symbol.clone(), instrument.clone()))
        .collect();
    let mut selected_scope = instruments
        .iter()
        .map(|instrument| (instrument.venue, instrument.symbol.clone()))
        .collect::<Vec<_>>();
    selected_scope.sort_by(|a, b| a.1.cmp(&b.1));
    if by_symbol.len() != instruments.len() || capture.scope != selected_scope {
        return Err(E::Execution);
    }
    let snapshot =
        apexes_backtest::ledger_restore::LedgerRestoreSnapshot::from_evidence(&opening.ledger)
            .map_err(|_| E::RestoreMismatch)?;
    let mut ledger = PortfolioLedger::restore_from_snapshot(by_symbol.clone(), &snapshot)
        .map_err(|_| E::RestoreMismatch)?;
    let mut journal: HashMap<_, _> = fills.iter().map(|fill| (fill.id, fill)).collect();
    if journal.len() != fills.len()
        || fills.iter().any(|fill| {
            !bounded(fill.price)
                || !bounded(fill.quantity)
                || !bounded(fill.fee)
                || fill.price <= Decimal::ZERO
                || fill.quantity <= Decimal::ZERO
                || fill.fee < Decimal::ZERO
                || fill.venue != Venue::Binance
                || fill.leverage.is_some()
                || fill.margin_mode.is_some()
                || !by_symbol.get(&fill.symbol).is_some_and(|instrument| {
                    instrument.venue == fill.venue && instrument.asset_class == AssetClass::Spot
                })
        })
    {
        return Err(E::Execution);
    }
    let mut marks = HashMap::new();
    let mut consumed = 0usize;
    for prefix in prefixes {
        if prefix.observations < consumed || prefix.observations > capture.records.len() {
            return Err(E::FeeMismatch);
        }
        observe(
            &mut ledger,
            &capture.records[consumed..prefix.observations],
            &by_symbol,
            &mut marks,
            None,
        )?;
        consumed = prefix.observations;
        let fill = journal.remove(&prefix.fill_id).ok_or(E::FeeMismatch)?;
        ledger
            .apply_fill(fill)
            .map_err(|_| E::ApplicationMismatch)?;
    }
    observe(
        &mut ledger,
        &capture.records[consumed..],
        &by_symbol,
        &mut marks,
        None,
    )?;
    if !journal.is_empty()
        || ledger
            .inspect_evidence()
            .map_err(|_| E::ApplicationMismatch)?
            != *capture.ledger.as_ref().ok_or(E::CapturedLedgerMismatch)?
    {
        return Err(E::ApplicationMismatch);
    }
    Ok(ledger)
}

pub(crate) fn compare_restored_handoff(
    predecessor: &CapturedObservations,
    successor: &CapturedObservations,
    instruments: &[Instrument],
    fills: &[Fill],
) -> Result<(), E> {
    restore_handoff(predecessor, successor, instruments, fills).map(drop)
}

pub(crate) fn compare_applied_ledger(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
) -> Result<(), E> {
    compare(
        capture,
        instruments,
        opening,
        allocation,
        fills,
        ReplayMode::Ledger,
    )
}

/// Require actual equity observations and reconstruct their inputs from
/// independent allocation, exact applied fills and causal retained marks.
pub(crate) fn compare_replayed_equity(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
) -> Result<(), E> {
    compare(
        capture,
        instruments,
        opening,
        allocation,
        fills,
        ReplayMode::Equity,
    )
}

/// Reconstruct each actual registered fill callback projection at its
/// applied-fill prefix (a batch may expose its final ledger to every callback).
pub(crate) fn compare_replayed_risk_fills(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
) -> Result<(), E> {
    compare(
        capture,
        instruments,
        opening,
        allocation,
        fills,
        ReplayMode::RiskFills,
    )
}

/// Recompute the actual tick projection at each retained prefix using
/// the independently selected tier configuration. Coherent Spot only.
pub(crate) fn compare_replayed_margin_ticks(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
) -> Result<(), E> {
    compare(
        capture,
        instruments,
        opening,
        allocation,
        fills,
        ReplayMode::Margin,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayMode {
    Ledger,
    Equity,
    RiskFills,
    Margin,
}

fn compare(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
    mode: ReplayMode,
) -> Result<(), E> {
    let qualify_equity = mode == ReplayMode::Equity;
    let qualify_risk_fills = mode == ReplayMode::RiskFills;
    let retained = capture.ledger.as_ref().ok_or(E::CapturedLedgerMismatch)?;
    let prefixes = capture
        .fill_observation_prefixes
        .as_ref()
        .ok_or(E::FeeMismatch)?;
    let initial = allocation.opening_map(opening)?;
    if instruments.is_empty()
        || instruments.len() > 128
        || fills.len() > 8192
        || capture.records.len() > 8192
        || prefixes.len() != fills.len()
        || initial.values().any(|v| !bounded(*v))
        || fills.iter().any(|f| {
            !bounded(f.price)
                || !bounded(f.quantity)
                || !bounded(f.fee)
                || f.price <= Decimal::ZERO
                || f.quantity <= Decimal::ZERO
                || f.fee < Decimal::ZERO
                || f.leverage.is_some()
                || f.margin_mode.is_some()
                || f.venue != Venue::Binance
        })
        || capture
            .records
            .iter()
            .any(|r| matches!(&r.event, MarketEvent::Trade(t) if !bounded(t.price)))
        || instruments
            .iter()
            .any(|i| i.venue != Venue::Binance || i.asset_class != AssetClass::Spot)
    {
        return Err(E::Execution);
    }
    let by_symbol: HashMap<_, _> = instruments
        .iter()
        .map(|i| (i.symbol.clone(), i.clone()))
        .collect();
    if by_symbol.len() != instruments.len() {
        return Err(E::Execution);
    }
    let mut journal: HashMap<_, _> = fills.iter().map(|f| (f.id, f)).collect();
    if journal.len() != fills.len() {
        return Err(E::FeeMismatch);
    }
    let samples = if qualify_equity {
        let samples = capture
            .equity_observations
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or(E::EquityMismatch)?;
        capture
            .qualify_equity_observations(samples)
            .map_err(|_| E::EquityMismatch)?;
        samples
    } else {
        &[]
    };
    // The quote of record must be unambiguous. Unit pricing is allowed
    // only for that quote; a nonzero nonquote balance needs a causal mark.
    let quote = instruments
        .first()
        .and_then(|i| i.quote_currency.as_deref());
    if qualify_equity
        && (quote.is_none()
            || instruments.iter().any(|i| {
                i.quote_currency.as_deref() != quote
                    || i.base_currency.is_none()
                    || i.base_currency.as_deref() == quote
            }))
    {
        return Err(E::EquityMismatch);
    }
    let callbacks = if qualify_risk_fills {
        let callbacks = capture
            .risk_fill_observations
            .as_deref()
            .ok_or(E::RiskFillMismatch)?;
        capture
            .qualify_risk_fills(callbacks)
            .map_err(|_| E::RiskFillMismatch)?;
        // Narrow complete coverage: every applied fill must have exactly
        // one registered callback, in application order.
        if callbacks.len() != prefixes.len()
            || callbacks
                .iter()
                .zip(prefixes)
                .any(|(c, p)| c.fill_id != p.fill_id)
        {
            return Err(E::RiskFillMismatch);
        }
        callbacks
    } else {
        &[]
    };
    let ticks = if mode == ReplayMode::Margin {
        let ticks = capture
            .margin_ticks
            .as_deref()
            .ok_or(E::MarginTickMismatch)?;
        capture
            .qualify_margin_ticks(ticks)
            .map_err(|_| E::MarginTickMismatch)?;
        if capture.registered_risk.is_none() || ticks.len() != capture.records.len() {
            return Err(E::MarginTickMismatch);
        }
        ticks
    } else {
        &[]
    };
    let tiers = capture
        .margin_tiers
        .as_deref()
        .unwrap_or_default()
        .iter()
        .cloned()
        .collect();
    let mut callback_index = 0;
    let mut ledger = if let Some(opening) = &capture.opening_ledger {
        let snapshot =
            apexes_backtest::ledger_restore::LedgerRestoreSnapshot::from_evidence(&opening.ledger)
                .map_err(|_| E::RestoreMismatch)?;
        let restored = PortfolioLedger::restore_from_snapshot(by_symbol.clone(), &snapshot)
            .map_err(|_| E::RestoreMismatch)?;
        if !balances_match(restored.balances(), &initial) {
            return Err(E::Balance);
        }
        restored
    } else {
        PortfolioLedger::new(by_symbol.clone(), initial.clone().into_iter().collect())
    };
    if qualify_equity {
        qualify_opening_marks(
            capture.records.first().ok_or(E::EquityMismatch)?,
            &ledger,
            &by_symbol,
            quote.ok_or(E::EquityMismatch)?,
        )?;
    }
    let mut marks = HashMap::new();
    let mut equity_sources = qualify_equity.then(HashMap::new);
    let mut consumed = 0;
    let mut applied = 0;
    // One selected projection kind per isolated replay.
    let sample_count = samples.len().max(ticks.len());
    for index in 0..=sample_count {
        let sample = samples.get(index);
        let tick = ticks.get(index);
        let target = sample
            .map(|s| s.applied_fills)
            .or_else(|| tick.map(|t| t.applied_fills))
            .unwrap_or(prefixes.len());
        while applied < target {
            let prefix = prefixes.get(applied).ok_or(E::EquityMismatch)?;
            if prefix.observations < consumed || prefix.observations > capture.records.len() {
                return Err(E::FeeMismatch);
            }
            observe(
                &mut ledger,
                &capture.records[consumed..prefix.observations],
                &by_symbol,
                &mut marks,
                equity_sources.as_mut(),
            )?;
            consumed = prefix.observations;
            let fill = journal.remove(&prefix.fill_id).ok_or(E::FeeMismatch)?;
            ledger
                .apply_fill(fill)
                .map_err(|_| E::ApplicationMismatch)?;
            applied += 1;
            while let Some(callback) = callbacks.get(callback_index)
                && callback.applied_fills == applied
            {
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
                if callback.observations != consumed
                    || callback.positions != positions
                    || callback.balances != balances
                    || positions.iter().chain(&balances).any(|(_, v)| !bounded(*v))
                {
                    return Err(E::RiskFillMismatch);
                }
                callback_index += 1;
            }
        }
        let through = sample
            .map(|s| s.observation)
            .or_else(|| tick.map(|t| t.observation))
            .unwrap_or(capture.records.len());
        if through < consumed || through > capture.records.len() {
            return Err(E::EquityMismatch);
        }
        observe(
            &mut ledger,
            &capture.records[consumed..through],
            &by_symbol,
            &mut marks,
            equity_sources.as_mut(),
        )?;
        consumed = through;
        if let Some(sample) = sample {
            compare_sample(
                sample,
                &ledger,
                &marks,
                equity_sources.as_ref().ok_or(E::EquityMismatch)?,
                capture.records[through - 1].cursor.observed_at,
                quote.ok_or(E::EquityMismatch)?,
            )?;
        }
        if let Some(tick) = tick {
            // The enclosing replay refuses leveraged fills/instruments.
            // Thus no leveraged status is qualified by this API.
            if ledger.positions().values().any(|p| p.leverage.is_some()) {
                return Err(E::MarginTickMismatch);
            }
            let mut actual = ledger
                .margin_status(&marks, &tiers)
                .into_iter()
                .collect::<Vec<_>>();
            actual.sort_by(|a, b| a.0.cmp(&b.0));
            if actual != tick.statuses {
                return Err(E::MarginTickMismatch);
            }
        }
    }
    if callback_index != callbacks.len() {
        return Err(E::RiskFillMismatch);
    }
    if !journal.is_empty()
        || ledger
            .inspect_evidence()
            .map_err(|_| E::ApplicationMismatch)?
            != *retained
    {
        return Err(E::ApplicationMismatch);
    }
    Ok(())
}

fn equity_inputs(
    ledger: &PortfolioLedger,
    marks: &HashMap<String, Decimal>,
    sources: &HashMap<String, DateTime<Utc>>,
    observed_at: DateTime<Utc>,
    quote: &str,
) -> Result<(Vec<EquityBalanceInput>, Decimal), E> {
    let mut inputs = Vec::new();
    for (asset, balance) in ledger.balances() {
        if balance.is_zero() {
            continue;
        }
        let mark = marks.get(asset).copied();
        if !bounded(*balance)
            || (asset == quote && mark.is_some())
            || (asset != quote
                && (!mark.is_some_and(|v| v > Decimal::ZERO && bounded(v))
                    || !sources.get(asset).is_some_and(|source| {
                        *source <= observed_at && observed_at - *source <= TimeDelta::minutes(5)
                    })))
        {
            return Err(E::EquityMismatch);
        }
        inputs.push(EquityBalanceInput {
            asset: asset.clone(),
            balance: *balance,
            mark,
        });
    }
    inputs.sort_by(|a, b| a.asset.cmp(&b.asset));
    let total = inputs.iter().try_fold(Decimal::ZERO, |total, row| {
        crate::recovery_ledger::exact_add(
            total,
            crate::recovery_ledger::exact_mul(row.balance, row.mark.unwrap_or(Decimal::ONE))?,
        )
    })?;
    Ok((inputs, total))
}

fn compare_sample(
    sample: &EquityObservation,
    ledger: &PortfolioLedger,
    marks: &HashMap<String, Decimal>,
    sources: &HashMap<String, DateTime<Utc>>,
    observed_at: DateTime<Utc>,
    quote: &str,
) -> Result<(), E> {
    let (inputs, total) = equity_inputs(ledger, marks, sources, observed_at, quote)?;
    if inputs != sample.inputs || sample.valuation != Some(total) || sample.dispatched != total {
        return Err(E::EquityMismatch);
    }
    Ok(())
}

/// Counterfactual valuation of the independently selected opening
/// allocation at the actual first sample. Never proof of mark consumption
/// or permission to restore risk state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpeningEquityPreview {
    pub first_observed_at: DateTime<Utc>,
    pub first_inputs: Vec<EquityBalanceInput>,
    pub first_mark_sources: Vec<(String, DateTime<Utc>)>,
    pub first_equity: Decimal,
    pub retained_first: EquityObservation,
}

impl OpeningEquityPreview {
    /// Numeric equality alone cannot establish actual warm-up provenance.
    pub fn matches_retained(&self) -> bool {
        self.first_inputs == self.retained_first.inputs
            && self.retained_first.valuation == Some(self.first_equity)
            && self.retained_first.dispatched == self.first_equity
    }
}

/// Private isolated mark projection; never exposed to a runtime initializer.
pub(crate) struct OpeningMarkProjection {
    ledger: PortfolioLedger,
    instruments: HashMap<String, Instrument>,
    marks: HashMap<String, Decimal>,
    sources: HashMap<String, DateTime<Utc>>,
    quote: String,
}

impl OpeningMarkProjection {
    pub(crate) fn inputs_at(
        &self,
        at: DateTime<Utc>,
    ) -> Result<(Vec<EquityBalanceInput>, Decimal), E> {
        equity_inputs(&self.ledger, &self.marks, &self.sources, at, &self.quote)
    }

    pub(crate) fn mark_sources(
        &self,
        inputs: &[EquityBalanceInput],
    ) -> Vec<(String, DateTime<Utc>)> {
        inputs
            .iter()
            .filter_map(|r| self.sources.get(&r.asset).map(|t| (r.asset.clone(), *t)))
            .collect()
    }
}

pub(crate) fn reconstruct_opening_marks(
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    history: (&crate::OpeningObservationEvidence, &[CompletedObservation]),
) -> Result<OpeningMarkProjection, crate::CoherentInspectionError> {
    let initial = allocation.opening_map(opening)?;
    let quote = instruments
        .first()
        .and_then(|i| i.quote_currency.as_deref())
        .ok_or(E::EquityMismatch)?;
    let mut bases = std::collections::HashSet::new();
    let mut by_symbol = HashMap::new();
    if instruments.len() > 128
        || initial.len() > 128
        || initial.values().any(|b| !bounded(*b))
        || history.1.len() > 8192
        || history.1.iter().any(|r| {
            matches!(&r.event, MarketEvent::Trade(t) if !bounded(t.price) || t.price <= Decimal::ZERO)
        })
        || instruments.iter().any(|i| {
            i.venue != Venue::Binance
                || i.asset_class != AssetClass::Spot
                || i.quote_currency.as_deref() != Some(quote)
                || i.base_currency
                    .as_deref()
                    .is_none_or(|b| b == quote || !bases.insert(b))
                || by_symbol.insert(i.symbol.clone(), i.clone()).is_some()
        })
    {
        return Err(E::EquityMismatch.into());
    }
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    history.0.compare(
        &opening.wallet.owner_fingerprint,
        &opening.predecessor,
        &scope,
        history.1,
        None,
    )?;
    let mut ledger = PortfolioLedger::new(by_symbol.clone(), initial.into_iter().collect());
    let mut marks = HashMap::new();
    let mut sources = HashMap::new();
    observe(
        &mut ledger,
        history.1,
        &by_symbol,
        &mut marks,
        Some(&mut sources),
    )?;
    // The pre-start window itself must cover every nonzero opening
    // nonquote asset. A later first observation cannot fill a missing row.
    equity_inputs(
        &ledger,
        &marks,
        &sources,
        opening.predecessor.cursor.observed_at,
        quote,
    )?;
    Ok(OpeningMarkProjection {
        ledger,
        instruments: by_symbol,
        marks,
        sources,
        quote: quote.into(),
    })
}

/// Verify the selected opening history separately from the actual cold
/// capture; only then reconstruct a counterfactual first equity sample.
pub(crate) fn preview_opening_equity(
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    history: (&crate::OpeningObservationEvidence, &[CompletedObservation]),
    first: &CompletedObservation,
    retained_first: &EquityObservation,
) -> Result<OpeningEquityPreview, crate::CoherentInspectionError> {
    let projection = reconstruct_opening_marks(instruments, opening, allocation, history)?;
    project_first_equity(projection, opening, first, retained_first)
}

/// Consume only the actual first observation in an isolated projection.
pub(crate) fn project_first_equity(
    mut projection: OpeningMarkProjection,
    opening: &OpeningWalletEvidence,
    first: &CompletedObservation,
    retained_first: &EquityObservation,
) -> Result<OpeningEquityPreview, crate::CoherentInspectionError> {
    project_equity_sample(
        &mut projection,
        opening.predecessor.cursor,
        opening.wallet.window.finished_at,
        1,
        first,
        retained_first,
    )
}

/// Advance only the isolated mark projection, with exact sample coverage.
fn project_equity_sample(
    projection: &mut OpeningMarkProjection,
    previous: apexes_strategy::checkpoint::StateCursor,
    earliest: DateTime<Utc>,
    index: usize,
    first: &CompletedObservation,
    retained_first: &EquityObservation,
) -> Result<OpeningEquityPreview, crate::CoherentInspectionError> {
    if first.cursor.ordinal != previous.ordinal.checked_add(1).ok_or(E::EquityMismatch)?
        || first.cursor.observed_at < previous.observed_at
        || first.cursor.observed_at <= earliest
        || retained_first.observation != index
        || retained_first.applied_fills != 0
        || matches!(&first.event, MarketEvent::Trade(t) if !bounded(t.price) || t.price <= Decimal::ZERO)
    {
        return Err(E::EquityMismatch.into());
    }
    observe(
        &mut projection.ledger,
        std::slice::from_ref(first),
        &projection.instruments,
        &mut projection.marks,
        Some(&mut projection.sources),
    )?;
    project_retained_sample(projection, first, retained_first)
}

fn project_retained_sample(
    projection: &OpeningMarkProjection,
    first: &CompletedObservation,
    retained_first: &EquityObservation,
) -> Result<OpeningEquityPreview, crate::CoherentInspectionError> {
    let (first_inputs, first_equity) = projection.inputs_at(first.cursor.observed_at)?;
    // The actual first sample must at least use the same allocation;
    // mark/value differences are reported rather than declared qualified.
    if !retained_first
        .inputs
        .iter()
        .map(|r| (&r.asset, r.balance))
        .eq(first_inputs.iter().map(|r| (&r.asset, r.balance)))
    {
        return Err(E::EquityMismatch.into());
    }
    let first_mark_sources = projection.mark_sources(&first_inputs);
    Ok(OpeningEquityPreview {
        first_observed_at: first.cursor.observed_at,
        first_inputs,
        first_mark_sources,
        first_equity,
        retained_first: retained_first.clone(),
    })
}

/// Require complete no-order/no-fill capture coverage. The caller has
/// independently verified the actual transition and durable receipt.
pub(crate) fn project_no_order_equity(
    mut projection: OpeningMarkProjection,
    predecessor: apexes_strategy::checkpoint::StateCursor,
    collected_at: DateTime<Utc>,
    capture: &CapturedObservations,
    counts: (i64, i64),
) -> Result<Vec<OpeningEquityPreview>, crate::CoherentInspectionError> {
    let samples = capture
        .equity_observations
        .as_deref()
        .ok_or(E::EquityMismatch)?;
    if counts != (0, 0)
        || capture.fill_observation_prefixes.as_deref() != Some(&[])
        || capture.records.is_empty()
        || capture.records.len() > 8192
        || samples.len() != capture.records.len()
        || capture.receipt.predecessor != predecessor
        || samples.iter().any(|s| s.applied_fills != 0)
    {
        return Err(E::EquityMismatch.into());
    }
    let mut previous = predecessor;
    let mut previews = Vec::with_capacity(samples.len());
    for (i, (record, sample)) in capture.records.iter().zip(samples).enumerate() {
        let preview = project_equity_sample(
            &mut projection,
            previous,
            collected_at,
            i + 1,
            record,
            sample,
        )?;
        previews.push(preview);
        previous = record.cursor;
    }
    if previous != capture.receipt.through {
        return Err(E::EquityMismatch.into());
    }
    Ok(previews)
}

mod seeded_execution;
pub(crate) use seeded_execution::{project_executed_equity, project_execution};

impl crate::CoherentRecoverySelection {
    /// Read-only counterfactual multi-asset opening valuation. Require a
    /// fully qualified actual receipt-bound transition and independently
    /// selected pre-start observation history. This API never supplies
    /// runtime marks or changes cold-start risk progression admission.
    pub async fn inspect_multi_asset_opening_equity_preview<S: apexes_strategy::Strategy>(
        &self,
        store: &mut apexes_oms::OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        history: (&crate::OpeningObservationEvidence, &[CompletedObservation]),
    ) -> Result<OpeningEquityPreview, crate::CoherentInspectionError> {
        let (_, opening, _) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let first = capture.records.first().ok_or(E::EquityMismatch)?;
        let sample = capture
            .equity_observations
            .as_deref()
            .and_then(|s| s.first())
            .ok_or(E::EquityMismatch)?;
        preview_opening_equity(
            evidence.instruments,
            &opening.opening,
            &opening.allocation,
            history,
            first,
            sample,
        )
    }
}
