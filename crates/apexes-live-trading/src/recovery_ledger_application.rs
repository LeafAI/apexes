//! F04.05 — reconstruct an isolated cold-start Spot ledger from exact,
//! independently qualified opening allocation and retained application order.
//! Never expose the ledger or advance a live recovery claim.
use crate::{LedgerContinuityError as E, OpeningTrackedAssetEvidence, OpeningWalletEvidence};
use apexes_backtest::{
    ledger::PortfolioLedger,
    observation_receipt::{
        CapturedObservations, CompletedObservation, EquityBalanceInput, EquityObservation,
    },
};
use apexes_core::{AssetClass, Fill, Instrument, MarketEvent, Venue};
use rust_decimal::Decimal;
use std::collections::HashMap;

fn observe(
    ledger: &mut PortfolioLedger,
    records: &[CompletedObservation],
    instruments: &HashMap<String, Instrument>,
    marks: &mut HashMap<String, Decimal>,
) {
    for record in records {
        match &record.event {
            MarketEvent::Trade(trade) => {
                ledger.observe_spot_price(&trade.symbol, trade.timestamp, trade.price);
            }
            MarketEvent::MarkPrice(update) => {
                if let Some(base) = instruments
                    .get(&update.symbol)
                    .and_then(|i| i.base_currency.as_ref())
                {
                    marks.insert(base.clone(), update.mark_price);
                }
            }
            _ => {}
        }
    }
}

/// This deliberately conservative numeric envelope bounds the unchecked
/// Decimal intermediates in the ordinary ledger implementation. The
/// independent cash flow and P&L checks must also have succeeded first.
/// Reject rather than approximate or panic for unqualified magnitudes.
fn bounded(value: Decimal) -> bool {
    value.abs() <= Decimal::from(1_000_000_000_u64) && value.normalize().scale() <= 12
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
        false,
        false,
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
        true,
        false,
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
        false,
        true,
    )
}

fn compare(
    capture: &CapturedObservations,
    instruments: &[Instrument],
    opening: &OpeningWalletEvidence,
    allocation: &OpeningTrackedAssetEvidence,
    fills: &[Fill],
    qualify_equity: bool,
    qualify_risk_fills: bool,
) -> Result<(), E> {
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
    let mut callback_index = 0;
    let mut ledger = PortfolioLedger::new(by_symbol.clone(), initial.into_iter().collect());
    let mut marks = HashMap::new();
    let mut consumed = 0;
    let mut applied = 0;
    for sample in samples.iter().map(Some).chain(std::iter::once(None)) {
        let target = sample.map_or(prefixes.len(), |s| s.applied_fills);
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
            );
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
        let through = sample.map_or(capture.records.len(), |s| s.observation);
        if through < consumed || through > capture.records.len() {
            return Err(E::EquityMismatch);
        }
        observe(
            &mut ledger,
            &capture.records[consumed..through],
            &by_symbol,
            &mut marks,
        );
        consumed = through;
        if let Some(sample) = sample {
            compare_sample(sample, &ledger, &marks, quote.ok_or(E::EquityMismatch)?)?;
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

fn compare_sample(
    sample: &EquityObservation,
    ledger: &PortfolioLedger,
    marks: &HashMap<String, Decimal>,
    quote: &str,
) -> Result<(), E> {
    let mut inputs = Vec::new();
    for (asset, balance) in ledger.balances() {
        if balance.is_zero() {
            continue;
        }
        let mark = marks.get(asset).copied();
        if !bounded(*balance)
            || (asset == quote && mark.is_some())
            || (asset != quote && !mark.is_some_and(|v| v > Decimal::ZERO && bounded(v)))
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
    if inputs != sample.inputs || sample.valuation != Some(total) || sample.dispatched != total {
        return Err(E::EquityMismatch);
    }
    Ok(())
}
