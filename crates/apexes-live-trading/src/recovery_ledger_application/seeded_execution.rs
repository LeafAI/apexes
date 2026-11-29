//! F04.05 — isolated seeded execution-prefix equity reconstruction.
use super::*;

/// Project only the risk marks from pre-start history. The execution ledger
/// starts from the same allocation as the independently verified cold run;
/// historical trade prints must not seed fee conversion or execution state.
pub(crate) fn project_executed_equity(
    projection: OpeningMarkProjection,
    collected_at: DateTime<Utc>,
    capture: &CapturedObservations,
    fills: &[Fill],
    counts: (i64, i64),
) -> Result<Vec<OpeningEquityPreview>, crate::CoherentInspectionError> {
    Ok(project_execution(projection, collected_at, capture, fills, counts, false)?.0)
}

/// Exact logical fill-prefix valuation, not wall-clock callback valuation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeededCallbackEquity {
    pub retained: apexes_backtest::observation_receipt::RiskFillObservation,
    pub cursor: apexes_strategy::checkpoint::StateCursor,
    pub inputs: Vec<apexes_backtest::observation_receipt::EquityBalanceInput>,
    pub sources: Vec<(String, DateTime<Utc>)>,
    pub equity: Decimal,
}

pub(crate) fn project_execution(
    mut projection: OpeningMarkProjection,
    collected_at: DateTime<Utc>,
    capture: &CapturedObservations,
    fills: &[Fill],
    counts: (i64, i64),
    qualify_callbacks: bool,
) -> Result<(Vec<OpeningEquityPreview>, Vec<SeededCallbackEquity>), crate::CoherentInspectionError>
{
    let samples = capture
        .equity_observations
        .as_deref()
        .ok_or(E::EquityMismatch)?;
    let prefixes = capture
        .fill_observation_prefixes
        .as_deref()
        .ok_or(E::FeeMismatch)?;
    if counts.0 <= 0
        || counts.1 <= 0
        || usize::try_from(counts.1).ok() != Some(fills.len())
        || fills.len() > 8192
        || prefixes.len() != fills.len()
        || capture.records.is_empty()
        || capture.records.len() > 8192
        || samples.len() != capture.records.len()
        || capture.records[0].cursor.observed_at <= collected_at
        || fills.iter().any(|f| {
            !bounded(f.price) || !bounded(f.quantity) || !bounded(f.fee)
                || f.price <= Decimal::ZERO || f.quantity <= Decimal::ZERO || f.fee < Decimal::ZERO
                || f.venue != Venue::Binance || f.leverage.is_some() || f.margin_mode.is_some()
                || !projection.instruments.get(&f.symbol).is_some_and(|i| {
                    f.fee.is_zero() || f.fee_currency.as_deref().is_some_and(|asset| {
                        i.base_currency.as_deref() == Some(asset) || i.quote_currency.as_deref() == Some(asset)
                    })
                })
        })
        || capture.records.iter().any(|r| matches!(&r.event, MarketEvent::Trade(t) if !bounded(t.price) || t.price <= Decimal::ZERO))
    {
        return Err(E::Execution.into());
    }
    capture
        .qualify_equity_observations(samples)
        .map_err(|_| E::EquityMismatch)?;
    let callbacks = if qualify_callbacks {
        let rows = capture
            .risk_fill_observations
            .as_deref()
            .ok_or(E::RiskFillMismatch)?;
        capture
            .qualify_risk_fills(rows)
            .map_err(|_| E::RiskFillMismatch)?;
        if rows.len() != prefixes.len()
            || rows
                .iter()
                .zip(prefixes)
                .any(|(c, p)| c.fill_id != p.fill_id || c.observations == 0)
        {
            return Err(E::RiskFillMismatch.into());
        }
        rows
    } else {
        &[]
    };
    let mut callback_results = Vec::with_capacity(callbacks.len());
    projection.ledger = PortfolioLedger::new(
        projection.instruments.clone(),
        projection.ledger.balances().clone(),
    );
    let mut journal: HashMap<_, _> = fills.iter().map(|f| (f.id, f)).collect();
    if journal.len() != fills.len() {
        return Err(E::FeeMismatch.into());
    }
    let mut consumed = 0;
    let mut applied = 0;
    let mut previews = Vec::with_capacity(samples.len());
    // Apply each exact fill prefix before its associated equity sample,
    // then consume any remaining fills/events through the closing boundary.
    for sample in samples.iter().map(Some).chain(std::iter::once(None)) {
        let target = sample.map_or(prefixes.len(), |s| s.applied_fills);
        let through = sample.map_or(capture.records.len(), |s| s.observation);
        if through < consumed
            || through > capture.records.len()
            || target < applied
            || target > prefixes.len()
        {
            return Err(E::EquityMismatch.into());
        }
        while applied < target {
            let prefix = prefixes.get(applied).ok_or(E::FeeMismatch)?;
            if prefix.observations < consumed || prefix.observations > through {
                return Err(E::FeeMismatch.into());
            }
            advance_projection(
                &mut projection,
                &capture.records[consumed..prefix.observations],
            )?;
            consumed = prefix.observations;
            let fill = journal.remove(&prefix.fill_id).ok_or(E::FeeMismatch)?;
            projection
                .ledger
                .apply_fill(fill)
                .map_err(|_| E::ApplicationMismatch)?;
            applied += 1;
            while let Some(callback) = callbacks.get(callback_results.len())
                && callback.applied_fills == applied
            {
                if callback.observations != consumed {
                    return Err(E::RiskFillMismatch.into());
                }
                let cursor = capture
                    .records
                    .get(consumed.checked_sub(1).ok_or(E::RiskFillMismatch)?)
                    .ok_or(E::RiskFillMismatch)?
                    .cursor;
                let mut balances = projection
                    .ledger
                    .balances()
                    .iter()
                    .map(|(s, v)| (s.clone(), *v))
                    .collect::<Vec<_>>();
                let mut positions = projection
                    .ledger
                    .positions()
                    .iter()
                    .map(|(s, p)| (s.clone(), p.quantity))
                    .collect::<Vec<_>>();
                balances.sort_by(|a, b| a.0.cmp(&b.0));
                positions.sort_by(|a, b| a.0.cmp(&b.0));
                if balances != callback.balances
                    || positions != callback.positions
                    || balances.iter().chain(&positions).any(|(_, v)| !bounded(*v))
                {
                    return Err(E::RiskFillMismatch.into());
                }
                let (inputs, equity) = projection.inputs_at(cursor.observed_at)?;
                let sources = projection.mark_sources(&inputs);
                callback_results.push(SeededCallbackEquity {
                    retained: callback.clone(),
                    cursor,
                    inputs,
                    sources,
                    equity,
                });
            }
        }
        advance_projection(&mut projection, &capture.records[consumed..through])?;
        consumed = through;
        if let Some(sample) = sample {
            let record = capture
                .records
                .get(through.checked_sub(1).ok_or(E::EquityMismatch)?)
                .ok_or(E::EquityMismatch)?;
            previews.push(project_retained_sample(&projection, record, sample)?);
        }
    }
    if !journal.is_empty()
        || projection
            .ledger
            .inspect_evidence()
            .map_err(|_| E::ApplicationMismatch)?
            != *capture.ledger.as_ref().ok_or(E::CapturedLedgerMismatch)?
    {
        return Err(E::ApplicationMismatch.into());
    }
    if callback_results.len() != callbacks.len() {
        return Err(E::RiskFillMismatch.into());
    }
    Ok((previews, callback_results))
}

fn advance_projection(
    projection: &mut OpeningMarkProjection,
    records: &[CompletedObservation],
) -> Result<(), E> {
    observe(
        &mut projection.ledger,
        records,
        &projection.instruments,
        &mut projection.marks,
        Some(&mut projection.sources),
    )
}
