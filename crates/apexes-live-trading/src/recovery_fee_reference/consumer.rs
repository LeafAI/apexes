//! Match independently selected consumer availability to the exact source
//! trade and its position in a verified capture. Ledger price provenance
//! remains exchange-source time, not the later consumer callback time.
use super::{E, FeeReferenceObservation, FeeReferenceReceipt};
use crate::{
    ClosingFeeMarkEvidence, ConversionScopeEvidence,
    recovery_fee_journal::SelectedFeeJournalEvidence,
};
use apexes_backtest::observation_receipt::{
    CapturedObservations, CompletedObservation, ObservationClock,
};
use apexes_core::{Fill, Instrument, MarketEvent, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

type Key<'a> = (Venue, &'a str, &'a str, DateTime<Utc>);
type Source = (usize, DateTime<Utc>, Decimal);

struct ConsumerTrades<'a>(HashMap<Key<'a>, Option<Source>>);

impl<'a> ConsumerTrades<'a> {
    fn new(
        scope: &'a ConversionScopeEvidence,
        records: &[CompletedObservation],
    ) -> Result<Self, E> {
        if records.len() > 8192 || scope.instruments.len() > 128 {
            return Err(E::Execution);
        }
        let roles = scope
            .instruments
            .iter()
            .map(|role| (role.symbol.as_str(), role))
            .collect::<HashMap<_, _>>();
        let mut index = HashMap::new();
        for (i, record) in records.iter().enumerate() {
            let MarketEvent::Trade(trade) = &record.event else {
                continue;
            };
            let role = roles.get(trade.symbol.as_str()).ok_or(E::Execution)?;
            if trade.venue != role.venue || trade.timestamp > record.cursor.observed_at {
                return Err(E::Interval);
            }
            let key = (
                trade.venue,
                role.base.as_str(),
                role.quote.as_str(),
                record.cursor.observed_at,
            );
            let value = (i + 1, trade.timestamp, trade.price);
            index
                .entry(key)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(value));
        }
        Ok(Self(index))
    }

    /// Require every captured trade for each fee-bearing conversion pair,
    /// not just the two rows selected at execution and closing. Unrelated
    /// pairs may be omitted, but supplied rows are always checked separately.
    fn compare_coverage(
        &self,
        rows: &[FeeReferenceObservation],
        required: &HashSet<(Venue, &str, &str)>,
    ) -> Result<(), E> {
        let supplied: HashSet<_> = rows
            .iter()
            .map(|r| (r.venue, r.asset.as_str(), r.quote.as_str(), r.available_at))
            .collect();
        for (&(venue, base, quote, available), source) in &self.0 {
            if required.contains(&(venue, base, quote))
                && (source.is_none() || !supplied.contains(&(venue, base, quote, available)))
            {
                return Err(E::FeeMismatch);
            }
        }
        Ok(())
    }

    fn source_time(
        &self,
        row: &FeeReferenceObservation,
        prefix: usize,
    ) -> Result<DateTime<Utc>, E> {
        self.0
            .get(&(
                row.venue,
                row.asset.as_str(),
                row.quote.as_str(),
                row.available_at,
            ))
            .and_then(|entry| *entry)
            .filter(|(ordinal, _, price)| *ordinal <= prefix && *price == row.rate)
            .map(|(_, source, _)| source)
            .ok_or(E::FeeMismatch)
    }
}

impl FeeReferenceReceipt {
    /// Only for the selected durable consumer-clock path, after its
    /// observation receipt, complete scope, prices and actual fill prefix
    /// have been independently compared. Select by availability first and
    /// only then translate the matched trade to the retained source time.
    pub(crate) fn compare_consumer_journal(
        &self,
        evidence: &SelectedFeeJournalEvidence<'_>,
        capture: &CapturedObservations,
        instruments: &[Instrument],
        fills: &[Fill],
    ) -> Result<ClosingFeeMarkEvidence, E> {
        if capture.receipt.clock != ObservationClock::ConsumerUtc {
            return Err(E::Interval);
        }
        let selected = &evidence.selection;
        self.verify_source_bytes(selected, evidence.source_bytes)?;
        let ledger = capture.ledger.as_ref().ok_or(E::CapturedLedgerMismatch)?;
        let index = ConsumerTrades::new(evidence.conversion_scope, &capture.records)?;
        // Even unused rows are evidence: an independently rehashed artifact
        // must not assert trades absent from the selected capture.
        for row in &self.rows {
            index.source_time(row, capture.records.len())?;
        }
        let prefixes = capture
            .fill_observation_prefixes
            .as_ref()
            .ok_or(E::FeeMismatch)?;
        let by_fill = prefixes
            .iter()
            .map(|p| (p.fill_id, p.observations))
            .collect::<HashMap<_, _>>();
        if by_fill.len() != fills.len() || prefixes.len() != fills.len() {
            return Err(E::FeeMismatch);
        }
        let mut rates = self.execution_rates(selected, instruments, fills)?;
        let mut required = HashSet::new();
        for rate in &rates.rates {
            required.insert((rate.venue, rate.asset.as_str(), rate.quote.as_str()));
        }
        let fees = ledger.fee_valuation.as_ref().ok_or(E::FeeMismatch)?;
        for account in &fees.accounts {
            for (asset, quantity) in &account.fees {
                if !quantity.is_zero() && asset != &account.quote {
                    required.insert((account.venue, asset.as_str(), account.quote.as_str()));
                }
            }
        }
        index.compare_coverage(&self.rows, &required)?;
        for rate in &mut rates.rates {
            let row = FeeReferenceObservation {
                venue: rate.venue,
                asset: rate.asset.clone(),
                quote: rate.quote.clone(),
                available_at: rate.observed_at,
                rate: rate.rate,
            };
            let prefix = *by_fill.get(&rate.fill_id).ok_or(E::FeeMismatch)?;
            rate.observed_at = index.source_time(&row, prefix)?;
        }
        let ownership = &evidence.ownership;
        ownership.compare_account(selected.boundary, selected.owner_sha256, instruments, fills)?;
        rates.compare_with_ownership(
            selected.boundary,
            selected.owner_sha256,
            ledger,
            instruments,
            fills,
            (ownership.allocation, ownership.opening, ownership.closing),
        )?;
        crate::recovery_pnl::compare_fee_bearing_pnl(ledger, instruments, fills)?;
        self.compare_closing_with_source_time(selected, ledger, instruments, |row| {
            index.source_time(row, capture.records.len())
        })
    }
}
