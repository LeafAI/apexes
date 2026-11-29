//! F04.05: sealed historical pre-event risk mark projection.
//! No runnable mark map, risk checker, startup claim or restoration authority.
use crate::{
    CoherentInspectionError, OpeningCollectionReceipt, OpeningObservationEvidence,
    RecoverySelection, StrategyRecoveryError,
    recovery_collection_receipt::digest,
    recovery_ledger_application::{
        OpeningMarkProjection, project_executed_equity, project_first_equity,
        project_no_order_equity, reconstruct_opening_marks,
    },
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::{CompletedObservation, EquityBalanceInput};
use apexes_core::{Instrument, Venue};
use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAX_BYTES: usize = 1024 * 1024;
const DOMAIN: &[u8] = b"apexes-opening-risk-mark-receipt-v1:";

/// Independently chosen opening collection and pre-start observations.
/// The collection digest must be retained separately by the caller.
#[derive(Clone, Copy)]
pub struct OpeningMarkEvidenceSelection<'a> {
    pub opening: &'a OpeningCollectionReceipt,
    pub opening_sha256: &'a str,
    pub tracked_balances: &'a [(String, Decimal)],
    pub instruments: &'a [Instrument],
    pub history: &'a OpeningObservationEvidence,
    pub records: &'a [CompletedObservation],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningMarkSource {
    pub asset: String,
    pub venue: Venue,
    pub symbol: String,
    pub price: Decimal,
    pub source_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    predecessor: CheckpointReceipt,
    owner_fingerprint: String,
    opening_sha256: String,
    instruments_sha256: String,
    history_sha256: String,
    allocation: Vec<(String, Decimal)>,
    collected_at: DateTime<Utc>,
    inputs: Vec<EquityBalanceInput>,
    marks: Vec<OpeningMarkSource>,
    equity: Decimal,
}

/// A digest-sealed counterfactual projection, not a live initialization token.
/// Reopening verifies integrity only; requalification requires original inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningMarkReceipt {
    body: Body,
    sha256: String,
}

impl OpeningMarkReceipt {
    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        if b.version != 1
            || b.predecessor.cursor.ordinal == 0
            || !digest_valid(&b.predecessor.envelope_sha256)
            || !digest_valid(&b.owner_fingerprint)
            || !digest_valid(&b.opening_sha256)
            || !digest_valid(&b.instruments_sha256)
            || !digest_valid(&b.history_sha256)
            || b.collected_at < b.predecessor.cursor.observed_at
            || b.allocation.len() > 128
            || b.inputs.len() > 128
            || b.marks.len() > 128
            || !b.allocation.windows(2).all(|w| w[0].0 < w[1].0)
            || !b.inputs.windows(2).all(|w| w[0].asset < w[1].asset)
            || !b.marks.windows(2).all(|w| w[0].asset < w[1].asset)
            || b.marks.iter().any(|m| {
                m.venue != Venue::Binance
                    || m.price <= Decimal::ZERO
                    || m.source_at > b.predecessor.cursor.observed_at
                    || b.collected_at - m.source_at > TimeDelta::minutes(5)
            })
            || !b
                .allocation
                .iter()
                .filter(|(_, v)| !v.is_zero())
                .map(|(a, v)| (a, *v))
                .eq(b.inputs.iter().map(|r| (&r.asset, r.balance)))
            || !b
                .inputs
                .iter()
                .filter_map(|r| r.mark.map(|p| (&r.asset, p)))
                .eq(b.marks.iter().map(|m| (&m.asset, m.price)))
            || b.inputs.iter().any(|r| r.balance < Decimal::ZERO)
            || b.inputs
                .iter()
                .try_fold(Decimal::ZERO, |sum, row| {
                    crate::recovery_ledger::exact_add(
                        sum,
                        crate::recovery_ledger::exact_mul(
                            row.balance,
                            row.mark.unwrap_or(Decimal::ONE),
                        )?,
                    )
                })
                .ok()
                != Some(b.equity)
            || self.sha256 != digest(DOMAIN, b)?
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn collected_at(&self) -> DateTime<Utc> {
        self.body.collected_at
    }
    pub fn inputs(&self) -> &[EquityBalanceInput] {
        &self.body.inputs
    }
    pub fn marks(&self) -> &[OpeningMarkSource] {
        &self.body.marks
    }
    pub fn equity(&self) -> Decimal {
        self.body.equity
    }

    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }

    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected_sha256 || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }

    /// Independently rerun all selected evidence checks; never trust the
    /// serialized mark rows merely because the receipt is self-consistent.
    pub fn requalify(
        &self,
        selection: &RecoverySelection,
        evidence: OpeningMarkEvidenceSelection<'_>,
        selected_sha256: &str,
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        if self.sha256 != selected_sha256
            || *self != selection.inspect_opening_mark_receipt(evidence)?
        {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok(())
    }
}

impl RecoverySelection {
    /// Seal a historical isolated projection at the independently selected
    /// opening collection completion, not at the current wall clock.
    /// Complete mark coverage must hold at checkpoint and collection time.
    pub fn inspect_opening_mark_receipt(
        &self,
        evidence: OpeningMarkEvidenceSelection<'_>,
    ) -> Result<OpeningMarkReceipt, CoherentInspectionError> {
        Ok(self.qualify_opening_mark_projection(evidence)?.0)
    }

    fn qualify_opening_mark_projection(
        &self,
        evidence: OpeningMarkEvidenceSelection<'_>,
    ) -> Result<(OpeningMarkReceipt, OpeningMarkProjection), CoherentInspectionError> {
        let opening = evidence.opening.select(
            self,
            evidence.instruments,
            evidence.tracked_balances,
            evidence.opening_sha256,
        )?;
        let projection = reconstruct_opening_marks(
            evidence.instruments,
            &opening.opening,
            &opening.allocation,
            (evidence.history, evidence.records),
        )?;
        let (inputs, equity) = projection.inputs_at(opening.inspected_at)?;
        let marks = mark_rows(
            evidence.instruments,
            &inputs,
            projection.mark_sources(&inputs),
        )?;
        let body = Body {
            version: 1,
            predecessor: self.receipt().clone(),
            owner_fingerprint: self.owner_fingerprint().into(),
            opening_sha256: evidence.opening_sha256.into(),
            instruments_sha256: digest(
                b"apexes-opening-mark-instruments-v1:",
                &evidence.instruments,
            )?,
            history_sha256: digest(b"apexes-opening-mark-history-v1:", evidence.history)?,
            allocation: opening.allocation.balances,
            collected_at: opening.inspected_at,
            inputs,
            marks,
            equity,
        };
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = OpeningMarkReceipt { body, sha256 };
        receipt.encode()?;
        Ok((receipt, projection))
    }
}

fn mark_rows(
    instruments: &[Instrument],
    inputs: &[EquityBalanceInput],
    sources: Vec<(String, DateTime<Utc>)>,
) -> Result<Vec<OpeningMarkSource>, crate::LedgerContinuityError> {
    use crate::LedgerContinuityError as E;
    sources
        .into_iter()
        .map(|(asset, source_at)| {
            let instrument = instruments
                .iter()
                .find(|i| i.base_currency.as_deref() == Some(asset.as_str()))
                .ok_or(E::EquityMismatch)?;
            let price = inputs
                .iter()
                .find(|r| r.asset == asset)
                .and_then(|r| r.mark)
                .ok_or(E::EquityMismatch)?;
            Ok(OpeningMarkSource {
                asset,
                venue: instrument.venue,
                symbol: instrument.symbol.clone(),
                price,
                source_at,
            })
        })
        .collect()
}

/// The independently selected receipt digest and original pre-start history.
/// Wallet, allocation and instrument selection come from the actual transition.
#[derive(Clone, Copy)]
pub struct SeededFirstEquitySelection<'a> {
    pub receipt: &'a OpeningMarkReceipt,
    pub receipt_sha256: &'a str,
    pub history: &'a OpeningObservationEvidence,
    pub records: &'a [CompletedObservation],
}

/// Historical counterfactual first-sample qualification. Not a risk progression
/// witness or evidence of actual runtime mark consumption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededFirstEquityPreview {
    pub opening_mark_sha256: String,
    pub transition_sha256: String,
    pub first_cursor: StateCursor,
    pub first_marks: Vec<OpeningMarkSource>,
    pub equity: crate::OpeningEquityPreview,
}

/// One exact counterfactual valuation alongside the corresponding actual sample.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededEquitySample {
    pub cursor: StateCursor,
    pub inputs: Vec<EquityBalanceInput>,
    pub marks: Vec<OpeningMarkSource>,
    pub equity: Decimal,
    pub retained: apexes_backtest::observation_receipt::EquityObservation,
}

/// Complete counterfactual history, not a runnable risk state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededEquityHistory {
    pub opening_mark_sha256: String,
    pub transition_sha256: String,
    pub samples: Vec<SeededEquitySample>,
}

impl crate::CoherentRecoverySelection {
    pub(crate) fn qualify_selected_seed(
        &self,
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<(OpeningMarkReceipt, OpeningMarkProjection), CoherentInspectionError> {
        seed.receipt.encode()?;
        if seed.receipt.sha256() != seed.receipt_sha256 {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        let (qualified, projection) =
            self.predecessor
                .qualify_opening_mark_projection(OpeningMarkEvidenceSelection {
                    opening: evidence.collections.opening,
                    opening_sha256: evidence.collections.opening_sha256,
                    tracked_balances: evidence.collections.tracked_balances,
                    instruments: evidence.instruments,
                    history: seed.history,
                    records: seed.records,
                })?;
        if qualified != *seed.receipt {
            return Err(StrategyRecoveryError::InvalidReceipt.into());
        }
        Ok((qualified, projection))
    }

    /// Independently qualify the entire retained no-order history in an
    /// isolated seeded projection. Reject any execution-bearing boundary.
    pub async fn inspect_seeded_equity_history<S: apexes_strategy::Strategy>(
        &self,
        store: &mut apexes_oms::OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<SeededEquityHistory, CoherentInspectionError> {
        let (transition, _, _) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let (qualified, projection) = self.qualify_selected_seed(evidence, seed)?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let boundary = self.receipt();
        let previews = project_no_order_equity(
            projection,
            self.predecessor.receipt().cursor,
            qualified.collected_at(),
            &capture,
            (boundary.order_count, boundary.fill_count),
        )?;
        seeded_history_result(
            evidence.instruments,
            &qualified,
            &transition,
            &capture,
            previews,
        )
    }

    /// Requalify the exact actual transition, then independently reconstruct
    /// supported Spot execution prefixes with counterfactual opening marks.
    /// Nonzero third-asset commissions remain outside this narrow contract.
    pub async fn inspect_seeded_execution_equity<S: apexes_strategy::Strategy>(
        &self,
        store: &mut apexes_oms::OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<SeededEquityHistory, CoherentInspectionError> {
        Ok(self
            .qualify_seeded_execution_equity(store, ems_postgres_url, strategies, evidence, seed)
            .await?
            .0)
    }

    pub(crate) async fn qualify_seeded_execution_equity<S: apexes_strategy::Strategy>(
        &self,
        store: &mut apexes_oms::OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<
        (
            SeededEquityHistory,
            Vec<apexes_backtest::observation_receipt::FillObservationPrefix>,
        ),
        CoherentInspectionError,
    > {
        let (transition, _, _) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let (qualified, projection) = self.qualify_selected_seed(evidence, seed)?;
        let boundary = self.receipt();
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(apexes_core::Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &snapshot
                .capture
                .ok_or(crate::ObservationEvidenceError::Encoding)?,
            self.predecessor.receipt().cursor,
            boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let previews = project_executed_equity(
            projection,
            qualified.collected_at(),
            &capture,
            &fills,
            (boundary.order_count, boundary.fill_count),
        )?;
        let history = seeded_history_result(
            evidence.instruments,
            &qualified,
            &transition,
            &capture,
            previews,
        )?;
        let prefixes = capture
            .fill_observation_prefixes
            .ok_or(crate::LedgerContinuityError::FeeMismatch)?;
        Ok((history, prefixes))
    }

    /// Independently requalify the actual transition and the selected opening
    /// mark receipt. Apply the retained first event to the same isolated
    /// reconstructed projection that matched the receipt, never to live state.
    pub async fn inspect_seeded_first_equity<S: apexes_strategy::Strategy>(
        &self,
        store: &mut apexes_oms::OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        seed: SeededFirstEquitySelection<'_>,
    ) -> Result<SeededFirstEquityPreview, CoherentInspectionError> {
        use crate::LedgerContinuityError as E;
        let (transition, opening, _) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let (qualified, projection) = self.qualify_selected_seed(evidence, seed)?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let first = capture.records.first().ok_or(E::EquityMismatch)?;
        let sample = capture
            .equity_observations
            .as_deref()
            .and_then(|s| s.first())
            .ok_or(E::EquityMismatch)?;
        if first.cursor.observed_at <= qualified.collected_at() {
            return Err(E::EquityMismatch.into());
        }
        let equity = project_first_equity(projection, &opening.opening, first, sample)?;
        let first_marks = mark_rows(
            evidence.instruments,
            &equity.first_inputs,
            equity.first_mark_sources.clone(),
        )?;
        Ok(SeededFirstEquityPreview {
            opening_mark_sha256: qualified.sha256().into(),
            transition_sha256: transition.sha256().into(),
            first_cursor: first.cursor,
            first_marks,
            equity,
        })
    }
}

fn seeded_history_result(
    instruments: &[Instrument],
    qualified: &OpeningMarkReceipt,
    transition: &crate::ReceiptBoundTransitionWitness,
    capture: &apexes_backtest::observation_receipt::CapturedObservations,
    previews: Vec<crate::OpeningEquityPreview>,
) -> Result<SeededEquityHistory, CoherentInspectionError> {
    if previews.len() != capture.records.len() {
        return Err(crate::LedgerContinuityError::EquityMismatch.into());
    }
    let samples = capture
        .records
        .iter()
        .zip(previews)
        .map(|(record, preview)| {
            let marks = mark_rows(
                instruments,
                &preview.first_inputs,
                preview.first_mark_sources,
            )?;
            Ok(SeededEquitySample {
                cursor: record.cursor,
                inputs: preview.first_inputs,
                marks,
                equity: preview.first_equity,
                retained: preview.retained_first,
            })
        })
        .collect::<Result<Vec<_>, crate::LedgerContinuityError>>()?;
    Ok(SeededEquityHistory {
        opening_mark_sha256: qualified.sha256().into(),
        transition_sha256: transition.sha256().into(),
        samples,
    })
}
