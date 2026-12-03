//! F03.03: offline no-order smoke replay of a qualified capture bundle.
//! Checks the original receipts again, not the provenance claim in JSON.
use crate::{
    BacktestConfig, BacktestReport, CostModel, DepthSequence, FlatFeeSchedule,
    InMemoryMarketDataSource, OrderIntent, ReplaySpeed, SimulatedDepthPolicy, Strategy,
    StrategyContext,
    collector_receipts::{CollectorEvidence, QualificationMethod, QualifiedCapture},
    historical_dataset::{EvidenceBuilder, VerifiedDataset},
    replay_identity::{ReplayIdentityPolicy, canonical_report_sha256},
    run_backtest,
};
use apexes_core::{Instrument, MarketEvent, registry::Registry};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use uuid::Uuid;

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct CollectorReplayReport {
    pub dataset: VerifiedDataset,
    /// This is a label from the input bundle, not independently verified.
    pub declared_qualification_method: QualificationMethod,
    pub events_observed: usize,
    pub simulated_depth: SimulatedDepthPolicy,
    pub fills: usize,
    pub independently_attested: bool,
}

struct NoOrders {
    count: Arc<AtomicUsize>,
    trace: Option<Arc<Mutex<Option<EvidenceBuilder>>>>,
}

fn add_observation(builder: &mut EvidenceBuilder, event: &MarketEvent) -> Result<(), String> {
    let bytes = serde_json::to_vec(event).map_err(|e| e.to_string())?;
    builder.add(&bytes)
}

fn expected_trace(events: &[MarketEvent]) -> Result<(u64, String), String> {
    let mut builder = EvidenceBuilder::default();
    for event in events {
        add_observation(&mut builder, event)?;
    }
    Ok(builder.finish())
}

impl Strategy for NoOrders {
    fn on_market_event(&mut self, event: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        self.count.fetch_add(1, Ordering::Relaxed);
        if let Some(trace) = &self.trace {
            let mut trace = trace.lock().expect("single replay callback trace");
            if let Some(builder) = trace.as_mut()
                && add_observation(builder, event).is_err()
            {
                *trace = None;
            }
        }
        vec![]
    }
}

fn config(instrument: Instrument, dataset: &VerifiedDataset) -> Result<BacktestConfig, String> {
    if instrument.market_type != instrument.venue.market_type()
        || instrument.tick_size <= Decimal::ZERO
        || instrument.lot_size <= Decimal::ZERO
        || instrument.multiplier <= Decimal::ZERO
    {
        return Err("invalid replay instrument".into());
    }
    let quote = instrument
        .quote_currency
        .clone()
        .filter(|s| !s.is_empty())
        .ok_or("replay instrument requires quote currency")?;
    let def = &dataset.manifest.definition;
    Ok(BacktestConfig {
        instruments: vec![instrument],
        date_range: def.start_day..def.end_day_exclusive,
        initial_balances: HashMap::from([(quote, Decimal::ONE)]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps: Decimal::ZERO,
            }),
            funding_rate_bps: None,
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    })
}

/// Recheck the original receipt evidence and require every input event
/// to reach a no-order strategy through the actual historical runner.
/// No trading result, fill quality or independent source attestation.
pub async fn verify_capture_replay(
    bundle: QualifiedCapture,
    instrument: Instrument,
) -> Result<CollectorReplayReport, String> {
    let (summary, _, _) = run_capture(&bundle, &instrument, None).await?;
    Ok(summary)
}

async fn run_capture(
    bundle: &QualifiedCapture,
    instrument: &Instrument,
    identity: Option<ReplayIdentityPolicy>,
) -> Result<(CollectorReplayReport, BacktestReport, Option<String>), String> {
    // The in-memory source sorts by timestamp. Refuse an altered order
    // before passing the input to that adapter.
    bundle.dataset.manifest.verify(&bundle.events)?;
    let cfg = config(instrument.clone(), &bundle.dataset)?;
    let registry = Registry::new();
    registry
        .register::<_, ()>((), bundle.dataset.manifest.clone())
        .map_err(|e| e.to_string())?;
    registry
        .register::<_, ()>(
            (),
            CollectorEvidence {
                journal: bundle.journal.clone(),
            },
        )
        .map_err(|e| e.to_string())?;
    registry
        .register::<_, ()>(
            (),
            SimulatedDepthPolicy {
                sequence: DepthSequence::Contiguous,
                max_age_ms: 30_000,
            },
        )
        .map_err(|e| e.to_string())?;
    if let Some(identity) = identity {
        registry
            .register::<_, ()>((), identity)
            .map_err(|e| e.to_string())?;
    }
    let expected = bundle.events.len();
    let trace = identity.map(|_| Arc::new(Mutex::new(Some(EvidenceBuilder::default()))));
    let source = if identity.is_some() {
        InMemoryMarketDataSource::from_observation_ordered(bundle.events.clone())
            .map_err(|e| e.to_string())?
    } else {
        InMemoryMarketDataSource::new(bundle.events.clone())
    };
    let observed = Arc::new(AtomicUsize::new(0));
    let report = run_backtest(
        cfg,
        &registry,
        source,
        NoOrders {
            count: observed.clone(),
            trace: trace.clone(),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    let dataset = report
        .historical_dataset
        .clone()
        .ok_or("replay omitted dataset verification")?;
    let simulated_depth = report
        .simulated_depth
        .ok_or("replay omitted strict depth policy")?;
    let events_observed = observed.load(Ordering::Relaxed);
    if dataset != bundle.dataset
        || events_observed != expected
        || simulated_depth.sequence != DepthSequence::VerifiedRanges
        || !report.trades.is_empty()
    {
        return Err(
            "replay evidence, event count, depth policy or no-order invariant mismatch".into(),
        );
    }
    let callback_sha256 = match trace {
        Some(trace) => {
            let actual = trace
                .lock()
                .map_err(|_| "callback trace unavailable")?
                .take()
                .ok_or("callback trace encoding failed")?
                .finish();
            if actual != expected_trace(&bundle.events)? || report.replay_identity != identity {
                return Err("replay callback order or identity mismatch".into());
            }
            Some(actual.1)
        }
        None => None,
    };
    let summary = CollectorReplayReport {
        dataset,
        declared_qualification_method: bundle.qualification_method,
        events_observed,
        simulated_depth,
        fills: report.trades.len(),
        independently_attested: false,
    };
    Ok((summary, report, callback_sha256))
}

/// Explicit operator-selected bytes and repeatability profile. The selection
/// must come from an independent trusted source for substitution detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureReplaySelection {
    pub schema_version: u32,
    pub bundle_sha256: String,
    pub instrument_sha256: String,
    pub namespace: Uuid,
    pub runs: u8,
}

pub const MAX_CAPTURE_REPLAY_BUNDLE_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_CAPTURE_REPLAY_INSTRUMENT_BYTES: usize = 64 * 1024;
pub const MAX_CAPTURE_REPLAY_SELECTION_BYTES: usize = 4096;

impl CaptureReplaySelection {
    pub fn validate(&self) -> Result<(), String> {
        let valid_digest = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if self.schema_version != 1
            || !(2..=5).contains(&self.runs)
            || self.namespace.is_nil()
            || !valid_digest(&self.bundle_sha256)
            || !valid_digest(&self.instrument_sha256)
        {
            return Err("invalid capture replay selection: require version 1, two to five runs, nonnil namespace and lowercase SHA-256 digests".into());
        }
        Ok(())
    }
}

/// Retained reproducibility evidence, not an authenticity signature, market
/// coverage claim, executable strategy result or independent attestation.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct CaptureRepeatabilityReceipt {
    pub schema_version: u32,
    pub selection: CaptureReplaySelection,
    pub replay: CollectorReplayReport,
    pub runs_verified: u8,
    pub canonical_report_sha256: String,
    pub callback_trace_sha256: String,
}

/// Verify the selected exact file bytes before decoding, then independently
/// initialize registry, strategy, and simulation for each repetition.
/// A failed run or any report/callback mismatch returns no receipt.
pub async fn qualify_capture_repeatability(
    selection: CaptureReplaySelection,
    bundle_bytes: &[u8],
    instrument_bytes: &[u8],
) -> Result<CaptureRepeatabilityReceipt, String> {
    selection.validate()?;
    if bundle_bytes.len() > MAX_CAPTURE_REPLAY_BUNDLE_BYTES
        || instrument_bytes.len() > MAX_CAPTURE_REPLAY_INSTRUMENT_BYTES
    {
        return Err("capture replay input exceeds capacity".into());
    }
    if format!("{:x}", Sha256::digest(bundle_bytes)) != selection.bundle_sha256
        || format!("{:x}", Sha256::digest(instrument_bytes)) != selection.instrument_sha256
    {
        return Err("capture replay selected input digest mismatch".into());
    }
    let bundle: QualifiedCapture = serde_json::from_slice(bundle_bytes)
        .map_err(|e| format!("capture bundle encoding: {e}"))?;
    let instrument: Instrument = serde_json::from_slice(instrument_bytes)
        .map_err(|e| format!("replay instrument encoding: {e}"))?;
    let identity = Some(ReplayIdentityPolicy {
        namespace: selection.namespace,
    });
    let mut baseline = None;
    for _ in 0..selection.runs {
        let (summary, report, trace) = run_capture(&bundle, &instrument, identity).await?;
        let current = (
            summary,
            canonical_report_sha256(&report).map_err(|e| e.to_string())?,
            trace.ok_or("callback trace missing")?,
        );
        if let Some(previous) = &baseline {
            if previous != &current {
                return Err("capture replay repeatability mismatch".into());
            }
        } else {
            baseline = Some(current);
        }
    }
    let (replay, canonical_report_sha256, callback_trace_sha256) =
        baseline.ok_or("no replay runs verified")?;
    Ok(CaptureRepeatabilityReceipt {
        schema_version: 1,
        runs_verified: selection.runs,
        selection,
        replay,
        canonical_report_sha256,
        callback_trace_sha256,
    })
}
