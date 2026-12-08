//! Profile exact immutable report receipt verification and model loading.
//!
//! The command never executes a strategy, creates a store, modifies an artifact,
//! or claims that sequential warm-cache samples represent cold-disk behavior.
use std::{path::PathBuf, time::Instant};

use apexes_research::ResearchStore;
use apexes_ui::backtest_report::{ReportLoadProfile, ReportModel};
use clap::Parser;
use serde::Serialize;

const MAX_WARMUP_LOADS: usize = 10;
const MAX_MEASURED_LOADS: usize = 100;

#[derive(Debug, Clone, Parser)]
#[command(
    about = "Measure receipt verification and report decoding for exact retained results without executing them"
)]
struct Args {
    /// Existing trusted research-store directory. It is opened without creation.
    #[arg(long)]
    store: PathBuf,
    /// Exact 64-character lowercase SHA-256 primary result artifact ID.
    #[arg(long)]
    result: String,
    /// Optional distinct comparison result ID, admitted by the viewer's compatibility rules.
    #[arg(long)]
    compare: Option<String>,
    /// Sequential unrecorded loads for each receipt (0-10).
    #[arg(long, default_value_t = 1)]
    warmup_loads: usize,
    /// Recorded sequential loads for each receipt (1-100).
    #[arg(long, default_value_t = 7)]
    samples: usize,
}

#[derive(Debug, Serialize)]
struct TimingDistribution {
    min_nanos: u64,
    p50_nanos: u64,
    p95_nanos: u64,
    max_nanos: u64,
}

#[derive(Debug, Serialize)]
struct ReceiptProfile {
    result_id: String,
    output_bytes: usize,
    equity_samples: usize,
    fill_rows: usize,
    receipt_verification: TimingDistribution,
    output_decode: TimingDistribution,
    validation_projection: TimingDistribution,
    total: TimingDistribution,
    samples: Vec<ReportLoadProfile>,
}

#[derive(Debug, Serialize)]
struct ProfileDocument {
    schema_version: u32,
    measurement: &'static str,
    warmup_loads_per_receipt: usize,
    measured_loads_per_receipt: usize,
    store_open_nanos: u64,
    primary: ReceiptProfile,
    comparison: Option<ReceiptProfile>,
    comparison_compatibility_nanos: Option<u64>,
    cache_note: &'static str,
}

fn validate_id(id: &str) -> Result<(), &'static str> {
    if id.len() == 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err("result must be an exact 64-character lowercase SHA-256 ID")
    }
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn distribution(values: impl IntoIterator<Item = u64>) -> Result<TimingDistribution, &'static str> {
    let mut values: Vec<u64> = values.into_iter().collect();
    if values.is_empty() {
        return Err("at least one measured sample is required");
    }
    values.sort_unstable();
    let nearest_rank = |percent: usize| {
        let rank = values.len().saturating_mul(percent).saturating_add(99) / 100;
        values[rank.saturating_sub(1).min(values.len() - 1)]
    };
    Ok(TimingDistribution {
        min_nanos: values[0],
        p50_nanos: nearest_rank(50),
        p95_nanos: nearest_rank(95),
        max_nanos: *values.last().expect("nonempty sample set"),
    })
}

fn same_shape(left: ReportLoadProfile, right: ReportLoadProfile) -> bool {
    left.output_bytes == right.output_bytes
        && left.equity_samples == right.equity_samples
        && left.fill_rows == right.fill_rows
}

fn summarize_receipt(
    result_id: &str,
    samples: Vec<ReportLoadProfile>,
) -> Result<ReceiptProfile, &'static str> {
    let first = *samples.first().ok_or("no measured samples")?;
    if samples.iter().any(|sample| !same_shape(first, *sample)) {
        return Err("selected receipt shape changed between measured loads");
    }
    Ok(ReceiptProfile {
        result_id: result_id.to_owned(),
        output_bytes: first.output_bytes,
        equity_samples: first.equity_samples,
        fill_rows: first.fill_rows,
        receipt_verification: distribution(
            samples
                .iter()
                .map(|sample| sample.receipt_verification_nanos),
        )?,
        output_decode: distribution(samples.iter().map(|sample| sample.output_decode_nanos))?,
        validation_projection: distribution(
            samples
                .iter()
                .map(|sample| sample.validation_projection_nanos),
        )?,
        total: distribution(samples.iter().map(|sample| sample.total_nanos))?,
        samples,
    })
}

fn validate_args(args: &Args) -> Result<(), &'static str> {
    validate_id(&args.result)?;
    if let Some(comparison) = &args.compare {
        validate_id(comparison)?;
        if comparison == &args.result {
            return Err("primary and comparison result IDs must be distinct");
        }
    }
    if args.warmup_loads > MAX_WARMUP_LOADS {
        return Err("warmup-loads must be between 0 and 10");
    }
    if !(1..=MAX_MEASURED_LOADS).contains(&args.samples) {
        return Err("samples must be between 1 and 100");
    }
    Ok(())
}

fn measure_receipt(
    store: &ResearchStore,
    result_id: &str,
    warmup_loads: usize,
    samples: usize,
) -> Result<(ReportModel, ReceiptProfile), Box<dyn std::error::Error>> {
    for _ in 0..warmup_loads {
        let _ = ReportModel::load(store, result_id)?;
    }

    let mut model = None;
    let mut measured = Vec::with_capacity(samples);
    for _ in 0..samples {
        let (loaded, sample) = ReportModel::load_with_profile(store, result_id)?;
        if measured
            .first()
            .is_some_and(|first| !same_shape(*first, sample))
        {
            return Err("selected receipt shape changed between measured loads".into());
        }
        model = Some(loaded);
        measured.push(sample);
    }
    let profile = summarize_receipt(result_id, measured)?;
    Ok((model.expect("at least one sample is required"), profile))
}

fn profile(args: Args) -> Result<ProfileDocument, Box<dyn std::error::Error>> {
    validate_args(&args)?;

    let store_started = Instant::now();
    let store = ResearchStore::open(&args.store)?;
    let store_open_nanos = elapsed_nanos(store_started);

    let (primary_model, primary) =
        measure_receipt(&store, &args.result, args.warmup_loads, args.samples)?;

    let (comparison, comparison_compatibility_nanos) = match args.compare.as_deref() {
        Some(id) => {
            let (comparison_model, comparison) =
                measure_receipt(&store, id, args.warmup_loads, args.samples)?;
            let compatibility_started = Instant::now();
            primary_model
                .compare(&comparison_model)
                .map_err(|_| "primary and comparison receipts are not viewer-compatible")?;
            (Some(comparison), Some(elapsed_nanos(compatibility_started)))
        }
        None => (None, None),
    };

    Ok(ProfileDocument {
        schema_version: 1,
        measurement: "exact retained result receipt; read-only model load",
        warmup_loads_per_receipt: args.warmup_loads,
        measured_loads_per_receipt: args.samples,
        store_open_nanos,
        primary,
        comparison,
        comparison_compatibility_nanos,
        cache_note: "Sequential samples; cache state is uncontrolled. The first recorded sample is not guaranteed to be a cold-disk read. For comparisons, primary loads occur before comparison loads and may warm shared input artifacts. Timings are local observations, not a production SLA.",
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let document = profile(Args::parse())?;
    serde_json::to_writer_pretty(std::io::stdout().lock(), &document)?;
    println!();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_research::{Artifact, ArtifactKind, Experiment};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    fn args() -> Args {
        Args {
            store: PathBuf::from("existing-store"),
            result: "a".repeat(64),
            compare: None,
            warmup_loads: 0,
            samples: 1,
        }
    }

    fn report_output(total_pnl: &str) -> Value {
        json!({
            "overall": {
                "total_pnl": total_pnl,
                "sharpe": "0", "sortino": "0", "calmar": "0",
                "max_drawdown": "0", "win_rate": "1", "profit_factor": "1",
                "turnover": "1", "trade_count": 1
            },
            "equity_curve": [
                ["2026-01-01T00:00:00Z", "100"],
                ["2026-01-01T00:01:00Z", "101"]
            ],
            "trades": [{
                "filled_at": "2026-01-01T00:01:00Z", "symbol": "BTCUSDT",
                "venue": "Binance", "side": "Buy", "price": "100",
                "quantity": "0.01", "fee": "0.001", "fee_currency": "BNB"
            }]
        })
    }

    fn retained_result(
        store: &ResearchStore,
        strategy_name: &str,
        dataset_name: &str,
        output: Value,
    ) -> String {
        let retain = |kind, name: &str| {
            store
                .put(
                    &Artifact::new(kind, name, "1", BTreeMap::new(), name.as_bytes().to_vec())
                        .unwrap(),
                )
                .unwrap()
        };
        let experiment = Experiment::new(
            retain(ArtifactKind::Strategy, strategy_name),
            retain(ArtifactKind::Dataset, dataset_name),
            retain(ArtifactKind::Hypothesis, "report-profile"),
            retain(ArtifactKind::Configuration, "fee-model"),
            "profile-test-runtime-v1",
            17,
        )
        .unwrap();
        store
            .run(&experiment, |_| Ok(serde_json::to_vec(&output).unwrap()))
            .unwrap()
    }

    #[test]
    fn profiles_real_immutable_primary_and_comparison_receipts_read_only() {
        let root = std::env::temp_dir().join(format!(
            "apexes-report-profile-store-{}",
            uuid::Uuid::new_v4()
        ));
        let store = ResearchStore::new(&root).unwrap();
        let primary = retained_result(
            &store,
            "profile-primary",
            "shared-dataset",
            report_output("1"),
        );
        let comparison = retained_result(
            &store,
            "profile-comparison",
            "shared-dataset",
            report_output("2"),
        );
        let artifact_count = std::fs::read_dir(&root).unwrap().count();
        let result = profile(Args {
            store: root.clone(),
            result: primary.clone(),
            compare: Some(comparison.clone()),
            warmup_loads: 0,
            samples: 2,
        })
        .unwrap();
        assert_eq!(result.primary.result_id, primary);
        assert_eq!(result.comparison.as_ref().unwrap().result_id, comparison);
        assert_eq!(result.primary.samples.len(), 2);
        assert_eq!(result.comparison.as_ref().unwrap().samples.len(), 2);
        assert_eq!(
            result.primary.output_bytes,
            store
                .inspect_result(&result.primary.result_id)
                .unwrap()
                .output()
                .len()
        );
        assert!(result.comparison_compatibility_nanos.is_some());
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), artifact_count);

        let incompatible = retained_result(
            &store,
            "profile-other-dataset",
            "different-dataset",
            report_output("3"),
        );
        assert!(
            profile(Args {
                store: root.clone(),
                result: result.primary.result_id.clone(),
                compare: Some(incompatible),
                warmup_loads: 0,
                samples: 1,
            })
            .is_err()
        );

        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn exact_digest_admission_is_lowercase_and_fixed_width() {
        assert!(validate_id(&"a".repeat(64)).is_ok());
        assert!(validate_id(&"0".repeat(64)).is_ok());
        assert!(validate_id(&"A".repeat(64)).is_err());
        assert!(validate_id(&"g".repeat(64)).is_err());
        assert!(validate_id(&"a".repeat(63)).is_err());
        assert!(validate_id(&format!("{}x", "a".repeat(64))).is_err());
    }

    #[test]
    fn distribution_uses_bounded_nearest_rank_percentiles() {
        let one = distribution([17]).unwrap();
        assert_eq!(
            (one.min_nanos, one.p50_nanos, one.p95_nanos, one.max_nanos),
            (17, 17, 17, 17)
        );
        let seven = distribution([70, 10, 60, 20, 50, 30, 40]).unwrap();
        assert_eq!(
            (
                seven.min_nanos,
                seven.p50_nanos,
                seven.p95_nanos,
                seven.max_nanos
            ),
            (10, 40, 70, 70)
        );
        let empty: Vec<u64> = Vec::new();
        assert!(distribution(empty).is_err());
    }

    #[test]
    fn profiling_limits_are_bounded_and_zero_warmups_are_supported() {
        let base = args();
        assert!(validate_args(&base).is_ok());
        assert!(
            validate_args(&Args {
                warmup_loads: 10,
                ..base.clone()
            })
            .is_ok()
        );
        assert!(
            validate_args(&Args {
                samples: 100,
                ..base.clone()
            })
            .is_ok()
        );
        assert!(
            validate_args(&Args {
                warmup_loads: 11,
                ..base.clone()
            })
            .is_err()
        );
        assert!(
            validate_args(&Args {
                samples: 0,
                ..base.clone()
            })
            .is_err()
        );
        assert!(
            validate_args(&Args {
                samples: 101,
                ..base.clone()
            })
            .is_err()
        );
    }

    #[test]
    fn primary_and_comparison_selection_must_be_distinct() {
        let base = args();
        assert!(
            validate_args(&Args {
                compare: Some("b".repeat(64)),
                ..base.clone()
            })
            .is_ok()
        );
        assert!(
            validate_args(&Args {
                compare: Some("a".repeat(64)),
                ..base
            })
            .is_err()
        );
    }

    #[test]
    fn refuses_missing_store_without_creating_it() {
        let missing = std::env::temp_dir().join(format!(
            "apexes-report-profile-missing-{}",
            uuid::Uuid::new_v4()
        ));
        assert!(!missing.exists());
        let result = profile(Args {
            store: missing.clone(),
            ..args()
        });
        assert!(result.is_err());
        assert!(!missing.exists());
    }

    #[test]
    fn shape_guard_detects_receipt_mutation_between_samples() {
        let baseline = ReportLoadProfile {
            receipt_verification_nanos: 1,
            output_decode_nanos: 2,
            validation_projection_nanos: 3,
            total_nanos: 6,
            output_bytes: 100,
            equity_samples: 10,
            fill_rows: 20,
        };
        assert!(same_shape(baseline, baseline));
        assert!(!same_shape(
            baseline,
            ReportLoadProfile {
                output_bytes: 101,
                ..baseline
            }
        ));
        assert!(!same_shape(
            baseline,
            ReportLoadProfile {
                equity_samples: 11,
                ..baseline
            }
        ));
        assert!(!same_shape(
            baseline,
            ReportLoadProfile {
                fill_rows: 21,
                ..baseline
            }
        ));
    }
}
