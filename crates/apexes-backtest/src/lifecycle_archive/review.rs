//! Aggregate final local associations without inventing earlier callback history.
use super::{LifecycleArchive, MAX_BYTES, invalid};
use crate::BacktestReport;
use apexes_core::ApexesError;
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod intent;
pub use intent::{
    IntentRow, IntentWindowReview, MAX_INTENT_WINDOW, WindowFillCounts, review_intent_window,
};

/// Counts of final identity records, not submitted or completed orders.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct IdentityCounts {
    pub known: usize,
    pub unavailable: usize,
}

/// Mutually exclusive report-fill classifications. Child records take
/// precedence over direct records, including a recorded unknown child.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct FillCounts {
    pub direct_known_intent: usize,
    pub direct_unavailable_intent: usize,
    pub child_known_intent: usize,
    pub child_unavailable_intent: usize,
    pub child_unavailable_owner: usize,
    pub unrecorded_order: usize,
}

impl FillCounts {
    fn count(&self) -> usize {
        self.direct_known_intent
            + self.direct_unavailable_intent
            + self.child_known_intent
            + self.child_unavailable_intent
            + self.child_unavailable_owner
            + self.unrecorded_order
    }
}

/// Parent progress is independent of final intent attribution. Missing
/// progress does not imply a zero quantity.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct ProgressCounts {
    pub available: usize,
    pub recorded_unavailable: usize,
    pub unrecorded: usize,
    pub ambiguous: usize,
}

/// A bounded, inspection-only summary of exact selected archive and report bytes.
/// No row-level IDs or confidential financial amounts are echoed.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct LifecycleReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub namespace: Uuid,
    pub report_file_sha256: String,
    pub archive_file_sha256: String,
    pub canonical_report_sha256: String,
    pub last_intent_ordinal: u64,
    pub direct_records: IdentityCounts,
    pub parent_records: IdentityCounts,
    pub child_owner_records: IdentityCounts,
    pub parent_progress: ProgressCounts,
    pub report_fills: usize,
    pub locally_notified_fill_ids: usize,
    pub fill_associations: FillCounts,
    pub final_local_state_only: bool,
    pub callback_history_verified: bool,
    pub durable_callback_delivery_verified: bool,
    pub independent_provenance_verified: bool,
    pub recovery_authorized: bool,
    pub deployment_authorized: bool,
}

fn select(bytes: &[u8], expected: &str) -> Result<String, ApexesError> {
    if bytes.is_empty()
        || bytes.len() as u64 > MAX_BYTES
        || expected.len() != 64
        || !expected
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid("invalid review input size or selection"));
    }
    let actual = format!("{:x}", Sha256::digest(bytes));
    if actual != expected {
        return Err(invalid("selected file digest mismatch"));
    }
    Ok(actual)
}

fn identity_counts<T>(rows: &[(Uuid, Option<T>)]) -> IdentityCounts {
    let known = rows.iter().filter(|(_, id)| id.is_some()).count();
    IdentityCounts {
        known,
        unavailable: rows.len() - known,
    }
}

fn summarize(
    archive: &LifecycleArchive,
    report: &BacktestReport,
) -> Result<(FillCounts, ProgressCounts), ApexesError> {
    let evidence = &archive.payload.evidence;
    let mut fills = FillCounts::default();
    for fill in &report.trades {
        let order = fill.order_id.0;
        match evidence.children.binary_search_by_key(&order, |row| row.0) {
            Ok(index) => match evidence.children[index].1 {
                None => fills.child_unavailable_owner += 1,
                Some(parent) => {
                    let index = evidence
                        .parents
                        .binary_search_by_key(&parent, |row| row.0)
                        .map_err(|_| invalid("missing selected parent"))?;
                    if evidence.parents[index].1.is_some() {
                        fills.child_known_intent += 1;
                    } else {
                        fills.child_unavailable_intent += 1;
                    }
                }
            },
            Err(_) => match evidence.orders.binary_search_by_key(&order, |row| row.0) {
                Ok(index) if evidence.orders[index].1.is_some() => fills.direct_known_intent += 1,
                Ok(_) => fills.direct_unavailable_intent += 1,
                Err(_) => fills.unrecorded_order += 1,
            },
        }
    }
    if fills.count() != report.trades.len() {
        return Err(invalid("fill classification mismatch"));
    }
    let mut progress = ProgressCounts::default();
    for (parent, _) in &evidence.parents {
        if evidence.ambiguous_parents.binary_search(parent).is_ok() {
            progress.ambiguous += 1;
            continue;
        }
        match evidence
            .parent_executed
            .binary_search_by_key(parent, |row| row.0)
        {
            Ok(index) if evidence.parent_executed[index].1.is_some() => progress.available += 1,
            Ok(_) => progress.recorded_unavailable += 1,
            Err(_) => progress.unrecorded += 1,
        }
    }
    Ok((fills, progress))
}

/// Independently select both exact file digests, then apply the existing
/// canonical report/archive verification before classifying final state.
/// This does not execute a strategy or reconstruct its callback history.
pub fn review_selected(
    report_bytes: &[u8],
    report_sha256: &str,
    archive_bytes: &[u8],
    archive_sha256: &str,
) -> Result<LifecycleReview, ApexesError> {
    let report_file_sha256 = select(report_bytes, report_sha256)?;
    let archive_file_sha256 = select(archive_bytes, archive_sha256)?;
    let report: BacktestReport = serde_json::from_slice(report_bytes)
        .map_err(|_| invalid("invalid selected report JSON"))?;
    let archive = LifecycleArchive::from_verified_bytes(archive_bytes, &report)?;
    let (fill_associations, parent_progress) = summarize(&archive, &report)?;
    let evidence = &archive.payload.evidence;
    Ok(LifecycleReview {
        schema_version: 1,
        kind: "completed_replay_lifecycle_review",
        namespace: archive.payload.namespace,
        report_file_sha256,
        archive_file_sha256,
        canonical_report_sha256: archive.payload.report_sha256.clone(),
        last_intent_ordinal: evidence.last_intent,
        direct_records: identity_counts(&evidence.orders),
        parent_records: identity_counts(&evidence.parents),
        child_owner_records: identity_counts(&evidence.children),
        parent_progress,
        report_fills: report.trades.len(),
        locally_notified_fill_ids: evidence.seen_fills.len(),
        fill_associations,
        final_local_state_only: true,
        callback_history_verified: false,
        durable_callback_delivery_verified: false,
        independent_provenance_verified: false,
        recovery_authorized: false,
        deployment_authorized: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle_archive::{Envelope, Evidence, Payload, SCHEMA, digest, tests::fixture};
    use crate::replay_identity::canonical_report_sha256;
    use apexes_core::{FillId, OrderId};
    use rust_decimal::Decimal;

    fn sha(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn wire(report: &BacktestReport, evidence: Evidence) -> (Vec<u8>, Vec<u8>) {
        let payload = Payload {
            schema_version: SCHEMA,
            namespace: report.replay_identity.unwrap().namespace,
            report_sha256: canonical_report_sha256(report).unwrap(),
            evidence,
        };
        let envelope = Envelope {
            sha256: digest(&payload).unwrap(),
            payload,
        };
        (
            serde_json::to_vec_pretty(report).unwrap(),
            serde_json::to_vec(&envelope).unwrap(),
        )
    }

    fn review(report: &[u8], archive: &[u8]) -> Result<LifecycleReview, ApexesError> {
        review_selected(report, &sha(report), archive, &sha(archive))
    }

    #[test]
    fn selected_fixture_receipt_is_reproducible_and_limited() {
        let (report, evidence) = fixture();
        let (report, archive) = wire(&report, evidence);
        let result = review(&report, &archive).unwrap();
        assert_eq!(result, review(&report, &archive).unwrap());
        assert_eq!(result.report_file_sha256, sha(&report));
        assert_eq!(result.archive_file_sha256, sha(&archive));
        assert_eq!(result.namespace, Uuid::from_u128(9));
        assert_eq!(result.report_fills, 1);
        assert_eq!(result.locally_notified_fill_ids, 1);
        assert_eq!(result.last_intent_ordinal, 2);
        assert_eq!(result.fill_associations.child_known_intent, 1);
        assert_eq!(result.parent_progress.available, 1);
        let json = serde_json::to_value(&result).unwrap();
        assert_eq!(json["final_local_state_only"], true);
        for key in [
            "callback_history_verified",
            "durable_callback_delivery_verified",
            "independent_provenance_verified",
            "recovery_authorized",
            "deployment_authorized",
        ] {
            assert_eq!(json[key], false);
        }
        let text = serde_json::to_string(&result).unwrap();
        assert!(!text.contains("BTCUSDT"));
        for id in 1..=4 {
            assert!(!text.contains(&Uuid::from_u128(id).to_string()));
        }
    }

    #[test]
    fn all_fill_categories_and_parent_progress_remain_distinct() {
        let (mut report, mut evidence) = fixture();
        let id = Uuid::from_u128;
        // Six orders with seven executions, including a direct/child
        // collision whose recorded unknown child takes precedence.
        evidence.orders = vec![(id(10), Some(1)), (id(11), None), (id(14), None)];
        evidence.parents = vec![
            (id(20), Some(2)),
            (id(21), None),
            (id(22), Some(2)),
            (id(23), Some(1)),
        ];
        evidence.children = vec![
            (id(12), Some(id(20))),
            (id(13), Some(id(21))),
            (id(14), None),
        ];
        evidence.ambiguous_parents = vec![id(22)];
        evidence.parent_executed = vec![
            (id(20), Some(Decimal::TWO)),
            (id(21), Some(Decimal::ONE)),
            (id(22), None),
        ];
        let template = report.trades[0].clone();
        report.trades = [10, 11, 12, 12, 13, 14, 15]
            .into_iter()
            .enumerate()
            .map(|(index, order)| {
                let mut fill = template.clone();
                fill.id = FillId(id(100 + index as u128));
                fill.order_id = OrderId(id(order));
                fill
            })
            .collect();
        evidence.seen_fills = report.trades.iter().map(|fill| fill.id.0).collect();
        let (report, archive) = wire(&report, evidence);
        let result = review(&report, &archive).unwrap();
        assert_eq!(
            result.fill_associations,
            FillCounts {
                direct_known_intent: 1,
                direct_unavailable_intent: 1,
                child_known_intent: 2,
                child_unavailable_intent: 1,
                child_unavailable_owner: 1,
                unrecorded_order: 1,
            }
        );
        assert_eq!(result.report_fills, 7);
        assert_eq!(result.locally_notified_fill_ids, 7);
        assert_eq!(
            result.direct_records,
            IdentityCounts {
                known: 1,
                unavailable: 2
            }
        );
        assert_eq!(
            result.parent_records,
            IdentityCounts {
                known: 3,
                unavailable: 1
            }
        );
        assert_eq!(
            result.child_owner_records,
            IdentityCounts {
                known: 2,
                unavailable: 1
            }
        );
        assert_eq!(
            result.parent_progress,
            ProgressCounts {
                available: 2,
                recorded_unavailable: 0,
                unrecorded: 1,
                ambiguous: 1,
            }
        );
    }

    #[test]
    fn checked_parent_quantity_overflow_remains_recorded_unavailable() {
        let (mut report, mut evidence) = fixture();
        report.trades[0].quantity = Decimal::MAX;
        let mut extra = report.trades[0].clone();
        extra.id = FillId(Uuid::from_u128(5));
        extra.quantity = Decimal::ONE;
        report.trades.push(extra);
        evidence.seen_fills.push(Uuid::from_u128(5));
        evidence.parent_executed[0].1 = None;
        let (report, archive) = wire(&report, evidence);
        let result = review(&report, &archive).unwrap();
        assert_eq!(result.parent_progress.recorded_unavailable, 1);
        assert_eq!(result.parent_progress.available, 0);
        assert_eq!(result.fill_associations.child_known_intent, 2);
    }

    #[test]
    fn zero_fills_and_unrecorded_parent_progress_do_not_imply_zero_execution() {
        let (mut report, mut evidence) = fixture();
        report.trades.clear();
        evidence.seen_fills.clear();
        evidence.parent_executed.clear();
        let (report, archive) = wire(&report, evidence);
        let result = review(&report, &archive).unwrap();
        assert_eq!(result.report_fills, 0);
        assert_eq!(result.fill_associations, FillCounts::default());
        assert_eq!(result.parent_progress.unrecorded, 1);
    }

    #[test]
    fn exact_byte_selections_are_required_even_for_equivalent_json() {
        let (report, evidence) = fixture();
        let (raw, archive) = wire(&report, evidence);
        let compact = serde_json::to_vec(&report).unwrap();
        assert_ne!(raw, compact);
        assert!(review_selected(&compact, &sha(&raw), &archive, &sha(&archive)).is_err());
        let mut changed = archive.clone();
        changed.push(b' ');
        assert!(review_selected(&raw, &sha(&raw), &changed, &sha(&archive)).is_err());
        assert!(review(&compact, &changed).is_ok());
        for bad in ["", "ABC", &"A".repeat(64), &"0".repeat(64)] {
            assert!(review_selected(&raw, bad, &archive, &sha(&archive)).is_err());
        }
    }

    #[test]
    fn reselected_bytes_do_not_bypass_existing_archive_validation() {
        let (report, evidence) = fixture();
        for changed in [
            Evidence {
                seen_fills: vec![],
                ..evidence.clone()
            },
            Evidence {
                parent_executed: vec![],
                ..evidence.clone()
            },
            Evidence {
                last_intent: 0,
                ..evidence.clone()
            },
            Evidence {
                children: vec![(Uuid::from_u128(3), Some(Uuid::nil()))],
                ..evidence.clone()
            },
        ] {
            let (report, archive) = wire(&report, changed);
            assert!(review(&report, &archive).is_err());
        }
        let (raw, archive) = wire(&report, evidence);
        let mut changed = report;
        changed.replay_identity = None;
        assert!(review(&serde_json::to_vec(&changed).unwrap(), &archive).is_err());
        let mut changed: serde_json::Value = serde_json::from_slice(&archive).unwrap();
        changed["sha256"] = serde_json::json!("0".repeat(64));
        assert!(review(&raw, &serde_json::to_vec(&changed).unwrap()).is_err());
        assert!(review(&raw, &archive[..archive.len() - 1]).is_err());
        assert!(review(b"", &archive).is_err());
    }
}
