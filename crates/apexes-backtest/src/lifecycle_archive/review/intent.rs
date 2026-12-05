//! Bounded ordinal-window inspection of completed replay final associations.
use super::{ProgressCounts, select};
use crate::{
    BacktestReport,
    lifecycle_archive::{LifecycleArchive, invalid},
};
use apexes_core::ApexesError;
use serde::Serialize;
use std::collections::BTreeSet;
use uuid::Uuid;

pub const MAX_INTENT_WINDOW: u64 = 128;

/// Final identity records and report executions for an explicitly selected
/// ordinal. Zero observations are not evidence of an unsubmitted intent.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct IntentRow {
    pub ordinal: u64,
    pub direct_order_records: usize,
    pub parent_records: usize,
    pub child_order_records: usize,
    pub direct_filled_orders: usize,
    pub child_filled_orders: usize,
    pub direct_fills: usize,
    pub child_fills: usize,
    pub parent_progress: ProgressCounts,
}

impl IntentRow {
    pub fn has_record(&self) -> bool {
        self.direct_order_records != 0 || self.parent_records != 0
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct WindowFillCounts {
    pub selected_direct: usize,
    pub selected_child: usize,
    pub outside_window_known_intent: usize,
    pub direct_unavailable_intent: usize,
    pub child_unavailable_intent: usize,
    pub child_unavailable_owner: usize,
    pub unrecorded_order: usize,
}

impl WindowFillCounts {
    pub fn total(&self) -> usize {
        self.selected_direct
            + self.selected_child
            + self.outside_window_known_intent
            + self.direct_unavailable_intent
            + self.child_unavailable_intent
            + self.child_unavailable_owner
            + self.unrecorded_order
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct IntentWindowReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub namespace: Uuid,
    pub report_file_sha256: String,
    pub archive_file_sha256: String,
    pub canonical_report_sha256: String,
    pub last_intent_ordinal: u64,
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub ordinals_with_final_records: usize,
    pub ordinals_without_final_records: usize,
    pub rows: Vec<IntentRow>,
    pub report_fills: usize,
    pub fill_coverage: WindowFillCounts,
    pub final_local_state_only: bool,
    pub callback_history_verified: bool,
    pub submission_history_verified: bool,
    pub durable_callback_delivery_verified: bool,
    pub independent_provenance_verified: bool,
    pub recovery_authorized: bool,
    pub deployment_authorized: bool,
}

fn window_len(first: u64, last: u64, available: u64) -> Result<usize, ApexesError> {
    if first == 0 || last < first || last > available || last - first >= MAX_INTENT_WINDOW {
        return Err(invalid("invalid selected ordinal window"));
    }
    Ok((last - first + 1) as usize)
}

fn row_at(rows: &mut [IntentRow], first: u64, ordinal: Option<u64>) -> Option<&mut IntentRow> {
    let index = usize::try_from(ordinal?.checked_sub(first)?).ok()?;
    rows.get_mut(index)
}

fn lookup<T: Copy>(rows: &[(Uuid, Option<T>)], id: Uuid) -> Option<Option<T>> {
    rows.binary_search_by_key(&id, |row| row.0)
        .ok()
        .map(|index| rows[index].1)
}

fn inspect(
    archive: &LifecycleArchive,
    report: &BacktestReport,
    first: u64,
    last: u64,
) -> Result<(Vec<IntentRow>, WindowFillCounts), ApexesError> {
    let e = &archive.payload.evidence;
    let len = window_len(first, last, e.last_intent)?;
    let mut rows: Vec<_> = (0..len)
        .map(|i| IntentRow {
            ordinal: first + i as u64,
            ..Default::default()
        })
        .collect();
    for (_, ordinal) in &e.orders {
        if let Some(row) = row_at(&mut rows, first, *ordinal) {
            row.direct_order_records += 1;
        }
    }
    for (id, ordinal) in &e.parents {
        if let Some(row) = row_at(&mut rows, first, *ordinal) {
            row.parent_records += 1;
            if e.ambiguous_parents.binary_search(id).is_ok() {
                row.parent_progress.ambiguous += 1;
            } else {
                match lookup(&e.parent_executed, *id) {
                    Some(Some(_)) => row.parent_progress.available += 1,
                    Some(None) => row.parent_progress.recorded_unavailable += 1,
                    None => row.parent_progress.unrecorded += 1,
                }
            }
        }
    }
    for (_, parent) in &e.children {
        if let Some(parent) = parent {
            let ordinal = lookup(&e.parents, *parent).ok_or_else(|| invalid("missing parent"))?;
            if let Some(row) = row_at(&mut rows, first, ordinal) {
                row.child_order_records += 1;
            }
        }
    }

    // Track only selected filled identities. An order with multiple report
    // executions contributes once to filled-order counts, once per fill
    // to execution counts. Child rows always take precedence.
    let mut filled_orders = BTreeSet::new();
    let mut coverage = WindowFillCounts::default();
    for fill in &report.trades {
        let id = fill.order_id.0;
        let (ordinal, child) = match lookup(&e.children, id) {
            Some(None) => {
                coverage.child_unavailable_owner += 1;
                continue;
            }
            Some(Some(parent)) => match lookup(&e.parents, parent) {
                Some(Some(ordinal)) => (ordinal, true),
                Some(None) => {
                    coverage.child_unavailable_intent += 1;
                    continue;
                }
                None => return Err(invalid("missing parent")),
            },
            None => match lookup(&e.orders, id) {
                Some(Some(ordinal)) => (ordinal, false),
                Some(None) => {
                    coverage.direct_unavailable_intent += 1;
                    continue;
                }
                None => {
                    coverage.unrecorded_order += 1;
                    continue;
                }
            },
        };
        let Some(row) = row_at(&mut rows, first, Some(ordinal)) else {
            coverage.outside_window_known_intent += 1;
            continue;
        };
        let first_fill = usize::from(filled_orders.insert(id));
        if child {
            row.child_fills += 1;
            row.child_filled_orders += first_fill;
            coverage.selected_child += 1;
        } else {
            row.direct_fills += 1;
            row.direct_filled_orders += first_fill;
            coverage.selected_direct += 1;
        }
    }
    if coverage.total() != report.trades.len()
        || rows.iter().any(|r| {
            r.direct_filled_orders > r.direct_order_records
                || r.child_filled_orders > r.child_order_records
                || r.parent_progress.available
                    + r.parent_progress.recorded_unavailable
                    + r.parent_progress.unrecorded
                    + r.parent_progress.ambiguous
                    != r.parent_records
        })
    {
        return Err(invalid("inconsistent selected window summary"));
    }
    Ok((rows, coverage))
}

/// Select two exact files and a bounded inclusive ordinal window.
/// No local IDs, quantities or financial amounts are returned.
pub fn review_intent_window(
    report_bytes: &[u8],
    report_sha256: &str,
    archive_bytes: &[u8],
    archive_sha256: &str,
    first: u64,
    last: u64,
) -> Result<IntentWindowReview, ApexesError> {
    // Refuse a malformed window even before decoding selected bytes.
    window_len(first, last, u64::MAX)?;
    let report_file_sha256 = select(report_bytes, report_sha256)?;
    let archive_file_sha256 = select(archive_bytes, archive_sha256)?;
    let report: BacktestReport = serde_json::from_slice(report_bytes)
        .map_err(|_| invalid("invalid selected report JSON"))?;
    let archive = LifecycleArchive::from_verified_bytes(archive_bytes, &report)?;
    let (rows, fill_coverage) = inspect(&archive, &report, first, last)?;
    let ordinals_with_final_records = rows.iter().filter(|r| r.has_record()).count();
    Ok(IntentWindowReview {
        schema_version: 1,
        kind: "completed_replay_intent_window_review",
        namespace: archive.payload.namespace,
        report_file_sha256,
        archive_file_sha256,
        canonical_report_sha256: archive.payload.report_sha256.clone(),
        last_intent_ordinal: archive.payload.evidence.last_intent,
        first_ordinal: first,
        last_ordinal: last,
        ordinals_with_final_records,
        ordinals_without_final_records: rows.len() - ordinals_with_final_records,
        rows,
        report_fills: report.trades.len(),
        fill_coverage,
        final_local_state_only: true,
        callback_history_verified: false,
        submission_history_verified: false,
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
    use sha2::{Digest, Sha256};

    fn sha(raw: &[u8]) -> String {
        format!("{:x}", Sha256::digest(raw))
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
            serde_json::to_vec(report).unwrap(),
            serde_json::to_vec(&envelope).unwrap(),
        )
    }

    fn review(
        raw: &[u8],
        archive: &[u8],
        first: u64,
        last: u64,
    ) -> Result<IntentWindowReview, ApexesError> {
        review_intent_window(raw, &sha(raw), archive, &sha(archive), first, last)
    }

    #[test]
    fn fixture_distinguishes_recorded_order_from_observed_fill() {
        let (report, evidence) = fixture();
        let (raw, archive) = wire(&report, evidence);
        let r = review(&raw, &archive, 1, 2).unwrap();
        assert_eq!(
            r.rows[0],
            IntentRow {
                ordinal: 1,
                direct_order_records: 1,
                ..Default::default()
            }
        );
        assert_eq!(
            r.rows[1],
            IntentRow {
                ordinal: 2,
                parent_records: 1,
                child_order_records: 1,
                child_fills: 1,
                child_filled_orders: 1,
                parent_progress: ProgressCounts {
                    available: 1,
                    ..Default::default()
                },
                ..Default::default()
            }
        );
        assert_eq!(r.ordinals_with_final_records, 2);
        assert_eq!(r.fill_coverage.selected_child, 1);
        assert_eq!(r.fill_coverage.total(), r.report_fills);
        let narrower = review(&raw, &archive, 1, 1).unwrap();
        assert_eq!(narrower.fill_coverage.outside_window_known_intent, 1);
        assert_eq!(narrower.fill_coverage.selected_child, 0);
        assert_eq!(narrower.rows, &r.rows[..1]);
        assert_eq!(r, review(&raw, &archive, 1, 2).unwrap());
    }

    #[test]
    fn all_fill_association_categories_and_repeated_fills_reconcile() {
        let (mut report, mut e) = fixture();
        let id = Uuid::from_u128;
        e.last_intent = 5;
        e.orders = vec![
            (id(10), Some(1)),
            (id(11), None),
            (id(14), None),
            (id(16), Some(2)),
            (id(17), Some(4)),
        ];
        e.parents = vec![
            (id(20), Some(2)),
            (id(21), None),
            (id(22), Some(2)),
            (id(23), Some(1)),
        ];
        e.children = vec![
            (id(12), Some(id(20))),
            (id(13), Some(id(21))),
            (id(14), None),
            (id(18), Some(id(20))),
        ];
        e.ambiguous_parents = vec![id(22)];
        e.parent_executed = vec![
            (id(20), Some(Decimal::TWO)),
            (id(21), Some(Decimal::ONE)),
            (id(22), None),
        ];
        let template = report.trades[0].clone();
        report.trades = [10, 10, 11, 12, 12, 13, 14, 15, 17]
            .into_iter()
            .enumerate()
            .map(|(index, order)| {
                let mut fill = template.clone();
                fill.id = FillId(id(100 + index as u128));
                fill.order_id = OrderId(id(order));
                fill
            })
            .collect();
        e.seen_fills = report.trades.iter().map(|f| f.id.0).collect();
        let (raw, archive) = wire(&report, e);
        let r = review(&raw, &archive, 1, 3).unwrap();
        assert_eq!(r.rows[0].direct_fills, 2);
        assert_eq!(r.rows[0].direct_filled_orders, 1);
        assert_eq!(r.rows[0].parent_progress.unrecorded, 1);
        assert_eq!(r.rows[1].direct_order_records, 1);
        assert_eq!(r.rows[1].direct_filled_orders, 0);
        assert_eq!(r.rows[1].child_order_records, 2);
        assert_eq!(r.rows[1].child_filled_orders, 1);
        assert_eq!(r.rows[1].child_fills, 2);
        assert_eq!(r.rows[1].parent_progress.available, 1);
        assert_eq!(r.rows[1].parent_progress.ambiguous, 1);
        assert_eq!(
            r.rows[2],
            IntentRow {
                ordinal: 3,
                ..Default::default()
            }
        );
        assert_eq!(r.ordinals_without_final_records, 1);
        assert_eq!(
            r.fill_coverage,
            WindowFillCounts {
                selected_direct: 2,
                selected_child: 2,
                outside_window_known_intent: 1,
                direct_unavailable_intent: 1,
                child_unavailable_intent: 1,
                child_unavailable_owner: 1,
                unrecorded_order: 1,
            }
        );
        assert_eq!(r.fill_coverage.total(), 9);
        let all = review(&raw, &archive, 1, 5).unwrap();
        assert_eq!(all.fill_coverage.outside_window_known_intent, 0);
        assert_eq!(all.fill_coverage.selected_direct, 3);
        assert_eq!(all.ordinals_without_final_records, 2);
    }

    #[test]
    fn parent_overflow_is_unavailable_without_losing_fill_attribution() {
        let (mut report, mut e) = fixture();
        report.trades[0].quantity = Decimal::MAX;
        let mut extra = report.trades[0].clone();
        extra.id = FillId(Uuid::from_u128(5));
        report.trades.push(extra);
        e.seen_fills.push(Uuid::from_u128(5));
        e.parent_executed[0].1 = None;
        let (raw, archive) = wire(&report, e);
        let r = review(&raw, &archive, 2, 2).unwrap();
        assert_eq!(r.rows[0].parent_progress.recorded_unavailable, 1);
        assert_eq!(r.rows[0].child_fills, 2);
        assert_eq!(r.rows[0].child_filled_orders, 1);
    }

    #[test]
    fn absent_records_and_empty_report_remain_distinct() {
        let (mut report, mut e) = fixture();
        report.trades.clear();
        e.seen_fills.clear();
        e.parent_executed.clear();
        e.last_intent = 3;
        let (raw, archive) = wire(&report, e);
        let r = review(&raw, &archive, 2, 3).unwrap();
        assert_eq!(r.rows[0].parent_progress.unrecorded, 1);
        assert!(r.rows[0].has_record());
        assert!(!r.rows[1].has_record());
        assert_eq!(r.ordinals_without_final_records, 1);
        assert_eq!(r.fill_coverage, WindowFillCounts::default());
        assert_eq!(r.report_fills, 0);
        assert!(!r.submission_history_verified);
    }

    #[test]
    fn maximum_ordinal_window_never_allocates_by_last_intent() {
        let (report, mut e) = fixture();
        e.last_intent = u64::MAX;
        e.parents[0].1 = Some(u64::MAX);
        let (raw, archive) = wire(&report, e);
        let first = u64::MAX - 127;
        let r = review(&raw, &archive, first, u64::MAX).unwrap();
        assert_eq!(r.rows.len(), 128);
        assert_eq!(r.rows[0].ordinal, first);
        assert_eq!(r.rows[127].ordinal, u64::MAX);
        assert_eq!(r.rows[127].child_fills, 1);
        assert_eq!(r.ordinals_without_final_records, 127);
        assert!(review(&raw, &archive, first - 1, u64::MAX).is_err());
    }

    #[test]
    fn invalid_windows_and_independent_digest_substitutions_refuse() {
        let (report, e) = fixture();
        let (raw, archive) = wire(&report, e);
        for (first, last) in [(0, 1), (2, 1), (1, 3), (u64::MAX, u64::MAX)] {
            assert!(review(&raw, &archive, first, last).is_err());
        }
        assert!(
            review_intent_window(&raw, &sha(&archive), &archive, &sha(&archive), 1, 2).is_err()
        );
        let mut changed = archive.clone();
        changed.push(b' ');
        assert!(review_intent_window(&raw, &sha(&raw), &changed, &sha(&archive), 1, 2).is_err());
        assert!(review(&raw, &changed, 1, 2).is_ok());
    }

    #[test]
    fn reselected_invalid_final_associations_still_refuse() {
        let (report, mut e) = fixture();
        e.children[0].1 = Some(Uuid::nil());
        let (raw, archive) = wire(&report, e);
        assert!(review(&raw, &archive, 1, 2).is_err());
    }

    #[test]
    fn receipt_omits_local_identities_financial_values_and_authority() {
        let (report, e) = fixture();
        let (raw, archive) = wire(&report, e);
        let r = review(&raw, &archive, 1, 2).unwrap();
        let json = serde_json::to_value(&r).unwrap();
        for key in [
            "callback_history_verified",
            "submission_history_verified",
            "durable_callback_delivery_verified",
            "independent_provenance_verified",
            "recovery_authorized",
            "deployment_authorized",
        ] {
            assert_eq!(json[key], false);
        }
        assert_eq!(json["report_file_sha256"], sha(&raw));
        assert_eq!(json["archive_file_sha256"], sha(&archive));
        let text = serde_json::to_string(&r).unwrap();
        for id in 1..=4 {
            assert!(!text.contains(&Uuid::from_u128(id).to_string()));
        }
        for field in ["BTCUSDT", "quantity", "price", "fee", "filled_at"] {
            assert!(!text.contains(field));
        }
    }
}
