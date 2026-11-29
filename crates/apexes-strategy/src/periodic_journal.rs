//! F04.05 bounded historical row commitments. Integrity and exact
//! extension checks are not a publication or restoration authority.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub const MAX_PERIODIC_ROWS: usize = 8192;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicOrderRow {
    pub id: Uuid,
    pub intent: u64,
    pub terminal_sequence: Option<i64>,
    pub sha256: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicFillRow {
    pub id: Uuid,
    pub order_id: Uuid,
    pub delivery_sequence: i64,
    pub sha256: [u8; 32],
}

/// Exact rows from the same locked inspection as the existing v1 journal
/// digest. Preserve the original UUID sort, not execution order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicJournalRows {
    pub orders: Vec<PeriodicOrderRow>,
    pub fills: Vec<PeriodicFillRow>,
}

impl PeriodicJournalRows {
    pub fn journal_sha256(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"apexes-coherent-journal-v1\0orders\0");
        hash.update((self.orders.len() as i64).to_be_bytes());
        for row in &self.orders {
            hash.update(row.id.as_bytes());
            hash.update(row.sha256);
        }
        hash.update(b"\0fills\0");
        hash.update((self.fills.len() as i64).to_be_bytes());
        for row in &self.fills {
            hash.update(row.id.as_bytes());
            hash.update(row.sha256);
        }
        format!("{:x}", hash.finalize())
    }
}

impl crate::PeriodicExecutionPrefix {
    /// Structural integrity only: metadata is authenticated by fresh
    /// comparison with the locked database inspection, not by a hash alone.
    pub fn valid_rows(&self) -> bool {
        let rows = &self.rows;
        if self.run_scope.is_nil()
            || self.owner_sha256.len() != 64
            || !self
                .owner_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || rows.orders.len().saturating_add(rows.fills.len()) > MAX_PERIODIC_ROWS
            || self.order_count != rows.orders.len() as i64
            || self.fill_count != rows.fills.len() as i64
            || !rows.orders.windows(2).all(|w| w[0].id < w[1].id)
            || !rows.fills.windows(2).all(|w| w[0].id < w[1].id)
            || self.journal_sha256 != rows.journal_sha256()
        {
            return false;
        }
        let mut intents = HashSet::new();
        let mut terminals = HashSet::new();
        let mut deliveries = HashSet::new();
        let orders: HashMap<_, _> = rows.orders.iter().map(|r| (r.id, r)).collect();
        rows.orders.iter().all(|r| {
            !r.id.is_nil()
                && r.intent > 0
                && r.intent <= self.last_intent
                && intents.insert(r.intent)
                && r.terminal_sequence
                    .is_none_or(|n| n > 0 && terminals.insert(n))
        }) && rows.fills.iter().all(|r| {
            !r.id.is_nil()
                && r.delivery_sequence > 0
                && deliveries.insert(r.delivery_sequence)
                && orders
                    .get(&r.order_id)
                    .is_some_and(|o| o.terminal_sequence.is_some())
        }) && self.terminal_sequence == terminals.into_iter().max().unwrap_or(0)
            && self.fill_sequence == deliveries.into_iter().max().unwrap_or(0)
    }

    /// Exact containment of previously terminal rows. New rows must
    /// belong to later intents and advance the appropriate watermarks.
    pub fn extends_rows(&self, earlier: &Self) -> bool {
        if !self.valid_rows()
            || !earlier.valid_rows()
            || self.owner_sha256 != earlier.owner_sha256
            || self.run_scope != earlier.run_scope
            || self.last_intent < earlier.last_intent
            || self.fill_sequence < earlier.fill_sequence
            || self.terminal_sequence < earlier.terminal_sequence
        {
            return false;
        }
        let old = &earlier.rows;
        let new = &self.rows;
        let old_orders: HashMap<_, _> = old.orders.iter().map(|r| (r.id, r)).collect();
        let old_fills: HashMap<_, _> = old.fills.iter().map(|r| (r.id, r)).collect();
        let new_orders: HashMap<_, _> = new.orders.iter().map(|r| (r.id, r)).collect();
        let new_fills: HashMap<_, _> = new.fills.iter().map(|r| (r.id, r)).collect();
        old.orders.iter().all(|r| new_orders.get(&r.id) == Some(&r))
            && old.fills.iter().all(|r| new_fills.get(&r.id) == Some(&r))
            && new
                .orders
                .iter()
                .filter(|r| !old_orders.contains_key(&r.id))
                .all(|r| {
                    r.intent > earlier.last_intent
                        && r.terminal_sequence
                            .is_none_or(|n| n > earlier.terminal_sequence)
                })
            && new
                .fills
                .iter()
                .filter(|r| !old_fills.contains_key(&r.id))
                .all(|r| {
                    r.delivery_sequence > earlier.fill_sequence
                        && !old_orders.contains_key(&r.order_id)
                })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PeriodicExecutionPrefix;

    fn prefix(count: u64) -> PeriodicExecutionPrefix {
        let rows = PeriodicJournalRows {
            orders: (1..=count)
                .map(|n| PeriodicOrderRow {
                    id: Uuid::from_u128(u128::from(n)),
                    intent: n,
                    terminal_sequence: Some(n as i64),
                    sha256: [n as u8; 32],
                })
                .collect(),
            fills: (1..=count)
                .map(|n| PeriodicFillRow {
                    id: Uuid::from_u128(10000 + u128::from(n)),
                    order_id: Uuid::from_u128(u128::from(n)),
                    delivery_sequence: n as i64,
                    sha256: [n as u8; 32],
                })
                .collect(),
        };
        PeriodicExecutionPrefix {
            owner_sha256: "a".repeat(64),
            journal_sha256: rows.journal_sha256(),
            rows,
            run_scope: Uuid::from_u128(100),
            last_intent: count,
            terminal_sequence: count as i64,
            fill_sequence: count as i64,
            order_count: count as i64,
            fill_count: count as i64,
        }
    }

    #[test]
    fn exact_extension_refuses_missing_mutated_or_retroactive_rows() {
        let old = prefix(1);
        let next = prefix(2);
        assert!(next.extends_rows(&old));
        assert!(old.extends_rows(&old));
        assert!(!old.extends_rows(&next));
        let mut missing = next.clone();
        missing.rows.orders.remove(0);
        missing.rows.fills.remove(0);
        missing.order_count = 1;
        missing.fill_count = 1;
        missing.journal_sha256 = missing.rows.journal_sha256();
        assert!(missing.valid_rows());
        assert!(!missing.extends_rows(&old));
        let mut changed = next.clone();
        changed.rows.orders[0].sha256[0] ^= 1;
        changed.journal_sha256 = changed.rows.journal_sha256();
        assert!(changed.valid_rows());
        assert!(!changed.extends_rows(&old));
        let mut late_fill = next.clone();
        late_fill.rows.fills[1].order_id = old.rows.orders[0].id;
        assert!(late_fill.valid_rows());
        assert!(!late_fill.extends_rows(&old));
        let mut older_intent = old.clone();
        older_intent.last_intent = 2;
        assert!(!next.extends_rows(&older_intent));
        let mut duplicate = next.clone();
        duplicate.rows.orders[1].id = duplicate.rows.orders[0].id;
        duplicate.journal_sha256 = duplicate.rows.journal_sha256();
        assert!(!duplicate.valid_rows());
        let mut wrong_run = next.clone();
        wrong_run.run_scope = Uuid::from_u128(101);
        assert!(!wrong_run.extends_rows(&old));
        assert!(prefix((MAX_PERIODIC_ROWS / 2) as u64).valid_rows());
        assert!(!prefix((MAX_PERIODIC_ROWS / 2 + 1) as u64).valid_rows());
    }
}
