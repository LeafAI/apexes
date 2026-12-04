//! Bound strategy command interface for cooperating offline/OMS clients.
//! This is not an authorization or exchange dispatch service.

use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use uuid::Uuid;

use crate::OmsError;

use super::{
    AccountCapitalStore, Amounts, CapitalCommand, CapitalOutcome, ExecutionDebit,
    MAX_FILL_BATCH_SIZE, StrategyAttribution,
};

/// Every command carries the immutable strategy identity fixed at bind
/// time. Fill and terminal payloads must still come from trusted,
/// venue-authoritative account ingestion.
#[derive(Clone)]
pub struct StrategyCapitalClient {
    store: AccountCapitalStore,
    account: String,
    strategy: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrategyReservation {
    pub order: Uuid,
    pub spend_asset: String,
    pub receive_asset: String,
    pub budget: Amounts,
    pub max_received: Decimal,
}

fn append_field(target: &mut Vec<u8>, value: &[u8]) {
    target.extend_from_slice(&(value.len() as u64).to_be_bytes());
    target.extend_from_slice(value);
}

fn compare_executions(left: &ExecutionDebit, right: &ExecutionDebit) -> std::cmp::Ordering {
    left.fill_id
        .cmp(&right.fill_id)
        .then_with(|| left.spent.cmp(&right.spent))
        .then_with(|| left.received.cmp(&right.received))
        .then_with(|| left.fees.cmp(&right.fees))
}

fn canonicalize_fill_batch(
    mut executions: Vec<ExecutionDebit>,
) -> Result<Vec<ExecutionDebit>, OmsError> {
    if executions.is_empty() || executions.len() > MAX_FILL_BATCH_SIZE {
        return Err(OmsError::InvalidRow {
            reason: "invalid account capital fill batch size".into(),
        });
    }
    executions.sort_by(compare_executions);
    let mut unique: Vec<ExecutionDebit> = Vec::with_capacity(executions.len());
    for execution in executions {
        if unique.last().is_some_and(|previous| previous == &execution) {
            continue;
        }
        unique.push(execution);
    }
    Ok(unique)
}

fn fill_batch_identity(order: Uuid, executions: &[ExecutionDebit]) -> Vec<u8> {
    let mut ordered = executions.to_vec();
    ordered.sort_by(compare_executions);
    let mut identity = order.as_bytes().to_vec();
    identity.extend_from_slice(&(ordered.len() as u64).to_be_bytes());
    for execution in ordered {
        append_field(&mut identity, execution.fill_id.as_bytes());
        append_field(&mut identity, execution.spent.to_string().as_bytes());
        append_field(&mut identity, execution.received.to_string().as_bytes());
        identity.extend_from_slice(&(execution.fees.len() as u64).to_be_bytes());
        for (asset, amount) in execution.fees {
            append_field(&mut identity, asset.as_bytes());
            append_field(&mut identity, amount.to_string().as_bytes());
        }
    }
    identity
}

fn deterministic_operation_id(
    account: &str,
    strategy: &str,
    domain: &[u8],
    identity: &[u8],
) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"apexes.account-capital.operation.v1\0");
    hash.update((account.len() as u64).to_be_bytes());
    hash.update(account.as_bytes());
    hash.update((strategy.len() as u64).to_be_bytes());
    hash.update(strategy.as_bytes());
    hash.update((domain.len() as u64).to_be_bytes());
    hash.update(domain);
    hash.update((identity.len() as u64).to_be_bytes());
    hash.update(identity);
    let digest = hash.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // Mark the SHA-256-derived deterministic value as an RFC 9562
    // custom UUID (version 8), not as the SHA-1 UUIDv5 algorithm.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

impl StrategyCapitalClient {
    pub async fn bind(
        store: AccountCapitalStore,
        account: String,
        strategy: String,
    ) -> Result<Self, OmsError> {
        let client = Self {
            store,
            account,
            strategy,
        };
        client.inspect().await?;
        Ok(client)
    }

    /// Verified projection after replay, not a separate strategy database.
    pub async fn inspect(&self) -> Result<StrategyAttribution, OmsError> {
        self.store
            .verify(&self.account)
            .await?
            .strategy_attribution(&self.strategy)
            .map_err(|reason| OmsError::InvalidRow { reason })
    }

    /// Current unencumbered native balances for this strategy only.
    /// A frozen account returns an empty available map.
    pub async fn available_balances(&self) -> Result<Amounts, OmsError> {
        Ok(self.inspect().await?.available)
    }

    /// Recovered reservation owned by this strategy, including terminal
    /// state and retained fill identities. Other strategies' orders are
    /// intentionally indistinguishable from missing orders.
    pub async fn reservation(&self, order: Uuid) -> Result<Option<super::Reservation>, OmsError> {
        Ok(self.inspect().await?.orders.remove(&order))
    }

    /// Deterministic operation identity for a reservation. Reusing the
    /// same order after an uncertain commit returns the original outcome.
    pub fn reservation_operation_id(&self, order: Uuid) -> Uuid {
        self.operation_id(b"reserve", order.as_bytes())
    }

    pub fn cancel_operation_id(&self, order: Uuid) -> Uuid {
        self.operation_id(b"cancel", order.as_bytes())
    }

    /// Terminal identity commits to the exact, sorted fill set. A retry
    /// with different terminal evidence necessarily has a different ID.
    pub fn terminal_operation_id(&self, order: Uuid, fills: &BTreeSet<String>) -> Uuid {
        let mut identity = Vec::new();
        identity.extend_from_slice(order.as_bytes());
        for fill in fills {
            identity.extend_from_slice(&(fill.len() as u64).to_be_bytes());
            identity.extend_from_slice(fill.as_bytes());
        }
        self.operation_id(b"terminal", &identity)
    }

    fn operation_id(&self, domain: &[u8], identity: &[u8]) -> Uuid {
        deterministic_operation_id(&self.account, &self.strategy, domain, identity)
    }

    /// Reserve against the strategy's immutable partition and the shared
    /// account portfolio limit. The derived operation ID is safe to reuse
    /// after an uncertain commit; a changed request is rejected by the journal.
    pub async fn reserve(&self, request: StrategyReservation) -> Result<CapitalOutcome, OmsError> {
        let operation = self.reservation_operation_id(request.order);
        self.store
            .apply(
                &self.account,
                operation,
                &CapitalCommand::ReserveExposed {
                    order: request.order,
                    strategy: self.strategy.clone(),
                    spend_asset: request.spend_asset,
                    receive_asset: request.receive_asset,
                    budget: request.budget,
                    max_received: request.max_received,
                },
            )
            .await
    }

    /// Deterministic identity for one atomic execution batch. Fill order is
    /// canonicalized by stable account-wide fill ID before hashing.
    pub fn fill_batch_operation_id(&self, order: Uuid, executions: &[ExecutionDebit]) -> Uuid {
        let identity = fill_batch_identity(order, executions);
        self.operation_id(b"fill_batch", &identity)
    }

    /// Apply all executions from one authoritative order snapshot as one
    /// journal transition. Conflicting duplicate IDs are rejected before
    /// mutation; an over-budget member freezes the account without partial
    /// balance changes. Identical duplicate rows are canonicalized away.
    pub async fn record_fills(
        &self,
        order: Uuid,
        executions: Vec<ExecutionDebit>,
    ) -> Result<CapitalOutcome, OmsError> {
        let unique = canonicalize_fill_batch(executions)?;
        let operation = self.fill_batch_operation_id(order, &unique);
        self.store
            .apply(
                &self.account,
                operation,
                &CapitalCommand::FillBatch {
                    order,
                    strategy: self.strategy.clone(),
                    executions: unique,
                },
            )
            .await
    }

    /// Convenience wrapper for a one-execution authoritative snapshot.
    /// It uses the same batch identity and replay semantics as `record_fills`.
    pub async fn record_fill(
        &self,
        order: Uuid,
        execution: ExecutionDebit,
    ) -> Result<CapitalOutcome, OmsError> {
        self.record_fills(order, vec![execution]).await
    }

    /// Mark a cancel request without releasing any budget. The full
    /// remaining reservation stays encumbered until `confirm_terminal`.
    pub async fn request_cancel(&self, order: Uuid) -> Result<CapitalOutcome, OmsError> {
        let operation = self.cancel_operation_id(order);
        self.store
            .apply(
                &self.account,
                operation,
                &CapitalCommand::RequestCancel {
                    order,
                    strategy: self.strategy.clone(),
                },
            )
            .await
    }

    /// Release unused capital only when authoritative terminal evidence
    /// carries the complete set of account-wide execution identities.
    pub async fn confirm_terminal(
        &self,
        order: Uuid,
        expected_fills: BTreeSet<String>,
    ) -> Result<CapitalOutcome, OmsError> {
        let operation = self.terminal_operation_id(order, &expected_fills);
        self.store
            .apply(
                &self.account,
                operation,
                &CapitalCommand::Terminal {
                    order,
                    strategy: self.strategy.clone(),
                    expected_fills,
                },
            )
            .await
    }
}

impl AccountCapitalStore {
    /// Trusted account-wide reader. Not a per-strategy authentication API.
    pub async fn attribution_review(
        &self,
        account: &str,
    ) -> Result<super::AccountAttributionReview, OmsError> {
        self.verify(account)
            .await?
            .attribution_review()
            .map_err(|reason| OmsError::InvalidRow { reason })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operation(account: &str, strategy: &str, domain: &[u8], identity: &[u8]) -> Uuid {
        deterministic_operation_id(account, strategy, domain, identity)
    }

    #[test]
    fn operation_ids_are_stable_and_scope_bound() {
        let order = Uuid::from_u128(7);
        assert_eq!(
            operation("account-1", "alpha", b"reserve", order.as_bytes()),
            operation("account-1", "alpha", b"reserve", order.as_bytes())
        );
        assert_ne!(
            operation("account-1", "alpha", b"reserve", order.as_bytes()),
            operation("account-1", "beta", b"reserve", order.as_bytes())
        );
        assert_ne!(
            operation("account-1", "alpha", b"reserve", order.as_bytes()),
            operation("account-2", "alpha", b"reserve", order.as_bytes())
        );
        assert_ne!(
            operation("account-1", "alpha", b"fill_batch", b"venue/symbol/42"),
            operation("account-1", "beta", b"fill_batch", b"venue/symbol/42")
        );
    }

    fn execution(fill_id: &str, spent: &str) -> ExecutionDebit {
        ExecutionDebit {
            fill_id: fill_id.into(),
            spent: spent.parse().unwrap(),
            received: Decimal::ONE,
            fees: Amounts::from([("BNB".into(), Decimal::new(1, 1))]),
        }
    }

    #[test]
    fn fill_batch_canonicalization_is_order_independent_and_deduplicates_exact_rows() {
        let first = execution("venue/symbol/1", "10");
        let second = execution("venue/symbol/2", "20");
        let canonical =
            canonicalize_fill_batch(vec![second.clone(), first.clone(), first.clone()]).unwrap();
        assert_eq!(canonical, vec![first, second]);
        let reversed = canonicalize_fill_batch(vec![
            execution("venue/symbol/2", "20"),
            execution("venue/symbol/1", "10"),
        ])
        .unwrap();
        assert_eq!(canonical, reversed);
    }

    #[test]
    fn fill_batch_canonicalization_preserves_conflicts_and_rejects_unbounded_input() {
        let conflict = canonicalize_fill_batch(vec![
            execution("venue/symbol/1", "11"),
            execution("venue/symbol/1", "10"),
        ])
        .unwrap();
        assert_eq!(conflict.len(), 2);
        assert!(conflict[0].spent < conflict[1].spent);
        assert!(canonicalize_fill_batch(Vec::new()).is_err());
        let oversized = (0..=MAX_FILL_BATCH_SIZE)
            .map(|index| execution(&format!("venue/symbol/{index}"), "1"))
            .collect();
        assert!(canonicalize_fill_batch(oversized).is_err());
    }

    #[test]
    fn fill_batch_operation_identity_commits_to_amounts_and_fee_assets() {
        let order = Uuid::from_u128(19);
        let first = execution("venue/symbol/1", "10");
        let second = execution("venue/symbol/1", "11");
        assert_ne!(
            fill_batch_identity(order, &[first]),
            fill_batch_identity(order, &[second])
        );
    }

    #[test]
    fn terminal_operation_identity_commits_to_order_and_complete_fill_set() {
        let order = Uuid::from_u128(9);
        let mut identity = order.as_bytes().to_vec();
        for fill in ["venue/symbol/1", "venue/symbol/2"] {
            identity.extend_from_slice(&(fill.len() as u64).to_be_bytes());
            identity.extend_from_slice(fill.as_bytes());
        }
        let same_identity = identity.clone();
        let mut incomplete = order.as_bytes().to_vec();
        let fill = "venue/symbol/1";
        incomplete.extend_from_slice(&(fill.len() as u64).to_be_bytes());
        incomplete.extend_from_slice(fill.as_bytes());
        assert_eq!(
            operation("account-1", "alpha", b"terminal", &identity),
            operation("account-1", "alpha", b"terminal", &same_identity)
        );
        assert_ne!(
            operation("account-1", "alpha", b"terminal", &identity),
            operation("account-1", "alpha", b"terminal", &incomplete)
        );
        assert_ne!(
            operation("account-1", "alpha", b"terminal", &identity),
            operation("account-1", "alpha", b"cancel", &identity)
        );
    }
}
