//! Bound strategy command interface for cooperating offline/OMS clients.
//! This is not an authorization or exchange dispatch service.

use rust_decimal::Decimal;
use uuid::Uuid;

use crate::OmsError;

use super::{AccountCapitalStore, Amounts, CapitalCommand, CapitalOutcome, StrategyAttribution};

/// All requests carry the immutable strategy identity, never an identity
/// supplied by the strategy at each call. Authoritative fill and terminal
/// evidence remain on the trusted account ingestion interface.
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

    /// The strategy budget and account portfolio limit are enforced in
    /// the same transaction. A prior outcome is not renewed dispatch authority.
    pub async fn reserve(
        &self,
        operation: Uuid,
        request: StrategyReservation,
    ) -> Result<CapitalOutcome, OmsError> {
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

    pub async fn request_cancel(
        &self,
        operation: Uuid,
        order: Uuid,
    ) -> Result<CapitalOutcome, OmsError> {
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
