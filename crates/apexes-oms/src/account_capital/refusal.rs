//! Deterministic refusal classifications produced by replaying capital commands.
//!
//! These codes describe the local journal transition, not an exchange rejection
//! or a regulatory conclusion.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapitalRefusalReason {
    PortfolioPolicyRequiresExposedReservation,
    InvalidReservation,
    InsufficientAvailableBalance,
    StrategyAllocationUnavailable,
    StrategyBudgetExceeded,
    MissingPortfolioPolicy,
    InvalidExposureLimit,
    ReconciliationRequiresPortfolioPolicy,
    EmptyOrOversizedFillBatch,
    UnknownOrder,
    CancelNotAllowed,
    TerminalEvidenceMismatch,
    ExposureLimitExceeded,
    AttributionInvariantViolation,
}
