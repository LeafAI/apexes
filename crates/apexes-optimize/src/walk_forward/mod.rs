//! F05.05: chronological out-of-sample validation with frozen selection.
//! Offline only: a passing receipt is not a promotion decision.

mod plan;
mod receipt;

pub use plan::{Acceptance, Fold, Period, Scenario, ValidationPlan};
pub use receipt::{CaseResult, FoldResult, Selection, ValidationReceipt, Verdict};
