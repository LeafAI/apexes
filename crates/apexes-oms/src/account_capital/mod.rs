//! F06.01 opt-in shared account capital ledger for cooperating OMS clients.
//! Not wired into existing single-strategy managed submission.

mod attribution;
mod capital_review;
mod evidence;
mod execution_inventory;
mod interval;
mod ledger;
mod orchestration;
mod persistence;
mod refusal;
mod report;

pub use attribution::{AccountAttributionReview, StrategyAllocations, StrategyAttribution};
pub use capital_review::{AccountCapitalReview, AssetCapitalReview};
pub use ledger::{
    AccountCapitalState, Amounts, CapitalCommand, CapitalOutcome, ExecutionDebit,
    MAX_FILL_BATCH_SIZE, Reservation,
};
pub use orchestration::{StrategyCapitalClient, StrategyReservation};
pub use persistence::AccountCapitalStore;
pub use refusal::CapitalRefusalReason;

pub use report::{ExposureReport, MAX_REPORT_OPERATIONS, PostTradeReport, ReportException};

pub use evidence::{CapitalJournalEvidence, JournalSelection, MAX_JOURNAL_WIRE_BYTES};

pub use interval::CapitalJournalIntervalReport;

pub use execution_inventory::{
    CapitalExecutionFlows, CapitalExecutionInventory, CapitalExecutionOccurrence,
    CapitalExecutionRow, MAX_EXECUTION_OCCURRENCES,
};
