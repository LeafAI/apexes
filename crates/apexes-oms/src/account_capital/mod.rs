//! F06.01 opt-in shared account capital ledger for cooperating OMS clients.
//! Not wired into existing single-strategy managed submission.

mod ledger;
mod persistence;

pub use ledger::{
    AccountCapitalState, Amounts, CapitalCommand, CapitalOutcome, ExecutionDebit, Reservation,
};
pub use persistence::AccountCapitalStore;
