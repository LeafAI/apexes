//! F05.04: bounded, retained, training-only parameter search.
//!
//! Separate from the legacy scalar optimizer and any promotion path.
//! All trials are evaluated in canonical grid order; objectives use the
//! actual backtest report rather than an opaque scalar score.

mod grid;
mod retention;
mod training;

pub use grid::{Constraints, Metrics, ParameterGrid, Parameters, pareto_front};
pub use retention::{
    PinnedTrialExecutor, SearchPlan, SearchReceipt, SearchReplayCheck, TrialInput, TrialOutcome,
    TrialRecord, TrialReplayCheck,
};
pub use training::TrainingWindow;
