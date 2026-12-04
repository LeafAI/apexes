//! F05.04: bounded, retained, training-only parameter search.
//!
//! Separate from the legacy scalar optimizer and any promotion path.
//! All trials are evaluated in canonical grid order; objectives use the
//! actual backtest report rather than an opaque scalar score.

mod grid;
mod profile;
mod retention;
mod sensitivity;
mod training;

pub use grid::{Constraints, Metrics, ParameterGrid, Parameters, pareto_front};
pub use profile::{
    AxisLevelProfile, AxisProfile, FeasibilitySummary, MetricRange, MetricRanges, Violations,
    profile_selected_axis,
};
pub use retention::{
    PinnedTrialExecutor, SearchPlan, SearchReceipt, SearchReplayCheck, TrialInput, TrialOutcome,
    TrialRecord, TrialReplayCheck,
};
pub use sensitivity::{
    AxisNeighborhood, Direction, MetricDeltas, Neighbor, ObjectiveRelation, SensitivityReview,
    TrialStatus, review_selected_trial,
};
pub use training::TrainingWindow;
