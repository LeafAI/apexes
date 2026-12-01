//! Apexes parameter optimization interface: `SearchSpace` (parameter
//! name -> candidate values), a pluggable `ParameterOptimizer` trait,
//! and two implementations -- `GridSearchOptimizer` (in-process
//! exhaustive search) and `ExternalProcessOptimizer` (delegates to an
//! external subprocess over a newline-delimited-JSON protocol, per the
//! project roadmap's "pluggable external ML service" requirement --
//! deliberately NOT a native dynamic-library plugin, since Rust has no
//! stable ABI and that approach would require `unsafe` code).

pub mod constrained;
pub mod evaluator;
pub mod external_process;
pub mod grid_search;
pub mod optimizer;
pub mod search_space;
pub mod walk_forward;

pub use evaluator::Evaluator;
pub use external_process::ExternalProcessOptimizer;
pub use grid_search::GridSearchOptimizer;
pub use optimizer::{EvaluatedCombination, OptimizationResult, ParameterOptimizer};
pub use search_space::SearchSpace;
