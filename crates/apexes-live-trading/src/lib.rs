//! Apexes live-trading event loop (sub-project #8): exchange-agnostic
//! orchestration driving `Strategy` -> `OrderManager` against live
//! market data and gateway push/poll updates. Structurally parallel to
//! `apexes-paper::run_paper_trading`, but sources order state from a
//! real `apexes_oms::ExecutionGateway`/`OrderManager` instead of a
//! local `apexes_backtest::MatchingEngine` -- fills are real exchange
//! executions, not simulated ones.
//!
//! This crate depends on `apexes-backtest` only for
//! `apexes_backtest::PortfolioLedger` (a generic "rebuild positions/
//! balances from a stream of `Fill`s" component with no
//! backtest-specific logic) -- reused here as `run_live_trading`'s
//! temporary position/balance tracking, pending sub-project #11
//! (account & fund management), which will supersede it.

pub mod coherent_recovery;
pub mod context_qualification;
pub mod final_stop_staging;
pub mod flatten;
pub mod halt;
mod live_fee_cache;
mod live_usdm_position_risk;
mod live_usdm_wallet;
mod live_wallet_cache;
pub mod order_executor_adapter;
pub mod periodic_batch;
pub mod periodic_candidate_receipt;
pub mod periodic_extension;
mod recovery_conversion_scope;
pub mod recovery_evidence_window;
mod wallet_clock;
pub use recovery_conversion_scope::{
    ConversionScopeEvidence, EvidenceInstrumentRole, EvidenceInstrumentScope,
};
mod recovery_fill_availability;
pub use recovery_fill_availability::{
    FillObservationAvailability, FillObservationPrefix, OpeningValuationDifference,
    OpeningValuationPreview,
};
mod recovery_fee;
pub mod recovery_fee_journal;
mod recovery_fee_mark;
pub mod recovery_fee_reference;
pub use recovery_fee_mark::{ClosingFeeMarkEvidence, ClosingFeeMarkRate, ClosingFeeRevaluation};
mod recovery_fee_ownership;
pub use recovery_fee_ownership::{FeeOwnershipSelection, OpeningTrackedAssetEvidence};
mod recovery_pnl;
mod recovery_rounding;
pub use recovery_fee::{ThirdAssetFeeEvidence, ThirdAssetFeeRate};
pub mod continued_timer_diagnostic;
pub mod managed_timer_stop;
mod recovery_atomic_state;
pub mod recovery_ledger;
pub use recovery_atomic_state::{
    AtomicStrategyCheckpoint, AtomicStrategyLedgerError, AtomicStrategyLedgerInput,
    AtomicStrategyLedgerSegment, PreparedAtomicStrategyLedgerRecovery,
    PreparedRepeatableAtomicStrategyLedgerRecovery, RepeatableAtomicStrategyLedgerInput,
    inspect_atomic_strategy_ledger_handoff, prepare_atomic_strategy_ledger_handoff,
    prepare_repeatable_atomic_strategy_ledger_recovery,
};
pub mod recovery_lineage_account;
pub mod recovery_lineage_account_retention;
pub mod recovery_lineage_freshness;
pub mod recovery_lineage_inspection;
pub mod recovery_lineage_retention;
pub mod recovery_observation;
pub mod recovery_risk;
pub mod recovery_wallet;
pub mod runner;
pub mod spot_recovery;
pub mod startup_recovery;
pub mod strategy_recovery;
pub mod timer_attachment_retention;
pub mod timer_checkpoint_attachment;
pub mod timer_checkpoint_inspection;
pub mod timer_history_retention;
pub mod timing_retention;

pub use flatten::{
    FlattenConfig, FlattenReport, FlattenSetup, PositionSource, SpotUnwindSetup, flatten_positions,
    unwind_spot_positions,
};
pub use halt::StaleDataHaltPolicy;
pub use order_executor_adapter::{
    LiveLiquidationPolicy, LiveSupplementalFillSource, OrderManagerExecutor,
};
pub use runner::{
    LiveTradingConfig, LiveTradingReport, run_live_trading,
    run_live_trading_with_checkpoint_on_stop, run_live_trading_with_final_stop_staging,
    run_live_trading_with_observation_capture_on_stop,
    run_live_trading_with_opening_risk_handoff_on_stop,
    run_live_trading_with_periodic_candidates_on_stop,
    run_live_trading_with_risk_boundary_handoffs_on_stop, run_live_trading_with_startup,
};
mod promotion_handoff;
pub use promotion_handoff::{
    PromotionHandoffError, PromotionHandoffOrders, RecoveredPromotionInventory,
    recover_promoted_spot,
};
pub use spot_recovery::{SpotRecoveryError, SpotWalletBalance, recover_spot_positions};
pub use startup_recovery::{
    ExchangeSnapshot, RecoveredState, RecoveryError, RecoveryOrders, recover_live_state,
};
pub use strategy_recovery::{
    IndependentLaunchPolicy, PreparedSourcePinnedCapture, RecoverySelection, StrategyRecoveryError,
    StrategyStartup,
};

pub use coherent_recovery::{
    CoherentInspectionError, CoherentRecoveryPreview, CoherentRecoverySelection,
};

pub use recovery_evidence_window::{
    EvidenceWindow, EvidenceWindowError, OpenOrderCoverage, RecoveryEvidenceWindow,
};

pub use recovery_wallet::{WalletEvidence, WalletEvidenceError};

pub use recovery_ledger::{
    ClosingPositionEvidence, ClosingSpotPosition, LedgerContinuityError, OpeningWalletEvidence,
};

pub use recovery_risk::{RiskBoundaryEvidence, RiskEvidenceError};

pub use recovery_observation::{
    ObservationBoundaryEvidence, ObservationEvidenceError, OpeningObservationEvidence,
};

mod recovery_warmup;
pub mod warmup_review;
pub use recovery_warmup::{
    WarmupInspectionError, inspect_no_order_warmup, inspect_retained_source_pinned_warmup,
    inspect_source_pinned_warmup,
};
pub use warmup_review::WarmupReviewReceipt;

mod recovery_ledger_application;
pub use recovery_ledger_application::OpeningEquityPreview;
mod recovery_opening_marks;
pub use recovery_opening_marks::{
    OpeningMarkEvidenceSelection, OpeningMarkReceipt, OpeningMarkSource, SeededEquityHistory,
    SeededEquitySample, SeededFirstEquityPreview, SeededFirstEquitySelection,
};
mod recovery_seeded_market_risk_receipt;
pub use recovery_seeded_market_risk_receipt::{
    SeededMarketRiskReceipt, SeededMarketRiskReceiptSelection,
};
mod recovery_seeded_circuit_risk_receipt;
pub use recovery_seeded_circuit_risk_receipt::{
    SeededCircuitRiskReceipt, SeededCircuitRiskReceiptSelection,
};
mod recovery_combined_seeded_risk_receipt;
pub use recovery_combined_seeded_risk_receipt::{
    CombinedSeededRiskReceipt, CombinedSeededRiskReceiptSelection,
};
mod recovery_remaining_seeded_risk_receipt;
pub use recovery_remaining_seeded_risk_receipt::{
    RemainingSeededRiskReceipt, RemainingSeededRiskReceiptSelection,
};
mod recovery_remaining_seeded_risk;
pub use recovery_remaining_seeded_risk::{
    ActualRemainingRiskSlot, RemainingSeededRiskQualification, RemainingSeededRiskSelection,
};
mod recovery_combined_seeded_risk;
pub use recovery_combined_seeded_risk::{
    CombinedSeededRiskProjection, CombinedSeededRiskSelection, RiskSlotRole, UnprojectedRiskKind,
    UnprojectedRiskSlot,
};
mod recovery_seeded_circuit_risk;
pub use recovery_seeded_circuit_risk::{SeededCircuitCallback, SeededCircuitRiskProjection};
mod recovery_seeded_market_risk;
pub use recovery_seeded_market_risk::{SeededMarketRiskEvidence, SeededMarketRiskProjection};
mod recovery_seeded_execution_receipt;
pub use recovery_seeded_execution_receipt::{
    SeededExecutionReceipt, SeededExecutionReceiptSelection,
};
mod recovery_limit_replay;

mod recovery_transition;
pub use recovery_transition::{
    OfflineTransitionWitness, ReceiptBoundTransitionWitness, ReceiptTransitionEvidence,
    RiskProgressionHandoffSelection, RiskProgressionWitness, TransitionEvidence,
};

mod recovery_reference_source_receipt;
pub use recovery_reference_source_receipt::{
    ReferenceDepthSourceReceipt, ReferenceDepthSourceReceiptSelection,
    ReferenceDepthSourceSelection, inspect_reference_sequence_depth_source_receipt,
    inspect_reference_successor_depth_source_receipt,
    requalify_reference_sequence_depth_source_receipt,
    requalify_reference_successor_depth_source_receipt,
};
mod recovery_reference_source;
pub use recovery_reference_source::{
    DepthSourceSelection, ReferenceSourceQualification, ReferenceSourceRange, SourceDepthEvidence,
    SourceDepthMatch, SourceRangeKind, depth_source_manifest_sha256,
    inspect_reference_sequence_depth_sources, inspect_reference_successor_depth_sources,
};
mod recovery_reference_coverage_receipt;
pub use recovery_reference_coverage_receipt::{
    ReferenceCoverageReceipt, ReferenceCoverageReceiptSelection,
    inspect_reference_sequence_coverage_receipt, inspect_reference_successor_coverage_receipt,
    requalify_reference_sequence_coverage_receipt, requalify_reference_successor_coverage_receipt,
};
mod recovery_reference_observation;
pub use recovery_reference_observation::{
    ReferenceObservationQualification, ReferenceObservationReceipt, ReferenceObservationSelection,
    ReferenceOnlyRange, ReferenceRunCoverage, ReferenceSequenceSelection,
    ReferenceSuccessorSelection, inspect_reference_observation_sequence,
    inspect_reference_observation_successor,
};
mod recovery_opening_history_agreement_receipt;
pub use recovery_opening_history_agreement_receipt::{
    OpeningHistoryAgreementReceipt, OpeningHistoryAgreementReceiptSelection,
    inspect_opening_history_sequence_agreement_receipt,
    inspect_opening_history_successor_agreement_receipt,
    requalify_opening_history_sequence_agreement_receipt,
    requalify_opening_history_successor_agreement_receipt,
};
mod recovery_opening_history_overlap_receipt;
pub use recovery_opening_history_overlap_receipt::{
    OpeningHistoryOverlapReceipt, OpeningHistoryOverlapReceiptSelection,
    inspect_opening_history_sequence_receipt, inspect_opening_history_successor_receipt,
    requalify_opening_history_sequence_receipt, requalify_opening_history_successor_receipt,
};
mod recovery_opening_history_overlap;
pub use recovery_opening_history_overlap::{OpeningHistoryAgreement, OpeningHistoryOverlap};
mod recovery_seeded_risk_sequence;
pub use recovery_seeded_risk_sequence::{
    SeededRiskSequenceQualification, SeededRiskSequenceRun, SeededRunExecutionIdentity,
    inspect_seeded_risk_sequence,
};
mod recovery_seeded_risk_sequence_receipt;
pub use recovery_seeded_risk_sequence_receipt::{
    SeededRiskSequenceReceipt, SeededRiskSequenceReceiptSelection,
    inspect_seeded_risk_sequence_receipt, requalify_seeded_risk_sequence_receipt,
};
mod recovery_seeded_risk_successor_receipt;
pub use recovery_seeded_risk_successor_receipt::{
    SeededRiskSuccessorReceipt, SeededRiskSuccessorReceiptSelection,
    inspect_seeded_risk_successor_receipt, requalify_seeded_risk_successor_receipt,
};
mod recovery_successor;
pub use recovery_successor::{
    ReceiptBoundSuccessorRun, SeededRiskSuccessorQualification, SeededRiskSuccessorRun,
    SuccessorContinuityError, SuccessorInspectionError, SuccessorRun, inspect_offline_successor,
    inspect_offline_successor_with_restored_ledger, inspect_receipt_bound_risk_successor,
    inspect_receipt_bound_successor, inspect_seeded_risk_successor,
};

mod account_reconciliation;
mod recovery_collection;
pub use account_reconciliation::{
    AccountOpenOrderReconciliation, AccountReconciliationError, AccountTradeReconciliation,
    LocalTradeIdentity, MismatchedAccountTrade, MismatchedOpenOrder, inspect_account_open_orders,
    inspect_account_trades,
};
pub use recovery_collection::{CollectedSpotEvidence, SpotCollectionError};

mod recovery_collection_receipt;
pub use recovery_collection_receipt::SpotCollectionReceipt;

mod recovery_opening_collection;
pub use recovery_opening_collection::{CollectedOpeningEvidence, OpeningCollectionError};

mod recovery_opening_receipt;
pub use recovery_opening_receipt::{OpeningClosingEvidenceSelection, OpeningCollectionReceipt};

mod recovery_risk_successor_receipt;
pub use recovery_risk_successor_receipt::{
    ClosingRiskReceiptSelection, DualRiskHandoffSelection, DualRiskHandoffSuccessorReceipt,
    OpeningRiskReceiptSelection, ProgressionBoundSuccessorReceipt, ProgressionBoundSuccessorRun,
    RiskBoundSuccessorReceipt, RiskHandoffSuccessorReceipt,
    inspect_dual_risk_handoff_successor_receipt, inspect_progression_bound_successor_receipt,
    inspect_risk_bound_successor_receipt, inspect_risk_handoff_successor_receipt,
};

mod recovery_opening_risk_receipt;
pub use recovery_opening_risk_receipt::{OpeningRiskHandoff, OpeningRiskReceipt};

mod recovery_closing_risk_receipt;
pub use recovery_closing_risk_receipt::{
    ClosingRiskHandoff, ClosingRiskReceipt, ClosingRiskSnapshot, RiskBoundaryHandoffs,
};
