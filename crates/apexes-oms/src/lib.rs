//! Apexes order management system (OMS): gateway-agnostic order
//! lifecycle management (submission with pre-trade risk checks,
//! cancellation, persistence, and reconnect reconciliation). Covers
//! `docs/FEATURES.md` rows 5.1.1 (order generation & pre-trade
//! validation) and 5.1.3 (persistence & reconnect state
//! recovery/reconciliation). Row 5.1.2 (order state machine) is
//! unchanged from sub-project #0's `apexes_core::OrderStatus`.
//!
//! [`ExecutionGateway`] decouples order submission/cancellation/query
//! from any specific exchange -- sub-project #8 (first live gateway)
//! implements it against a real exchange without needing to modify this
//! crate. This crate ships only [`mock_gateway::MockExecutionGateway`]
//! for testing.

pub mod account_capital;
pub mod error;
pub mod exchange_update;
pub mod fee_journal;
pub mod futures_demo_ownership;
pub mod gateway;
mod open_order_query_health;
mod user_stream_health;
pub use fee_journal::{FeeConversion, FeeJournal};
pub mod kill_switch;
mod managed_refusal;
pub mod manager;
pub mod mock_gateway;
pub mod schema;
pub mod store;

pub use apexes_core::SpotFeeSchedule;
pub use error::OmsError;
pub use exchange_update::ExchangeUpdate;
pub use gateway::{
    ExchangeFill, ExecutionGateway, GatewayOutcome, IndividualOrderQuery, OrderAmend,
    OrderExecutionSnapshot, SpotCommission, SpotDiscountBalance, SpotPreflight,
};
pub use kill_switch::{KillSwitch, SessionPhase};
pub use manager::{CancelAllReport, FillDeliveryProgress, OrderManager, TerminalDeliveryProgress};
pub use mock_gateway::MockExecutionGateway;
pub use store::verify_runtime_role_for_objects as verify_postgres_runtime_role;
pub use store::{
    BatchCommitState, BatchPublicationError, CheckpointStoreError, CoherentCheckpointReceipt,
    CoherentRecoverySnapshot, ConnectedDatabaseIdentity, EmsCheckpointReceipt,
    EmsChildExecutionSnapshot, EmsChildFillSnapshot, EmsChildLifecycleLink, EmsLifecycleSnapshot,
    EmsParentCallbackReceipt, EmsParentLifecycle, EmsRecoverySnapshot, ExecutionJournalException,
    ExecutionQuantityKey, ExecutionReportBody, ExecutionReportExport, ExecutionWindow,
    MAX_EXECUTION_REPORT_FILLS, MAX_EXECUTION_REPORT_ORDERS, MAX_EXECUTION_REPORT_RISK_REFUSALS,
    MAX_EXECUTION_REPORT_TEXT_BYTES, OrderStore, PostTradeExecutionReport,
    PostTradeExecutionWindowReport, PreTradeRiskRefusalEvidence, PreTradeRiskViolationEvidence,
    RecoveryTurnoverReceipt, ReservationBreachEvidence, RollbackBatchMember,
    SubmissionRefusalEvidence, SubmissionRefusalExport, SubmissionState, TerminalEvidence,
    WindowExecutionAmounts, WindowExecutionQuantity, WindowInstrumentSide, WindowTradeEvidence,
    WindowTradeEvidenceExport, export_execution_report, export_submission_refusals,
    export_window_trade_evidence,
};
pub use store::{parse_runtime_role_setting, postgres_runtime_role_required};

pub mod identity_evidence;
pub use identity_evidence::{
    ChildLink, FillIdentity, IdentityEvidence, IntentLink, RemoteIdentity,
};

pub mod terminal_recovery_audit;
pub use terminal_recovery_audit::{
    RemoteTerminalEvidence, TerminalAuditError, TerminalOrderEvidence, compare_terminal_evidence,
};

pub mod spot_evidence_source;
pub use spot_evidence_source::{
    SpotAccountTradeEvidence, SpotEvidenceBalance, SpotEvidenceSource, SpotOpenOrderEvidence,
};
