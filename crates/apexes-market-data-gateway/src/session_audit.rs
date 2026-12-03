//! Fixed-schema audit observations for established market WebSockets (11.2).
//! Session identifiers are generated locally, never derived from credentials
//! or client-supplied data. A missing close is not proof of a clean shutdown.
use apexes_security::AuditLog;
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub(crate) enum SessionEnd {
    PeerClose,
    PeerEof,
    ReceiveFailed,
    SendFailed,
    SerializationFailed,
    ReplayUnavailable,
    ReplayFailed,
    Lagged,
    SourceClosed,
}

impl SessionEnd {
    fn label(self) -> &'static str {
        match self {
            Self::PeerClose => "peer_close",
            Self::PeerEof => "peer_eof",
            Self::ReceiveFailed => "receive_failed",
            Self::SendFailed => "send_failed",
            Self::SerializationFailed => "serialization_failed",
            Self::ReplayUnavailable => "replay_unavailable",
            Self::ReplayFailed => "replay_failed",
            Self::Lagged => "lagged",
            Self::SourceClosed => "source_closed",
        }
    }
}

pub(crate) struct SessionAudit {
    audit: Arc<AuditLog>,
    actor: &'static str,
    id: uuid::Uuid,
    replay_requested: bool,
}

impl SessionAudit {
    pub(crate) fn new(audit: Arc<AuditLog>, actor: &'static str, replay_requested: bool) -> Self {
        Self {
            audit,
            actor,
            id: uuid::Uuid::new_v4(),
            replay_requested,
        }
    }

    pub(crate) async fn record(&self, action: &'static str, reason: Option<SessionEnd>) {
        let audit = self.audit.clone();
        let actor = self.actor;
        let mut detail = serde_json::json!({
            "route": "market",
            "session_id": self.id,
            "replay_requested": self.replay_requested,
        });
        if let Some(reason) = reason {
            detail["reason"] = serde_json::json!(reason.label());
        }
        if let Err(error) = tokio::task::spawn_blocking(move || {
            audit.record(actor, action, detail);
        })
        .await
        {
            tracing::error!(?error, "gateway session audit task failed");
        }
    }
}
