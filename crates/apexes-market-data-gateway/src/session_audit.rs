//! Fixed-schema audit observations for established market WebSockets (11.2).
//! Session identifiers are generated locally, never derived from credentials
//! or client-supplied data. A missing close is not proof of a clean shutdown.
use apexes_security::AuditLog;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    pub(crate) const ALL: [Self; 9] = [
        Self::PeerClose,
        Self::PeerEof,
        Self::ReceiveFailed,
        Self::SendFailed,
        Self::SerializationFailed,
        Self::ReplayUnavailable,
        Self::ReplayFailed,
        Self::Lagged,
        Self::SourceClosed,
    ];

    pub(crate) fn label(self) -> &'static str {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[tokio::test]
    async fn all_termination_labels_are_fixed_and_serialized_without_input() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("audit.jsonl");
        let audit = Arc::new(AuditLog::open(&path).unwrap());
        let cases = [
            (SessionEnd::PeerClose, "peer_close"),
            (SessionEnd::PeerEof, "peer_eof"),
            (SessionEnd::ReceiveFailed, "receive_failed"),
            (SessionEnd::SendFailed, "send_failed"),
            (SessionEnd::SerializationFailed, "serialization_failed"),
            (SessionEnd::ReplayUnavailable, "replay_unavailable"),
            (SessionEnd::ReplayFailed, "replay_failed"),
            (SessionEnd::Lagged, "lagged"),
            (SessionEnd::SourceClosed, "source_closed"),
        ];
        let mut ids = std::collections::HashSet::new();
        for (reason, expected) in cases {
            assert_eq!(reason.label(), expected);
            let session = SessionAudit::new(audit.clone(), "anonymous", false);
            assert!(ids.insert(session.id));
            session.record("gateway_session_open", None).await;
            session.record("gateway_session_close", Some(reason)).await;
        }
        let records: Vec<Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), cases.len() * 2);
        for (pair, (_, expected)) in records.as_chunks::<2>().0.iter().zip(cases) {
            let id = pair[0]["detail"]["session_id"].as_str().unwrap();
            assert_eq!(pair[0]["action"], "gateway_session_open");
            assert_eq!(pair[1]["action"], "gateway_session_close");
            assert_eq!(
                pair[0]["detail"],
                json!({
                    "route": "market", "session_id": id, "replay_requested": false
                })
            );
            assert_eq!(
                pair[1]["detail"],
                json!({
                    "route": "market", "session_id": id,
                    "replay_requested": false, "reason": expected
                })
            );
        }
    }
}
