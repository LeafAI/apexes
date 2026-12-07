//! Process-local, team-visible acknowledgements of observed engine alerts.
//! Observation is sampled and is not a complete incident history.
use super::*;
use apexes_backtest::SessionIdentity;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

const SNAPSHOT_MAX_AGE: TimeDelta = TimeDelta::seconds(5);
const MAX_ID_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum AlertKind {
    SnapshotChannelClosed,
    SnapshotFutureDated,
    SnapshotStale,
    EngineHalted,
    ManagedHealthDegraded,
    ValuationUnavailable,
    RecentOrderRejected,
    RiskLimitReached,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Condition {
    kind: AlertKind,
    // Internal identity of the observed event; never sent to audit or clients.
    evidence: Option<String>,
}

impl Condition {
    fn new(kind: AlertKind) -> Self {
        Self {
            kind,
            evidence: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Acknowledgement {
    actor: String,
    observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Alert {
    kind: AlertKind,
    occurrence: Uuid,
    first_observed_at: DateTime<Utc>,
    acknowledgement: Option<Acknowledgement>,
}

#[derive(Debug, Clone)]
struct ActiveAlert {
    condition: Condition,
    view: Alert,
}

#[derive(Default)]
pub(super) struct SharedAlerts {
    identity: Option<SessionIdentity>,
    active: BTreeMap<AlertKind, ActiveAlert>,
}

#[derive(Serialize)]
struct AlertView {
    session_id: String,
    alerts: Vec<Alert>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AcknowledgeRequest {
    session_id: String,
    occurrence: Uuid,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES && !id.chars().any(char::is_control)
}

fn observe_conditions(
    snapshot: &SessionSnapshot,
    closed: bool,
    kill_switch: Option<&KillSwitch>,
    now: DateTime<Utc>,
) -> Vec<Condition> {
    let mut conditions = Vec::new();
    if let Some(switch) = kill_switch {
        let health = switch.health_observation();
        if health.kill_switch_engaged {
            conditions.push(Condition::new(AlertKind::EngineHalted));
        }
        if matches!(health.phase, Some(apexes_strategy::HealthPhase::Degraded)) {
            conditions.push(Condition::new(AlertKind::ManagedHealthDegraded));
        }
    }
    // Do not turn stale or disconnected evidence into current valuation,
    // rejection or risk conclusions.
    if closed {
        conditions.push(Condition::new(AlertKind::SnapshotChannelClosed));
        return conditions;
    }
    if snapshot.timestamp > now {
        conditions.push(Condition::new(AlertKind::SnapshotFutureDated));
        return conditions;
    }
    if now - snapshot.timestamp > SNAPSHOT_MAX_AGE {
        conditions.push(Condition::new(AlertKind::SnapshotStale));
        return conditions;
    }
    if !snapshot.equity_priced {
        conditions.push(Condition::new(AlertKind::ValuationUnavailable));
    }
    if let Some(rejection) = snapshot
        .recent_orders
        .iter()
        .find(|record| record.status == apexes_backtest::order_log::REJECTED)
        .filter(|record| valid_id(&record.id))
    {
        conditions.push(Condition {
            kind: AlertKind::RecentOrderRejected,
            evidence: Some(format!("{}:{}", rejection.at.to_rfc3339(), rejection.id)),
        });
    }
    if let Some(evaluation) = &snapshot.evaluation {
        // Fixed group signal; changing the exact reached-limit set creates
        // a different occurrence rather than inheriting an acknowledgement.
        // Refuse malformed/ambiguous limit sets, not a fabricated breach.
        let mut limits = BTreeMap::new();
        let valid = evaluation.limit_usage.len() <= 128
            && evaluation.limit_usage.iter().all(|limit| {
                valid_id(&limit.name)
                    && limit.limit > rust_decimal::Decimal::ZERO
                    && limit.used >= rust_decimal::Decimal::ZERO
                    && limits
                        .insert(&limit.name, limit.used >= limit.limit)
                        .is_none()
            });
        if valid {
            let reached: Vec<_> = limits
                .into_iter()
                .filter_map(|(name, reached)| reached.then_some(name))
                .collect();
            // JSON array framing ensures distinct sets cannot alias.
            if !reached.is_empty()
                && let Ok(evidence) = serde_json::to_string(&reached)
            {
                conditions.push(Condition {
                    kind: AlertKind::RiskLimitReached,
                    evidence: Some(evidence),
                });
            }
        }
    }
    conditions
}

impl SharedAlerts {
    fn refresh(
        &mut self,
        snapshot: &SessionSnapshot,
        closed: bool,
        kill_switch: Option<&KillSwitch>,
        now: DateTime<Utc>,
    ) {
        // Backtest event timestamps need not represent wall time. This
        // endpoint intentionally admits only paper/live sessions.
        let identity = snapshot.identity.as_ref().filter(|identity| {
            !snapshot.is_placeholder()
                && valid_id(&identity.session_id)
                && matches!(identity.mode.as_str(), "live" | "paper")
        });
        if self.identity.as_ref() != identity {
            self.active.clear();
            self.identity = identity.cloned();
        }
        if self.identity.is_none() {
            return;
        }
        let conditions = observe_conditions(snapshot, closed, kill_switch, now);
        self.active
            .retain(|_, previous| conditions.contains(&previous.condition));
        for condition in conditions {
            self.active
                .entry(condition.kind)
                .or_insert_with(|| ActiveAlert {
                    view: Alert {
                        kind: condition.kind,
                        occurrence: Uuid::new_v4(),
                        first_observed_at: now,
                        acknowledgement: None,
                    },
                    condition,
                });
        }
    }

    fn view(&self) -> Option<AlertView> {
        Some(AlertView {
            session_id: self.identity.as_ref()?.session_id.clone(),
            alerts: self
                .active
                .values()
                .map(|active| active.view.clone())
                .collect(),
        })
    }

    /// First named operator wins. A repeated request for this same occurrence
    /// returns the original receipt without another audit append.
    fn acknowledge(
        &mut self,
        request: &AcknowledgeRequest,
        actor: &str,
        now: DateTime<Utc>,
        audit: impl FnOnce(&str, &serde_json::Value) -> std::io::Result<()>,
    ) -> Result<Alert, StatusCode> {
        let session = self
            .identity
            .as_ref()
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
        if request.session_id != session.session_id {
            return Err(StatusCode::CONFLICT);
        }
        let active = self
            .active
            .values_mut()
            .find(|active| active.view.occurrence == request.occurrence)
            .ok_or(StatusCode::CONFLICT)?;
        if active.view.acknowledgement.is_none() {
            let detail = serde_json::json!({
                "session_id": session.session_id,
                "kind": active.view.kind,
                "occurrence": request.occurrence,
                "first_observed_at": active.view.first_observed_at,
                "acknowledged_at": now,
                "mode": session.mode,
                "network": session.network,
            });
            audit(actor, &detail).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            active.view.acknowledgement = Some(Acknowledgement {
                actor: actor.to_owned(),
                observed_at: now,
            });
        }
        Ok(active.view.clone())
    }
}

pub(super) fn start_observer(state: &AppState) {
    if state.security.tokens.is_none() {
        return;
    }
    // Open/test routers may be built outside a runtime. Authenticated
    // production constructors run inside Tokio; without an observer the
    // shared acknowledgement endpoint refuses instead of guessing continuity.
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    state
        .alert_observer_enabled
        .store(true, std::sync::atomic::Ordering::Release);
    let alerts = Arc::downgrade(&state.alerts);
    let enabled = Arc::clone(&state.alert_observer_enabled);
    let mut snapshots = state.snapshot_rx.clone();
    let kill_switch = state.kill_switch.clone();
    struct ObserverGuard(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for ObserverGuard {
        fn drop(&mut self) {
            self.0.store(false, std::sync::atomic::Ordering::Release);
        }
    }
    let guard = ObserverGuard(enabled);
    runtime.spawn(async move {
        let _guard = guard;
        let mut tick = tokio::time::interval(STATUS_POLL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut closed = false;
        loop {
            tokio::select! {
                _ = tick.tick() => {},
                result = snapshots.changed(), if !closed => { closed = result.is_err(); },
            }
            let Some(alerts) = alerts.upgrade() else {
                break;
            };
            let mut alerts = alerts.lock().await;
            let channel_closed = closed || snapshots.has_changed().is_err();
            let snapshot = snapshots.borrow_and_update();
            alerts.refresh(
                &snapshot,
                channel_closed,
                kill_switch.as_deref(),
                Utc::now(),
            );
        }
    });
}

fn available(state: &AppState) -> bool {
    state.security.tokens.is_some()
        && state
            .alert_observer_enabled
            .load(std::sync::atomic::Ordering::Acquire)
}

pub(super) async fn list_alerts(State(state): State<AppState>) -> Response {
    if !available(&state) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let mut alerts = state.alerts.lock().await;
    alerts.refresh(
        &state.snapshot_rx.borrow(),
        state.snapshot_rx.has_changed().is_err(),
        state.kill_switch.as_deref(),
        Utc::now(),
    );
    match alerts.view() {
        Some(view) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(view)).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

pub(super) async fn acknowledge_alert(
    State(state): State<AppState>,
    Extension(identity): Extension<Identity>,
    axum::Json(request): axum::Json<AcknowledgeRequest>,
) -> Response {
    if !available(&state) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if identity.role != Role::Operator || identity.name == apexes_security::SHARED_IDENTITY {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(audit) = &state.security.audit else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !valid_id(&request.session_id) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut alerts = state.alerts.lock().await;
    let now = Utc::now();
    alerts.refresh(
        &state.snapshot_rx.borrow(),
        state.snapshot_rx.has_changed().is_err(),
        state.kill_switch.as_deref(),
        now,
    );
    match alerts.acknowledge(&request, &identity.name, now, |actor, detail| {
        audit.try_record(actor, "shared_alert_acknowledged", detail)
    }) {
        Ok(alert) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(alert)).into_response(),
        Err(status) => status.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }
    pub(super) fn snapshot() -> SessionSnapshot {
        SessionSnapshot {
            identity: Some(SessionIdentity {
                session_id: "test-session".into(),
                mode: "paper".into(),
                network: None,
                strategy: "test".into(),
                fee_label: None,
                equity_currency: Some("USDT".into()),
            }),
            evaluation: None,
            equity_history: Vec::new(),
            recent_orders: Vec::new(),
            price_history: HashMap::new(),
            equity_priced: false,
            positions: HashMap::new(),
            balances: HashMap::new(),
            equity: Decimal::ZERO,
            realized_pnl: HashMap::new(),
            margin_status: HashMap::new(),
            params: HashMap::new(),
            paused: false,
            open_orders: Vec::new(),
            risk_limits: None,
            operator_notice: None,
            timestamp: at(),
        }
    }
    fn first(state: &SharedAlerts) -> Alert {
        state.view().unwrap().alerts[0].clone()
    }
    fn request(alert: &Alert) -> AcknowledgeRequest {
        AcknowledgeRequest {
            session_id: "test-session".into(),
            occurrence: alert.occurrence,
        }
    }

    #[test]
    fn stable_occurrence_first_actor_wins_until_observed_clear() {
        let mut state = SharedAlerts::default();
        let mut s = snapshot();
        state.refresh(&s, false, None, at());
        let original = first(&state);
        let request = request(&original);
        let ack = state
            .acknowledge(&request, "alice", at(), |actor, detail| {
                assert_eq!(actor, "alice");
                assert_eq!(detail["session_id"], "test-session");
                Ok(())
            })
            .unwrap();
        state.refresh(&s, false, None, at());
        assert_eq!(first(&state), ack);
        let retry = state
            .acknowledge(&request, "bob", at(), |_, _| panic!("repeat audit"))
            .unwrap();
        assert_eq!(retry, ack);
        s.equity_priced = true;
        state.refresh(&s, false, None, at());
        assert!(state.view().unwrap().alerts.is_empty());
        s.equity_priced = false;
        state.refresh(&s, false, None, at());
        let fresh = first(&state);
        assert_ne!(fresh.occurrence, original.occurrence);
        assert!(fresh.acknowledgement.is_none());
        assert_eq!(
            state.acknowledge(&request, "alice", at(), |_, _| panic!("stale audit")),
            Err(StatusCode::CONFLICT)
        );
    }

    #[test]
    fn audit_failure_does_not_acknowledge() {
        let mut state = SharedAlerts::default();
        state.refresh(&snapshot(), false, None, at());
        let original = first(&state);
        assert_eq!(
            state.acknowledge(&request(&original), "alice", at(), |_, _| Err(
                std::io::Error::other("disk")
            )),
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(first(&state), original);
    }

    #[test]
    fn identity_change_and_process_restart_do_not_inherit_acknowledgement() {
        let mut state = SharedAlerts::default();
        let mut s = snapshot();
        state.refresh(&s, false, None, at());
        let original = first(&state);
        state
            .acknowledge(&request(&original), "alice", at(), |_, _| Ok(()))
            .unwrap();
        let mut restarted = SharedAlerts::default();
        restarted.refresh(&s, false, None, at());
        assert_ne!(first(&restarted).occurrence, original.occurrence);
        s.identity.as_mut().unwrap().strategy = "different".into();
        state.refresh(&s, false, None, at());
        assert_ne!(first(&state).occurrence, original.occurrence);
        assert!(first(&state).acknowledgement.is_none());
        s.identity = None;
        state.refresh(&s, false, None, at());
        assert!(state.view().is_none());
    }

    #[test]
    fn stale_future_closed_and_backtest_do_not_report_current_valuation() {
        let mut state = SharedAlerts::default();
        let mut s = snapshot();
        state.refresh(&s, false, None, at() + SNAPSHOT_MAX_AGE);
        assert_eq!(first(&state).kind, AlertKind::ValuationUnavailable);
        state.refresh(
            &s,
            false,
            None,
            at() + SNAPSHOT_MAX_AGE + TimeDelta::nanoseconds(1),
        );
        assert_eq!(first(&state).kind, AlertKind::SnapshotStale);
        state.refresh(&s, false, None, at() - TimeDelta::nanoseconds(1));
        assert_eq!(first(&state).kind, AlertKind::SnapshotFutureDated);
        state.refresh(&s, true, None, at());
        assert_eq!(first(&state).kind, AlertKind::SnapshotChannelClosed);
        s.identity.as_mut().unwrap().mode = "backtest".into();
        state.refresh(&s, false, None, at());
        assert!(state.view().is_none());
    }

    #[test]
    fn halt_remains_visible_when_snapshot_stale() {
        let mut state = SharedAlerts::default();
        let switch = KillSwitch::new();
        switch.engage("test");
        state.refresh(&snapshot(), true, Some(&switch), at());
        let alerts = state.view().unwrap().alerts;
        assert!(
            alerts
                .iter()
                .any(|alert| alert.kind == AlertKind::EngineHalted)
        );
        assert!(
            alerts
                .iter()
                .any(|alert| alert.kind == AlertKind::SnapshotChannelClosed)
        );
        let alert = alerts
            .iter()
            .find(|alert| alert.kind == AlertKind::EngineHalted)
            .unwrap();
        state
            .acknowledge(&request(alert), "alice", at(), |_, _| Ok(()))
            .unwrap();
        assert!(switch.is_engaged());
    }
}

#[cfg(test)]
mod http_tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request};
    use tower::ServiceExt;

    const ALICE: &str = "alice-test-token-0123456789";
    const BOB: &str = "bob-test-token-0123456789";
    const VIEWER: &str = "viewer-test-token-0123456789";

    fn tokens() -> Arc<TokenSet> {
        Arc::new(
            TokenSet::from_spec(&format!(
                "alice:operator:{ALICE},bob:operator:{BOB},viewer:viewer:{VIEWER}"
            ))
            .unwrap(),
        )
    }

    fn app(
        security: ServerSecurity,
    ) -> (
        Router,
        watch::Sender<SessionSnapshot>,
        mpsc::UnboundedReceiver<SessionCommand>,
    ) {
        let mut snapshot = super::tests::snapshot();
        snapshot.timestamp = Utc::now();
        let (tx, rx) = watch::channel(snapshot);
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (stop_tx, _) = oneshot::channel();
        (
            build_app_secured(cmd_tx, rx, stop_tx, None, security),
            tx,
            cmd_rx,
        )
    }

    async fn call(
        app: &Router,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(method).uri(path);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let body = match body {
            Some(body) => {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        if status == StatusCode::OK {
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        }
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    async fn list(app: &Router, token: Option<&str>) -> (StatusCode, serde_json::Value) {
        call(app, Method::GET, "/session/alerts", token, None).await
    }

    async fn ack(
        app: &Router,
        token: Option<&str>,
        request: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        call(
            app,
            Method::POST,
            "/session/alerts/acknowledge",
            token,
            Some(request),
        )
        .await
    }

    #[tokio::test]
    async fn named_operator_ack_is_shared_audited_once_and_not_a_command() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let audit = Arc::new(AuditLog::open(&path).unwrap());
        let (app, snapshots, mut commands) = app(ServerSecurity {
            tokens: Some(tokens()),
            audit: Some(audit),
        });
        assert_eq!(list(&app, None).await.0, StatusCode::UNAUTHORIZED);
        let (status, view) = list(&app, Some(VIEWER)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(view["session_id"], "test-session");
        assert_eq!(view["alerts"][0]["kind"], "valuation_unavailable");
        let req = serde_json::json!({
            "session_id": view["session_id"], "occurrence": view["alerts"][0]["occurrence"],
        });
        assert_eq!(
            ack(&app, Some(VIEWER), req.clone()).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            ack(&app, None, req.clone()).await.0,
            StatusCode::UNAUTHORIZED
        );
        let (a, b) = tokio::join!(
            ack(&app, Some(ALICE), req.clone()),
            ack(&app, Some(BOB), req.clone())
        );
        assert_eq!(a.0, StatusCode::OK);
        assert_eq!(b, a);
        let actor = a.1["acknowledgement"]["actor"].as_str().unwrap();
        assert!(matches!(actor, "alice" | "bob"));
        assert_eq!(list(&app, Some(VIEWER)).await.1["alerts"][0], a.1);
        let lines = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            lines
                .lines()
                .filter(|line| line.contains("shared_alert_acknowledged"))
                .count(),
            1
        );
        assert!(lines.contains(actor));
        assert!(!lines.contains(ALICE));
        assert!(!lines.contains(BOB));
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        snapshots.send_modify(|s| s.equity_priced = true);
        assert!(
            list(&app, Some(VIEWER)).await.1["alerts"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        snapshots.send_modify(|s| {
            s.equity_priced = false;
            s.timestamp = Utc::now();
        });
        let new_view = list(&app, Some(VIEWER)).await.1;
        assert_ne!(new_view["alerts"][0]["occurrence"], req["occurrence"]);
        assert!(new_view["alerts"][0]["acknowledgement"].is_null());
        assert_eq!(ack(&app, Some(ALICE), req).await.0, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn missing_audit_wrong_scope_and_legacy_or_open_auth_refuse_mutation() {
        let (router, _snapshots, _) = app(ServerSecurity {
            tokens: Some(tokens()),
            audit: None,
        });
        let (_, view) = list(&router, Some(ALICE)).await;
        let req = serde_json::json!({"session_id": "test-session", "occurrence": view["alerts"][0]["occurrence"]});
        assert_eq!(
            ack(&router, Some(ALICE), req.clone()).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let dir = tempfile::tempdir().unwrap();
        let audit = Arc::new(AuditLog::open(&dir.path().join("audit.jsonl")).unwrap());
        let (router, _snapshots, _) = app(ServerSecurity {
            tokens: Some(tokens()),
            audit: Some(audit.clone()),
        });
        let (_, view) = list(&router, Some(ALICE)).await;
        let wrong = serde_json::json!({"session_id": "other-session", "occurrence": view["alerts"][0]["occurrence"]});
        assert_eq!(
            ack(&router, Some(ALICE), wrong).await.0,
            StatusCode::CONFLICT
        );
        let (router, _snapshots, _) = app(ServerSecurity {
            tokens: Some(Arc::new(TokenSet::single(ALICE))),
            audit: Some(audit.clone()),
        });
        assert_eq!(
            ack(&router, Some(ALICE), req.clone()).await.0,
            StatusCode::FORBIDDEN
        );
        let (router, _snapshots, _) = app(ServerSecurity {
            tokens: None,
            audit: Some(audit),
        });
        assert_eq!(list(&router, None).await.0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            ack(&router, None, req).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
