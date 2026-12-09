//! Minimal read-only fleet monitoring projection. Never forwards commands.
use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

const MAX_AGE: TimeDelta = TimeDelta::seconds(5);

#[derive(Serialize)]
struct Observation {
    schema_version: u32,
    session_id: String,
    mode: String,
    network: Option<String>,
    strategy: String,
    equity_currency: Option<String>,
    observed_at: DateTime<Utc>,
    snapshot_at: DateTime<Utc>,
    snapshot_state: &'static str,
    halted: Option<bool>,
    blocks_submissions: Option<bool>,
    health_phase: Option<String>,
    equity_priced: bool,
    equity: Option<String>,
    account_pnl: Option<String>,
    strategy_pnl: Option<String>,
}

fn bounded(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

fn currency(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 32
        && value
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn project(
    snapshot: &SessionSnapshot,
    closed: bool,
    switch: Option<&KillSwitch>,
    now: DateTime<Utc>,
) -> Option<Observation> {
    if snapshot.is_placeholder() {
        return None;
    }
    let identity = snapshot.identity.as_ref()?;
    if !bounded(&identity.session_id)
        || !bounded(&identity.strategy)
        || !matches!(
            (identity.mode.as_str(), identity.network.as_deref()),
            ("paper", None) | ("live", Some("mainnet" | "testnet" | "demo"))
        )
    {
        return None;
    }
    let freshness = if closed {
        "closed"
    } else if snapshot.timestamp > now {
        "future"
    } else if now - snapshot.timestamp > MAX_AGE {
        "stale"
    } else {
        "fresh"
    };
    let denomination = identity
        .equity_currency
        .as_ref()
        .filter(|value| currency(value))
        .cloned();
    let priced = freshness == "fresh" && snapshot.equity_priced && denomination.is_some();
    let evaluation = snapshot.evaluation.as_ref().filter(|_| priced);
    let health = switch.map(KillSwitch::health_observation);
    Some(Observation {
        schema_version: 1,
        session_id: identity.session_id.clone(),
        mode: identity.mode.clone(),
        network: identity.network.clone(),
        strategy: identity.strategy.clone(),
        equity_currency: denomination,
        observed_at: now,
        snapshot_at: snapshot.timestamp,
        snapshot_state: freshness,
        halted: health.map(|h| h.kill_switch_engaged),
        blocks_submissions: health.map(|h| h.blocks_submissions),
        health_phase: health.and_then(|h| h.phase).map(|p| format!("{p:?}")),
        equity_priced: priced,
        equity: priced.then(|| snapshot.equity.to_string()),
        account_pnl: evaluation.map(|e| e.total_pnl.to_string()),
        strategy_pnl: evaluation.map(|e| e.strategy_pnl.to_string()),
    })
}

pub(super) async fn observe(
    State(state): State<AppState>,
    Extension(identity): Extension<Identity>,
) -> Response {
    // Unlike the optional-auth WS development surface, this endpoint
    // explicitly requires a configured named viewer/operator.
    if state.security.tokens.is_none() || identity.name == apexes_security::SHARED_IDENTITY {
        return StatusCode::FORBIDDEN.into_response();
    }
    let closed = state.snapshot_rx.has_changed().is_err();
    match project(
        &state.snapshot_rx.borrow(),
        closed,
        state.kill_switch.as_deref(),
        Utc::now(),
    ) {
        Some(view) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(view)).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::{ControlHandle, SessionIdentity};
    use axum::body::{Body, to_bytes};
    use rust_decimal::Decimal;
    use tower::ServiceExt;

    fn snapshot(now: DateTime<Utc>) -> SessionSnapshot {
        serde_json::from_value(serde_json::json!({
            "positions": {}, "balances": {}, "equity": "123.45",
            "realized_pnl": {}, "margin_status": {}, "params": {},
            "paused": false, "timestamp": now,
            "identity": SessionIdentity {
                session_id: "alpha".into(), mode: "paper".into(),
                network: None, strategy: "drift".into(), fee_label: None,
                equity_currency: Some("USDT".into()),
            },
            "equity_priced": true,
        }))
        .unwrap()
    }

    #[test]
    fn projection_never_exposes_unpriced_stale_future_or_closed_financials() {
        let now = Utc::now();
        let mut s = snapshot(now - MAX_AGE);
        let view = project(&s, false, None, now).unwrap();
        assert_eq!(view.snapshot_state, "fresh");
        assert_eq!(view.equity.as_deref(), Some("123.45"));
        assert_eq!(view.account_pnl, None);
        assert_eq!(view.halted, None);
        for (time, closed, expected) in [
            (now - MAX_AGE - TimeDelta::nanoseconds(1), false, "stale"),
            (now + TimeDelta::nanoseconds(1), false, "future"),
            (now, true, "closed"),
        ] {
            s.timestamp = time;
            let view = project(&s, closed, None, now).unwrap();
            assert_eq!(view.snapshot_state, expected);
            assert!(!view.equity_priced);
            assert!(view.equity.is_none());
        }
        s.timestamp = now;
        s.equity_priced = false;
        assert!(project(&s, false, None, now).unwrap().equity.is_none());
        s.equity_priced = true;
        s.identity.as_mut().unwrap().equity_currency = None;
        assert!(project(&s, false, None, now).unwrap().equity.is_none());
        s.identity.as_mut().unwrap().mode = "backtest".into();
        assert!(project(&s, false, None, now).is_none());
    }

    #[tokio::test]
    async fn named_viewer_only_read_surface_and_health_projection() {
        let (_handle, command_tx, snapshot_rx) =
            ControlHandle::new(std::time::Duration::from_secs(1), snapshot(Utc::now()));
        let (stop_tx, _stop_rx) = oneshot::channel();
        let switch = Arc::new(KillSwitch::managed());
        let app = build_app_secured(
            command_tx,
            snapshot_rx,
            stop_tx,
            Some(switch.clone()),
            ServerSecurity {
                tokens: Some(Arc::new(
                    TokenSet::from_spec("reader:viewer:viewer-token-0123456789").unwrap(),
                )),
                audit: None,
            },
        );
        let request = |method, token: Option<&str>| {
            let mut b = Request::builder()
                .method(method)
                .uri("/session/observation");
            if let Some(token) = token {
                b = b.header(header::AUTHORIZATION, format!("Bearer {token}"));
            }
            b.body(Body::empty()).unwrap()
        };
        assert_eq!(
            app.clone()
                .oneshot(request("GET", None))
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            app.clone()
                .oneshot(request("POST", Some("viewer-token-0123456789")))
                .await
                .unwrap()
                .status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        let response = app
            .clone()
            .oneshot(request("GET", Some("viewer-token-0123456789")))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(value["session_id"], "alpha");
        assert_eq!(value["health_phase"], "Initializing");
        assert_eq!(value["blocks_submissions"], true);
        assert_eq!(value["equity"], Decimal::new(12345, 2).to_string());
        assert!(value.get("balances").is_none());
        switch.engage("private detail");
        let response = app
            .oneshot(request("GET", Some("viewer-token-0123456789")))
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["halted"], true);
        assert!(!String::from_utf8_lossy(&body).contains("private detail"));
    }

    #[tokio::test]
    async fn placeholder_snapshot_and_shared_token_are_refused() {
        let now = Utc::now();
        let placeholder = snapshot(chrono::DateTime::UNIX_EPOCH);
        assert!(placeholder.is_placeholder());
        assert!(project(&placeholder, false, None, now).is_none());

        let (_handle, command_tx, snapshot_rx) =
            ControlHandle::new(std::time::Duration::from_secs(1), placeholder);
        let (stop_tx, _stop_rx) = oneshot::channel();
        let app = build_app_secured(
            command_tx,
            snapshot_rx,
            stop_tx,
            None,
            ServerSecurity {
                tokens: Some(Arc::new(
                    TokenSet::from_values(
                        Some("shared-operator-token-0123456789"),
                        Some("reader:viewer:viewer-token-0123456789"),
                    )
                    .unwrap()
                    .unwrap(),
                )),
                audit: None,
            },
        );
        let request = |token: &str| {
            Request::builder()
                .method("GET")
                .uri("/session/observation")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap()
        };
        assert_eq!(
            app.clone()
                .oneshot(request("shared-operator-token-0123456789"))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            app.oneshot(request("viewer-token-0123456789"))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
