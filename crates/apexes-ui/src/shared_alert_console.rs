//! Bounded read-only alert polling and explicitly requested acknowledgements.
//! Separate from the trading command socket. No optimistic mutation or retries.
use crate::{client::ConnectionStatus, operator::OperatorState};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    net::IpAddr,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

const POLL: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(2);
const FRESHNESS: Duration = Duration::from_secs(3);
const MAX_BODY: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    SnapshotChannelClosed,
    SnapshotFutureDated,
    SnapshotStale,
    EngineHalted,
    ManagedHealthDegraded,
    ValuationUnavailable,
    RecentOrderRejected,
    RiskLimitReached,
}
impl Kind {
    fn label(self) -> &'static str {
        match self {
            Self::SnapshotChannelClosed => "Snapshot channel closed",
            Self::SnapshotFutureDated => "Snapshot future dated",
            Self::SnapshotStale => "Snapshot stale",
            Self::EngineHalted => "Engine halted",
            Self::ManagedHealthDegraded => "Managed health degraded",
            Self::ValuationUnavailable => "Valuation unavailable",
            Self::RecentOrderRejected => "Recent order rejected",
            Self::RiskLimitReached => "Risk limit reached",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ack {
    actor: String,
    observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Alert {
    kind: Kind,
    occurrence: Uuid,
    first_observed_at: DateTime<Utc>,
    acknowledgement: Option<Ack>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct View {
    session_id: String,
    alerts: Vec<Alert>,
}

fn valid_label(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
fn valid_alert(alert: &Alert) -> bool {
    alert.occurrence.get_version_num() == 4
        && alert
            .acknowledgement
            .as_ref()
            .is_none_or(|ack| valid_label(&ack.actor) && ack.observed_at >= alert.first_observed_at)
}
impl View {
    fn valid(&self) -> bool {
        let mut ids = BTreeSet::new();
        let mut kinds = BTreeSet::new();
        valid_label(&self.session_id)
            && self.alerts.len() <= 8
            && self.alerts.iter().all(|alert| {
                valid_alert(alert) && ids.insert(alert.occurrence) && kinds.insert(alert.kind)
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    Config,
    Disconnected,
    Unauthorized,
    Forbidden,
    Conflict,
    Transport,
    Invalid,
    Http,
}
impl Failure {
    fn message(self) -> &'static str {
        match self {
            Self::Config => "Shared alerts require a token and a secure or loopback engine URL.",
            Self::Disconnected => "Session disconnected; shared alerts unavailable.",
            Self::Unauthorized => "Shared alert authentication refused.",
            Self::Forbidden => "Acknowledgement requires a named operator.",
            Self::Conflict => "Alert occurrence changed; review the refreshed list.",
            Self::Transport => "Alert request outcome unavailable; review the refreshed list.",
            Self::Invalid => "Unsupported or invalid shared alert response.",
            Self::Http => "Shared alert service unavailable.",
        }
    }
}

fn endpoint(ws: &str) -> Result<reqwest::Url, Failure> {
    let mut url = reqwest::Url::parse(ws).map_err(|_| Failure::Config)?;
    if url.path() != "/session/ws"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host_str().is_none()
    {
        return Err(Failure::Config);
    }
    let scheme = match url.scheme() {
        "wss" => "https",
        "ws" if url
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback()) =>
        {
            "http"
        }
        _ => return Err(Failure::Config),
    };
    url.set_scheme(scheme).map_err(|_| Failure::Config)?;
    url.set_path("/session/alerts");
    Ok(url)
}

struct Client {
    http: reqwest::Client,
    endpoint: reqwest::Url,
    authorization: reqwest::header::HeaderValue,
}
impl Client {
    fn new(ws: &str, token: Option<String>) -> Result<Self, Failure> {
        let endpoint = endpoint(ws)?;
        let token = token
            .filter(|value| !value.trim().is_empty())
            .ok_or(Failure::Config)?;
        let mut authorization =
            reqwest::header::HeaderValue::from_str(&apexes_security::bearer_header_value(&token))
                .map_err(|_| Failure::Config)?;
        authorization.set_sensitive(true);
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(TIMEOUT)
            .build()
            .map_err(|_| Failure::Config)?;
        Ok(Self {
            http,
            endpoint,
            authorization,
        })
    }

    async fn decode<T: serde::de::DeserializeOwned>(
        mut response: reqwest::Response,
    ) -> Result<T, Failure> {
        use reqwest::StatusCode;
        match response.status() {
            StatusCode::OK => {}
            StatusCode::UNAUTHORIZED => return Err(Failure::Unauthorized),
            StatusCode::FORBIDDEN => return Err(Failure::Forbidden),
            StatusCode::CONFLICT => return Err(Failure::Conflict),
            _ => return Err(Failure::Http),
        }
        if !response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.split(';').next() == Some("application/json"))
            || response
                .content_length()
                .is_some_and(|len| len > MAX_BODY as u64)
        {
            return Err(Failure::Invalid);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| Failure::Transport)? {
            if chunk.len() > MAX_BODY - bytes.len() {
                return Err(Failure::Invalid);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| Failure::Invalid)
    }

    async fn fetch(&self) -> Result<View, Failure> {
        let response = self
            .http
            .get(self.endpoint.clone())
            .header(reqwest::header::AUTHORIZATION, self.authorization.clone())
            .send()
            .await
            .map_err(|_| Failure::Transport)?;
        let view: View = Self::decode(response).await?;
        if !view.valid() {
            return Err(Failure::Invalid);
        }
        Ok(view)
    }

    async fn acknowledge(&self, command: &Command) -> Result<(), Failure> {
        let mut endpoint = self.endpoint.clone();
        endpoint.set_path("/session/alerts/acknowledge");
        let response = self
            .http
            .post(endpoint)
            .header(reqwest::header::AUTHORIZATION, self.authorization.clone())
            .json(&command.request)
            .send()
            .await
            .map_err(|_| Failure::Transport)?;
        let alert: Alert = Self::decode(response).await?;
        if !valid_alert(&alert)
            || alert.occurrence != command.request.occurrence
            || alert.kind != command.kind
            || alert.first_observed_at != command.first_observed_at
            || alert.acknowledgement.is_none()
        {
            return Err(Failure::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
struct Request {
    session_id: String,
    occurrence: Uuid,
}
#[derive(Debug, Clone)]
struct Command {
    request: Request,
    kind: Kind,
    first_observed_at: DateTime<Utc>,
    clicked_at: Instant,
}
impl Command {
    fn matches(&self, view: &View, now: Instant) -> bool {
        now.saturating_duration_since(self.clicked_at) <= FRESHNESS
            && view.session_id == self.request.session_id
            && view.alerts.iter().any(|alert| {
                alert.occurrence == self.request.occurrence
                    && alert.kind == self.kind
                    && alert.first_observed_at == self.first_observed_at
                    && alert.acknowledgement.is_none()
            })
    }
}

#[derive(Clone, Default)]
struct State {
    current: Option<(Instant, View)>,
    failure: Option<Failure>,
    notice: Option<&'static str>,
    busy: bool,
}
impl State {
    fn current(&self, session: &str, now: Instant) -> Option<&View> {
        let (at, view) = self.current.as_ref()?;
        (self.failure.is_none()
            && !self.busy
            && view.session_id == session
            && now.saturating_duration_since(*at) <= FRESHNESS)
            .then_some(view)
    }
    fn update(&mut self, result: Result<View, Failure>) {
        match result {
            Ok(view) => {
                self.current = Some((Instant::now(), view));
                self.failure = None;
            }
            Err(failure) => {
                self.current = None;
                self.failure = Some(failure);
            }
        }
        self.busy = false;
    }
}

async fn worker(
    client: Client,
    status: watch::Receiver<ConnectionStatus>,
    mut commands: mpsc::Receiver<Command>,
    output: watch::Sender<State>,
) {
    let mut state = State::default();
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = output.closed() => break,
            _ = tick.tick() => {
                let connected = *status.borrow() == ConnectionStatus::Connected && status.has_changed().is_ok();
                let result = if connected { client.fetch().await } else { Err(Failure::Disconnected) };
                if !matches!((&state.current, &result), (Some((_, previous)), Ok(next)) if previous.session_id == next.session_id) {
                    state.notice = None;
                }
                state.update(result);
                output.send_replace(state.clone());
            },
            command = commands.recv() => {
                let Some(command) = command else { break; };
                state.busy = true;
                output.send_replace(state.clone());
                let connected = *status.borrow() == ConnectionStatus::Connected && status.has_changed().is_ok();
                // Re-fetch before any mutation, do not forward a stale queued
                // click or an occurrence from a different process/session.
                let result = if connected {
                    match client.fetch().await {
                        Ok(view) if command.matches(&view, Instant::now())
                            && *status.borrow() == ConnectionStatus::Connected && status.has_changed().is_ok() =>
                            client.acknowledge(&command).await,
                        Ok(_) => Err(Failure::Conflict),
                        Err(error) => Err(error),
                    }
                } else { Err(Failure::Disconnected) };
                state.notice = Some(match result {
                    Ok(()) => "Acknowledgement accepted; refreshed server state below.",
                    Err(error) => error.message(),
                });
                state.update(if *status.borrow() == ConnectionStatus::Connected && status.has_changed().is_ok() {
                    client.fetch().await
                } else { Err(Failure::Disconnected) });
                output.send_replace(state.clone());
            },
        }
    }
}

/// One independent worker per open console. Closing the console drops it;
/// no queued or uncertain acknowledgement is retried.
pub struct SharedAlertConsole {
    state: watch::Receiver<State>,
    requests: mpsc::Sender<Command>,
    task: Option<tokio::task::JoinHandle<()>>,
    last_click: Option<Instant>,
}
impl Drop for SharedAlertConsole {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
impl SharedAlertConsole {
    pub fn spawn(
        runtime: &tokio::runtime::Handle,
        ws: &str,
        token: Option<String>,
        status: watch::Receiver<ConnectionStatus>,
    ) -> Self {
        let (output, state) = watch::channel(State::default());
        let (requests, commands) = mpsc::channel(1);
        let task = match Client::new(ws, token) {
            Ok(client) => Some(runtime.spawn(worker(client, status, commands, output))),
            Err(failure) => {
                output.send_replace(State {
                    failure: Some(failure),
                    ..State::default()
                });
                None
            }
        };
        Self {
            state,
            requests,
            task,
            last_click: None,
        }
    }

    pub fn render(&mut self, ui: &mut egui::Ui, operator: &OperatorState) {
        ui.collapsing("Shared engine alerts (audited)", |ui| {
            let state = self.state.borrow().clone();
            let now = Instant::now();
            let session = operator
                .snapshot
                .as_ref()
                .and_then(|s| s.identity.as_ref())
                .filter(|identity| matches!(identity.mode.as_str(), "live" | "paper"))
                .map(|identity| identity.session_id.as_str());
            if state.busy {
                ui.label("Checking acknowledgement with engine…");
                return;
            }
            if operator.connection != ConnectionStatus::Connected {
                ui.label(Failure::Disconnected.message());
                return;
            }
            let Some(view) = session.and_then(|session| state.current(session, now)) else {
                ui.label(state.failure.map_or(
                    "Shared alerts waiting for current session evidence.",
                    Failure::message,
                ));
                return;
            };
            if let Some(notice) = state.notice {
                ui.label(notice);
            }
            if view.alerts.is_empty() {
                ui.label("No observed shared alerts.");
            }
            ui.label("Shared acknowledgements do not clear alerts or release trading controls.");
            let can_acknowledge = operator.can_command()
                && operator.status.as_ref().is_some_and(|status| {
                    valid_label(&status.actor)
                        && status.actor != apexes_security::SHARED_IDENTITY
                        && status.actor != "unauthenticated"
                });
            if !can_acknowledge {
                ui.label("Read-only: acknowledgement requires a named operator.");
            }
            let cooling_down = self
                .last_click
                .is_some_and(|at| now.saturating_duration_since(at) < FRESHNESS);
            for alert in &view.alerts {
                ui.horizontal_wrapped(|ui| {
                    ui.label(alert.kind.label());
                    ui.label(alert.first_observed_at.to_rfc3339());
                    if let Some(ack) = &alert.acknowledgement {
                        ui.label(format!(
                            "Acknowledged by {} at {}",
                            ack.actor,
                            ack.observed_at.to_rfc3339()
                        ));
                    } else if ui
                        .add_enabled(
                            can_acknowledge && !cooling_down,
                            egui::Button::new("Acknowledge on engine"),
                        )
                        .clicked()
                    {
                        let command = Command {
                            request: Request {
                                session_id: view.session_id.clone(),
                                occurrence: alert.occurrence,
                            },
                            kind: alert.kind,
                            first_observed_at: alert.first_observed_at,
                            clicked_at: now,
                        };
                        if self.requests.try_send(command).is_ok() {
                            self.last_click = Some(now);
                        }
                    }
                });
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        http::{HeaderMap, StatusCode},
        routing::{get, post},
    };
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex};

    fn alert() -> Value {
        json!({"kind":"engine_halted","occurrence":Uuid::new_v4(),"first_observed_at":"2026-12-07T10:00:00Z","acknowledgement":null})
    }
    fn view(alert: Value) -> Value {
        json!({"session_id":"session-a","alerts":[alert]})
    }
    fn parse(value: Value) -> View {
        serde_json::from_value(value).unwrap()
    }
    fn command(view: &View) -> Command {
        let alert = &view.alerts[0];
        Command {
            request: Request {
                session_id: view.session_id.clone(),
                occurrence: alert.occurrence,
            },
            kind: alert.kind,
            first_observed_at: alert.first_observed_at,
            clicked_at: Instant::now(),
        }
    }

    #[test]
    fn url_conversion_refuses_credential_redirect_and_cleartext_remote() {
        assert_eq!(
            endpoint("ws://127.0.0.1:1234/session/ws").unwrap().as_str(),
            "http://127.0.0.1:1234/session/alerts"
        );
        assert_eq!(
            endpoint("wss://example.org/session/ws").unwrap().as_str(),
            "https://example.org/session/alerts"
        );
        for url in [
            "ws://example.org/session/ws",
            "ws://localhost:1234/session/ws",
            "ws://user@127.0.0.1/session/ws",
            "ws://127.0.0.1/session/ws?token=x",
            "ws://127.0.0.1/session/ws#x",
            "http://127.0.0.1/session/ws",
            "ws://127.0.0.1/other",
        ] {
            assert!(endpoint(url).is_err(), "{url}");
        }
        assert!(Client::new("ws://127.0.0.1/session/ws", None).is_err());
    }
    #[test]
    fn strict_schema_duplicate_occurrences_and_actors() {
        let a = alert();
        assert!(parse(view(a.clone())).valid());
        assert!(!parse(json!({"session_id":"session-a","alerts":[a.clone(),a.clone()]})).valid());
        let mut changed = a.clone();
        changed["occurrence"] = json!(Uuid::nil());
        assert!(!parse(view(changed)).valid());
        let mut changed = a.clone();
        changed["acknowledgement"] = json!({"actor":"", "observed_at":"2026-12-07T10:00:01Z"});
        assert!(!parse(view(changed)).valid());
        let mut changed = a;
        changed["kind"] = json!("unknown");
        assert!(serde_json::from_value::<View>(view(changed)).is_err());
    }
    #[test]
    fn stale_or_wrong_session_never_current_and_click_is_exact() {
        let view = parse(view(alert()));
        let now = Instant::now();
        let mut state = State {
            current: Some((now, view.clone())),
            ..State::default()
        };
        assert!(state.current("session-a", now).is_some());
        assert!(state.current("session-b", now).is_none());
        assert!(
            state
                .current("session-a", now + FRESHNESS + Duration::from_nanos(1))
                .is_none()
        );
        let command = command(&view);
        assert!(command.matches(&view, now));
        assert!(!command.matches(&view, now + FRESHNESS + Duration::from_secs(1)));
        let mut changed = view.clone();
        changed.alerts[0].occurrence = Uuid::new_v4();
        assert!(!command.matches(&changed, now));
        state.update(Err(Failure::Transport));
        assert!(state.current("session-a", now).is_none());
    }

    #[tokio::test]
    async fn actual_http_poll_ack_receipt_and_conflict() {
        let current = Arc::new(Mutex::new(alert()));
        let received = Arc::new(Mutex::new(Vec::<Value>::new()));
        let app = Router::new()
            .route(
                "/session/alerts",
                get({
                    let current = current.clone();
                    move |headers: HeaderMap| {
                        let current = current.clone();
                        async move {
                            assert_eq!(headers["authorization"], "Bearer test-token-123456");
                            Json(view(current.lock().unwrap().clone()))
                        }
                    }
                }),
            )
            .route(
                "/session/alerts/acknowledge",
                post({
                    let current = current.clone();
                    let received = received.clone();
                    move |headers: HeaderMap, Json(request): Json<Value>| {
                        let current = current.clone();
                        let received = received.clone();
                        async move {
                            assert_eq!(headers["authorization"], "Bearer test-token-123456");
                            received.lock().unwrap().push(request.clone());
                            let mut alert = current.lock().unwrap();
                            if request["session_id"] != "session-a"
                                || request["occurrence"] != alert["occurrence"]
                            {
                                return (StatusCode::CONFLICT, Json(json!(null)));
                            }
                            alert["acknowledgement"] =
                                json!({"actor":"operator","observed_at":"2026-12-07T10:01:00Z"});
                            (StatusCode::OK, Json(alert.clone()))
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/session/ws", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = Client::new(&url, Some("test-token-123456".into())).unwrap();
        let initial = client.fetch().await.unwrap();
        let request = command(&initial);
        client.acknowledge(&request).await.unwrap();
        assert_eq!(
            client.fetch().await.unwrap().alerts[0]
                .acknowledgement
                .as_ref()
                .unwrap()
                .actor,
            "operator"
        );
        assert_eq!(received.lock().unwrap().len(), 1);
        *current.lock().unwrap() = alert();
        assert_eq!(client.acknowledge(&request).await, Err(Failure::Conflict));
        assert_eq!(received.lock().unwrap().len(), 2);

        // Exercise the actual asynchronous worker, not just the HTTP
        // functions: stale queued clicks must never reach the POST route.
        let (status_tx, status_rx) = watch::channel(ConnectionStatus::Connected);
        let (requests, commands) = mpsc::channel(1);
        let (output, mut snapshots) = watch::channel(State::default());
        let task = tokio::spawn(worker(client, status_rx, commands, output));
        let fresh = tokio::time::timeout(
            Duration::from_secs(3),
            snapshots.wait_for(|state| state.current.is_some()),
        )
        .await
        .unwrap()
        .unwrap()
        .current
        .as_ref()
        .unwrap()
        .1
        .clone();
        let mut stale = command(&fresh);
        stale.clicked_at = stale
            .clicked_at
            .checked_sub(FRESHNESS + Duration::from_secs(1))
            .unwrap();
        requests.send(stale).await.unwrap();
        drop(
            tokio::time::timeout(
                Duration::from_secs(3),
                snapshots.wait_for(|state| {
                    state.notice == Some(Failure::Conflict.message()) && !state.busy
                }),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert_eq!(received.lock().unwrap().len(), 2);

        requests.send(command(&fresh)).await.unwrap();
        drop(
            tokio::time::timeout(
                Duration::from_secs(3),
                snapshots.wait_for(|state| {
                    state
                        .current
                        .as_ref()
                        .is_some_and(|(_, view)| view.alerts[0].acknowledgement.is_some())
                        && !state.busy
                }),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert_eq!(received.lock().unwrap().len(), 3);

        status_tx.send(ConnectionStatus::Disconnected).unwrap();
        drop(
            tokio::time::timeout(
                Duration::from_secs(3),
                snapshots.wait_for(|state| state.failure == Some(Failure::Disconnected)),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert!(snapshots.borrow().current.is_none());
        requests.send(command(&fresh)).await.unwrap();
        drop(
            tokio::time::timeout(
                Duration::from_secs(3),
                snapshots.wait_for(|state| {
                    state.notice == Some(Failure::Disconnected.message()) && !state.busy
                }),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        status_tx.send(ConnectionStatus::Connected).unwrap();
        drop(
            tokio::time::timeout(
                Duration::from_secs(3),
                snapshots.wait_for(|state| state.current.is_some()),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert_eq!(received.lock().unwrap().len(), 3);
        drop(requests);
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
        server.abort();
    }
}
