//! Explicit authenticated ingress for the evidence-bound promotion journal.
//! A trusted local service configuration selects one intended release. HTTP
//! callers cannot supply paths, database addresses, runtime identity or actors.
use std::{
    collections::BTreeSet,
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use crate::{LaunchConfig, SessionMode, StrategyRef};
use apexes_research::ResearchStore;
use apexes_security::{Identity, Role, TokenSet};
use apexes_strategy_registry::{
    VersionStore,
    promotion::{
        Approval, Decision, PromotionAction, PromotionStore, ReleaseBinding, VerifiedRelease,
    },
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_REQUEST_BYTES: usize = 4096;
const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct PromotionAccess {
    tokens: Arc<TokenSet>,
    approvers: BTreeSet<String>,
    activators: BTreeSet<String>,
}

impl PromotionAccess {
    pub fn new(
        spec: &str,
        approvers: Vec<String>,
        activators: Vec<String>,
    ) -> Result<Self, &'static str> {
        let tokens =
            TokenSet::from_spec(spec).map_err(|_| "invalid named promotion credentials")?;
        // Validate the exact configured identity/role for every allowlisted name,
        // rather than accepting a typo or a viewer as an operator at startup.
        let mut operators = BTreeSet::new();
        for entry in spec
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
        {
            let mut parts = entry.splitn(3, ':');
            let (Some(_), Some(_), Some(token)) = (parts.next(), parts.next(), parts.next()) else {
                return Err("invalid named promotion credentials");
            };
            if let Some(identity) = tokens.identify(token)
                && identity.role == Role::Operator
            {
                operators.insert(identity.name.clone());
            }
        }
        let a: BTreeSet<_> = approvers.iter().cloned().collect();
        let b: BTreeSet<_> = activators.iter().cloned().collect();
        if a.is_empty()
            || b.is_empty()
            || a.len() != approvers.len()
            || b.len() != activators.len()
            || !a.is_disjoint(&b)
            || !a.is_subset(&operators)
            || !b.is_subset(&operators)
        {
            return Err("promotion requires disjoint nonempty named operator allowlists");
        }
        Ok(Self {
            tokens: Arc::new(tokens),
            approvers: a,
            activators: b,
        })
    }

    fn authorize(
        &self,
        headers: &HeaderMap,
        operation: Operation,
    ) -> Result<&Identity, StatusCode> {
        let identity = self
            .tokens
            .identify_headers(headers)
            .ok_or(StatusCode::UNAUTHORIZED)?;
        let allowed = match operation {
            Operation::Read => {
                self.approvers.contains(&identity.name) || self.activators.contains(&identity.name)
            }
            Operation::Approve => self.approvers.contains(&identity.name),
            Operation::Activate => self.activators.contains(&identity.name),
        };
        if identity.role != Role::Operator || !allowed {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(identity)
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Read,
    Approve,
    Activate,
}

#[derive(Debug, Clone, Serialize)]
struct Selection {
    release: ReleaseBinding,
    release_sha256: String,
    generation: u64,
    active_release_sha256: Option<String>,
    previous_release_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_scope: Option<crate::launch_config::PromotionAccountScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dataset_selection_sha256: Option<String>,
}

fn digest(binding: &ReleaseBinding) -> Result<String, &'static str> {
    let bytes = serde_json::to_vec(binding).map_err(|_| "release digest failed")?;
    let mut hash = Sha256::new();
    hash.update(b"apexes-promotion-control-v1\0");
    hash.update(bytes);
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ApproveRequest {
    operation: String,
    approval_id: String,
    reason: String,
    action: PromotionAction,
    expected_generation: u64,
    expires_at_ms: i64,
    release_sha256: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivateRequest {
    operation: String,
    approval_id: String,
    action: PromotionAction,
    expected_generation: u64,
    release_sha256: String,
}

fn valid_label(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}
fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl ApproveRequest {
    fn valid(&self) -> bool {
        valid_label(&self.operation)
            && valid_label(&self.approval_id)
            && valid_label(&self.reason)
            && valid_digest(&self.release_sha256)
    }
}
impl ActivateRequest {
    fn valid(&self) -> bool {
        valid_label(&self.operation)
            && valid_label(&self.approval_id)
            && valid_digest(&self.release_sha256)
    }
}

#[derive(Debug, Clone, Copy)]
enum IngressError {
    Unavailable,
    SelectionChanged,
    JournalRefused,
}

impl IngressError {
    fn status(self) -> StatusCode {
        match self {
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::SelectionChanged | Self::JournalRefused => StatusCode::CONFLICT,
        }
    }
}

#[async_trait::async_trait]
trait Backend: Send + Sync {
    async fn selection(&self) -> Result<Selection, IngressError>;
    async fn approve(&self, actor: &str, request: ApproveRequest)
    -> Result<Decision, IngressError>;
    async fn activate(
        &self,
        actor: &str,
        request: ActivateRequest,
    ) -> Result<Decision, IngressError>;
}

#[derive(Clone)]
struct App {
    backend: Arc<dyn Backend>,
    admission: Arc<tokio::sync::Semaphore>,
}

async fn authenticate(
    State(access): State<PromotionAccess>,
    mut request: Request,
    next: Next,
) -> Response {
    let operation = match request.uri().path() {
        "/promotion/selection" => Operation::Read,
        "/promotion/approve" => Operation::Approve,
        "/promotion/activate" => Operation::Activate,
        _ => return failure(StatusCode::NOT_FOUND),
    };
    match access.authorize(request.headers(), operation) {
        Ok(identity) => {
            request.extensions_mut().insert(identity.clone());
        }
        Err(status) => return failure(status),
    }
    next.run(request).await
}

fn app(access: PromotionAccess, backend: Arc<dyn Backend>) -> Router {
    app_with_admission(access, backend, Arc::new(tokio::sync::Semaphore::new(1)))
}

fn app_with_admission(
    access: PromotionAccess,
    backend: Arc<dyn Backend>,
    admission: Arc<tokio::sync::Semaphore>,
) -> Router {
    Router::new()
        .route("/promotion/selection", get(selection))
        .route("/promotion/approve", post(approve))
        .route("/promotion/activate", post(activate))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .route_layer(middleware::from_fn_with_state(access, authenticate))
        .with_state(App { backend, admission })
}

fn failure(status: StatusCode) -> Response {
    if status == StatusCode::UNAUTHORIZED {
        return apexes_security::unauthorized();
    }
    (status, [(header::CACHE_CONTROL, "no-store")]).into_response()
}
fn ok<T: Serialize>(value: T) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response()
}

impl App {
    /// Admission is before body extraction and never queues. A slow
    /// authenticated upload occupies at most one bounded body reader.
    fn admit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, StatusCode> {
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
    }
}

async fn read_body<T: serde::de::DeserializeOwned>(
    request: Request,
    app: &App,
) -> Result<T, StatusCode> {
    match tokio::time::timeout(REQUEST_BODY_TIMEOUT, Json::<T>::from_request(request, app)).await {
        Ok(Ok(Json(value))) => Ok(value),
        // Preserve the extractor's status, not its potentially sensitive
        // representation of the submitted data.
        Ok(Err(error)) => Err(error.status()),
        Err(_) => Err(StatusCode::REQUEST_TIMEOUT),
    }
}

/// After complete authentication, admission and parsing, the operation
/// owns its permit until it actually terminates. Cancellation of the
/// HTTP waiter must not release a still-running blocking verification
/// or ambiguous journal mutation. Journal IDs retain existing semantics.
async fn run_admitted<T: Send + 'static>(
    permit: tokio::sync::OwnedSemaphorePermit,
    operation: impl Future<Output = Result<T, IngressError>> + Send + 'static,
) -> Result<T, IngressError> {
    tokio::spawn(async move {
        let _permit = permit;
        operation.await
    })
    .await
    .map_err(|_| IngressError::Unavailable)?
}

async fn selection(State(app): State<App>) -> Response {
    let permit = match app.admit() {
        Ok(permit) => permit,
        Err(status) => return failure(status),
    };
    match run_admitted(permit, async move { app.backend.selection().await }).await {
        Ok(value) => ok(value),
        Err(error) => failure(error.status()),
    }
}

async fn approve(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    request: Request,
) -> Response {
    let permit = match app.admit() {
        Ok(permit) => permit,
        Err(status) => return failure(status),
    };
    let request = match read_body::<ApproveRequest>(request, &app).await {
        Ok(request) => request,
        Err(status) => return failure(status),
    };
    if !request.valid() {
        return failure(StatusCode::BAD_REQUEST);
    }
    match run_admitted(permit, async move {
        app.backend.approve(&identity.name, request).await
    })
    .await
    {
        Ok(decision) => ok(serde_json::json!({"journal_decision": decision})),
        Err(error) => failure(error.status()),
    }
}

async fn activate(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    request: Request,
) -> Response {
    let permit = match app.admit() {
        Ok(permit) => permit,
        Err(status) => return failure(status),
    };
    let request = match read_body::<ActivateRequest>(request, &app).await {
        Ok(request) => request,
        Err(status) => return failure(status),
    };
    if !request.valid() {
        return failure(StatusCode::BAD_REQUEST);
    }
    match run_admitted(permit, async move {
        app.backend.activate(&identity.name, request).await
    })
    .await
    {
        Ok(decision) => ok(serde_json::json!({"journal_decision": decision})),
        Err(error) => failure(error.status()),
    }
}

fn bounded_read(path: &Path, maximum: u64) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let file = std::fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("expected regular file"));
    }
    let mut bytes = Vec::new();
    file.take(maximum + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > maximum {
        return Err(std::io::Error::other("file exceeds size limit"));
    }
    Ok(bytes)
}

pub fn read_launch(path: &Path) -> Result<LaunchConfig, &'static str> {
    let bytes =
        bounded_read(path, MAX_CONFIG_BYTES).map_err(|_| "cannot read bounded launch config")?;
    serde_json::from_slice(&bytes).map_err(|_| "invalid launch configuration")
}

fn executable_identity(path: &Path) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("expected engine executable file"));
    }
    let mut hash = Sha256::new();
    std::io::copy(&mut file, &mut hash)?;
    Ok(format!("apexes-engine-sha256:{:x}", hash.finalize()))
}

struct JournalBackend {
    launch: LaunchConfig,
    engine: PathBuf,
    versions: VersionStore,
    store: PromotionStore,
}

impl JournalBackend {
    async fn verified(&self) -> Result<VerifiedRelease, IngressError> {
        let launch = self.launch.clone();
        let engine = self.engine.clone();
        let promotion = launch.promotion.as_ref().ok_or(IngressError::Unavailable)?;
        let version = self
            .versions
            .get_version(&promotion.strategy_name, promotion.version)
            .await
            .map_err(|_| IngressError::Unavailable)?;
        tokio::task::spawn_blocking(move || {
            launch.validate().map_err(|_| IngressError::Unavailable)?;
            let promotion = launch.promotion.as_ref().ok_or(IngressError::Unavailable)?;
            let StrategyRef::DriftScript { path } = &launch.strategy_ref else {
                return Err(IngressError::Unavailable);
            };
            let source =
                bounded_read(path, MAX_SOURCE_BYTES).map_err(|_| IngressError::Unavailable)?;
            if version.strategy_name != promotion.strategy_name
                || version.version != promotion.version
                || source != version.script_source.as_bytes()
            {
                return Err(IngressError::SelectionChanged);
            }
            let research = ResearchStore::open(&promotion.research_store_path)
                .map_err(|_| IngressError::Unavailable)?;
            let configuration = launch
                .promotion_configuration_bytes()
                .map_err(|_| IngressError::Unavailable)?;
            let runtime = executable_identity(&engine).map_err(|_| IngressError::Unavailable)?;
            let verified = VerifiedRelease::load(
                &research,
                &version,
                &configuration,
                &runtime,
                &promotion.validation_receipt_id,
            )
            .map_err(|_| IngressError::Unavailable)?;
            let crate::launch_config::SessionMode::Live { network, .. } = launch.mode else {
                return Err(IngressError::Unavailable);
            };
            crate::promotion_dataset::verify_release_dataset_selection(
                network, promotion, &research, &verified,
            )
            .map_err(|_| IngressError::Unavailable)?;
            Ok(verified)
        })
        .await
        .map_err(|_| IngressError::Unavailable)?
    }

    async fn exact(&self, expected: &str) -> Result<VerifiedRelease, IngressError> {
        let release = self.verified().await?;
        if digest(release.binding()).map_err(|_| IngressError::Unavailable)? != expected {
            return Err(IngressError::SelectionChanged);
        }
        Ok(release)
    }
}

fn decision(
    result: Result<Decision, apexes_strategy_registry::promotion::PromotionError>,
) -> Result<Decision, IngressError> {
    // Journal's durable Refused decision is a conflict; an uncertain database
    // outcome is unavailable, never an authorization. Exact-operation retry
    // is journal-idempotent and returns its historical decision.
    match result {
        Ok(Decision::Applied) => Ok(Decision::Applied),
        Ok(Decision::Refused) => Err(IngressError::JournalRefused),
        Err(_) => Err(IngressError::Unavailable),
    }
}

#[async_trait::async_trait]
impl Backend for JournalBackend {
    async fn selection(&self) -> Result<Selection, IngressError> {
        let release = self.verified().await?;
        let binding = release.binding();
        let snapshot = self
            .store
            .inspect(&binding.strategy)
            .await
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Selection {
            release: binding.clone(),
            release_sha256: digest(binding).map_err(|_| IngressError::Unavailable)?,
            generation: snapshot.generation,
            active_release_sha256: snapshot
                .active
                .as_ref()
                .map(digest)
                .transpose()
                .map_err(|_| IngressError::Unavailable)?,
            previous_release_sha256: snapshot
                .previous
                .as_ref()
                .map(digest)
                .transpose()
                .map_err(|_| IngressError::Unavailable)?,
            account_scope: self
                .launch
                .promotion_account_scope()
                .map_err(|_| IngressError::Unavailable)?,
            dataset_selection_sha256: self
                .launch
                .promotion
                .as_ref()
                .and_then(|p| p.dataset_selection.as_ref())
                .map(|s| s.selection_sha256.clone()),
        })
    }
    async fn approve(
        &self,
        actor: &str,
        request: ApproveRequest,
    ) -> Result<Decision, IngressError> {
        let release = self.exact(&request.release_sha256).await?;
        let approval = Approval {
            id: request.approval_id,
            approver: actor.to_owned(),
            reason: request.reason,
            action: request.action,
            expected_generation: request.expected_generation,
            expires_at_ms: request.expires_at_ms,
            release: release.binding().clone(),
        };
        decision(
            self.store
                .approve(&request.operation, &release, approval)
                .await,
        )
    }
    async fn activate(
        &self,
        actor: &str,
        request: ActivateRequest,
    ) -> Result<Decision, IngressError> {
        let release = self.exact(&request.release_sha256).await?;
        decision(
            self.store
                .activate(
                    &request.operation,
                    &request.approval_id,
                    actor,
                    request.action,
                    request.expected_generation,
                    &release,
                )
                .await,
        )
    }
}

/// Start with an independently selected, validated launch and engine binary.
/// Refuse startup without a verified release and an existing restricted
/// PostgreSQL promotion journal. No exchange credentials are resolved.
pub async fn build_promotion_app(
    access: PromotionAccess,
    launch: LaunchConfig,
    engine: PathBuf,
) -> Result<Router, &'static str> {
    launch.validate().map_err(|_| "launch validation failed")?;
    let promotion = launch
        .promotion
        .as_ref()
        .ok_or("promotion selection required")?;
    let SessionMode::Live {
        ems_postgres_url,
        network,
        ..
    } = &launch.mode
    else {
        return Err("live launch required");
    };
    promotion
        .require_dataset_selection(*network)
        .map_err(|_| "independent dataset selection required or invalid")?;
    promotion
        .require_exchange_account(*network)
        .map_err(|_| "independent exchange account commitment required or invalid")?;
    if !engine.is_absolute() {
        return Err("absolute engine path required");
    }
    let versions = VersionStore::connect_existing(&promotion.clickhouse_url);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '5s'")
                    .execute(&mut *connection)
                    .await?;
                sqlx::query("SET statement_timeout = '30s'")
                    .execute(&mut *connection)
                    .await?;
                Ok(())
            })
        })
        .connect(ems_postgres_url)
        .await
        .map_err(|_| "promotion journal unavailable")?;
    let store = PromotionStore::new_runtime(pool)
        .await
        .map_err(|_| "restricted promotion journal required")?;
    let backend = Arc::new(JournalBackend {
        launch,
        engine,
        versions,
        store,
    });
    backend
        .selection()
        .await
        .map_err(|_| "verified release unavailable")?;
    Ok(app(access, backend))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request},
    };
    use std::sync::Mutex;
    use tower::ServiceExt;

    const ALICE: &str = "alice-promotion-token-0001";
    const BOB: &str = "bob-promotion-token-0002";
    const VIEWER: &str = "viewer-promotion-token-0003";
    const OTHER: &str = "other-promotion-token-0004";

    fn spec() -> String {
        format!(
            "alice:operator:{ALICE},bob:operator:{BOB},viewer:viewer:{VIEWER},other:operator:{OTHER}"
        )
    }
    fn access() -> PromotionAccess {
        PromotionAccess::new(&spec(), vec!["alice".into()], vec!["bob".into()]).unwrap()
    }
    fn binding() -> ReleaseBinding {
        ReleaseBinding {
            strategy: "trend".into(),
            version: 2,
            source_hash: "source".into(),
            parameters: Default::default(),
            strategy_artifact: "strategy".into(),
            configuration_artifact: "config".into(),
            validation_plan: "plan".into(),
            validation_receipt: "receipt".into(),
            frozen_selection: "frozen".into(),
            holdout_dataset: "holdout".into(),
            runtime: "runtime".into(),
        }
    }
    fn approval() -> serde_json::Value {
        serde_json::json!({
            "operation": "approve-1", "approval_id": "approval-1",
            "reason": "reviewed evidence", "action": "promote",
            "expected_generation": 7, "expires_at_ms": 1_900_000_000_000_i64,
            "release_sha256": digest(&binding()).unwrap()
        })
    }
    fn activation() -> serde_json::Value {
        serde_json::json!({
            "operation": "activate-1", "approval_id": "approval-1",
            "action": "promote", "expected_generation": 7,
            "release_sha256": digest(&binding()).unwrap()
        })
    }

    #[derive(Default)]
    struct Mock {
        calls: Mutex<Vec<String>>,
        actions: Mutex<Vec<PromotionAction>>,
    }
    #[async_trait::async_trait]
    impl Backend for Mock {
        async fn selection(&self) -> Result<Selection, IngressError> {
            self.calls.lock().unwrap().push("selection".into());
            Ok(Selection {
                release: binding(),
                release_sha256: digest(&binding()).unwrap(),
                generation: 7,
                active_release_sha256: None,
                previous_release_sha256: None,
                account_scope: None,
                dataset_selection_sha256: None,
            })
        }
        async fn approve(
            &self,
            actor: &str,
            request: ApproveRequest,
        ) -> Result<Decision, IngressError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("approve:{actor}:{}", request.operation));
            self.actions.lock().unwrap().push(request.action);
            if request.release_sha256 != digest(&binding()).unwrap() {
                return Err(IngressError::SelectionChanged);
            }
            if request.expected_generation != 7 {
                return Err(IngressError::JournalRefused);
            }
            Ok(Decision::Applied)
        }
        async fn activate(
            &self,
            actor: &str,
            request: ActivateRequest,
        ) -> Result<Decision, IngressError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("activate:{actor}:{}", request.operation));
            self.actions.lock().unwrap().push(request.action);
            if request.release_sha256 != digest(&binding()).unwrap() {
                return Err(IngressError::SelectionChanged);
            }
            if request.expected_generation != 7 {
                return Err(IngressError::JournalRefused);
            }
            Ok(Decision::Applied)
        }
    }

    async fn call(
        router: &Router,
        method: Method,
        route: &str,
        token: Option<&str>,
        body: Option<String>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(method).uri(route);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let body = if let Some(body) = body {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(body)
        } else {
            Body::empty()
        };
        let response = router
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

    #[test]
    fn admission_requires_distinct_existing_named_operators() {
        for (approvers, activators) in [
            (vec![], vec!["bob"]),
            (vec!["alice"], vec!["alice"]),
            (vec!["alice", "alice"], vec!["bob"]),
            (vec!["viewer"], vec!["bob"]),
            (vec!["alice"], vec!["unknown"]),
        ] {
            assert!(
                PromotionAccess::new(
                    &spec(),
                    approvers.into_iter().map(str::to_owned).collect(),
                    activators.into_iter().map(str::to_owned).collect()
                )
                .is_err()
            );
        }
        assert!(PromotionAccess::new("", vec!["alice".into()], vec!["bob".into()]).is_err());
        assert!(
            PromotionAccess::new(
                &format!("alice:operator:{ALICE},bob:operator:{ALICE}"),
                vec!["alice".into()],
                vec!["bob".into()]
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn authentication_precedes_body_and_refuses_non_allowlisted_callers() {
        let mock = Arc::new(Mock::default());
        let router = app(access(), mock.clone());
        for token in [None, Some("wrong")] {
            assert_eq!(
                call(
                    &router,
                    Method::POST,
                    "/promotion/approve",
                    token,
                    Some("invalid JSON".into())
                )
                .await
                .0,
                StatusCode::UNAUTHORIZED
            );
        }
        for token in [VIEWER, OTHER, BOB] {
            assert_eq!(
                call(
                    &router,
                    Method::POST,
                    "/promotion/approve",
                    Some(token),
                    Some(approval().to_string())
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
        }
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/activate",
                Some(ALICE),
                Some(activation().to_string())
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &router,
                Method::GET,
                "/promotion/selection",
                Some(VIEWER),
                None
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert!(mock.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn selects_exact_binding_and_derives_actors_from_credentials() {
        let mock = Arc::new(Mock::default());
        let router = app(access(), mock.clone());
        let (status, selected) = call(
            &router,
            Method::GET,
            "/promotion/selection",
            Some(ALICE),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(selected["generation"], 7);
        assert_eq!(selected["release_sha256"], digest(&binding()).unwrap());
        let (status, body) = call(
            &router,
            Method::POST,
            "/promotion/approve",
            Some(ALICE),
            Some(approval().to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["journal_decision"], "applied");
        let (status, body) = call(
            &router,
            Method::POST,
            "/promotion/activate",
            Some(BOB),
            Some(activation().to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["journal_decision"], "applied");
        assert_eq!(
            *mock.calls.lock().unwrap(),
            [
                "selection",
                "approve:alice:approve-1",
                "activate:bob:activate-1"
            ]
        );
    }

    #[tokio::test]
    async fn refuses_actor_path_injection_malformed_digest_and_oversized_body() {
        let mock = Arc::new(Mock::default());
        let router = app(access(), mock.clone());
        for field in [
            "actor",
            "approver",
            "engine_path",
            "clickhouse_url",
            "runtime",
            "release",
        ] {
            let mut body = approval();
            body[field] = serde_json::json!("injected");
            assert_eq!(
                call(
                    &router,
                    Method::POST,
                    "/promotion/approve",
                    Some(ALICE),
                    Some(body.to_string())
                )
                .await
                .0,
                StatusCode::UNPROCESSABLE_ENTITY
            );
        }
        let mut body = activation();
        body["release_sha256"] = serde_json::json!("invalid");
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/activate",
                Some(BOB),
                Some(body.to_string())
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let mut body = approval();
        body["reason"] = serde_json::json!("x".repeat(MAX_REQUEST_BYTES));
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/approve",
                Some(ALICE),
                Some(body.to_string())
            )
            .await
            .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert!(mock.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn conflicts_never_claim_an_applied_decision() {
        let mock = Arc::new(Mock::default());
        let router = app(access(), mock.clone());
        let mut body = approval();
        body["release_sha256"] = serde_json::json!("0".repeat(64));
        let (status, response) = call(
            &router,
            Method::POST,
            "/promotion/approve",
            Some(ALICE),
            Some(body.to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(response.is_null());
        let mut body = activation();
        body["expected_generation"] = serde_json::json!(6);
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/activate",
                Some(BOB),
                Some(body.to_string())
            )
            .await
            .0,
            StatusCode::CONFLICT
        );
    }

    #[test]
    fn release_digest_binds_every_selection_and_runtime() {
        let original = binding();
        let expected = digest(&original).unwrap();
        assert!(valid_digest(&expected));
        assert_eq!(digest(&original.clone()).unwrap(), expected);
        let mut changed = original.clone();
        changed.version += 1;
        assert_ne!(digest(&changed).unwrap(), expected);
        let mut changed = original.clone();
        changed.runtime = "another".into();
        assert_ne!(digest(&changed).unwrap(), expected);
        let mut changed = original.clone();
        changed.validation_receipt = "another".into();
        assert_ne!(digest(&changed).unwrap(), expected);
        let mut changed = original;
        changed
            .parameters
            .insert("threshold".into(), rust_decimal::Decimal::ONE);
        assert_ne!(digest(&changed).unwrap(), expected);
    }

    #[tokio::test]
    async fn rollback_action_requires_separate_approver_and_activator_and_forwards_action() {
        let mock = Arc::new(Mock::default());
        let router = app(access(), mock.clone());

        let mut approve_body = approval();
        approve_body["operation"] = serde_json::json!("approve-rollback-1");
        approve_body["action"] = serde_json::json!("rollback");
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/approve",
                Some(BOB),
                Some(approve_body.to_string()),
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );

        let (status, body) = call(
            &router,
            Method::POST,
            "/promotion/approve",
            Some(ALICE),
            Some(approve_body.to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["journal_decision"], "applied");

        let mut activate_body = activation();
        activate_body["operation"] = serde_json::json!("activate-rollback-1");
        activate_body["action"] = serde_json::json!("rollback");
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/activate",
                Some(ALICE),
                Some(activate_body.to_string()),
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );

        let (status, body) = call(
            &router,
            Method::POST,
            "/promotion/activate",
            Some(BOB),
            Some(activate_body.to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["journal_decision"], "applied");

        let mut invalid_action = activation();
        invalid_action["action"] = serde_json::json!("force");
        assert_eq!(
            call(
                &router,
                Method::POST,
                "/promotion/activate",
                Some(BOB),
                Some(invalid_action.to_string()),
            )
            .await
            .0,
            StatusCode::UNPROCESSABLE_ENTITY
        );

        assert_eq!(
            mock.actions.lock().unwrap().as_slice(),
            &[PromotionAction::Rollback, PromotionAction::Rollback]
        );
    }

    #[test]
    fn file_bounds_and_executable_digest_use_actual_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("engine");
        std::fs::write(&file, b"engine").unwrap();
        assert_eq!(bounded_read(&file, 6).unwrap(), b"engine");
        assert!(bounded_read(&file, 5).is_err());
        assert!(bounded_read(directory.path(), 20).is_err());
        let expected = format!("apexes-engine-sha256:{:x}", Sha256::digest(b"engine"));
        assert_eq!(executable_identity(&file).unwrap(), expected);
        std::fs::write(&file, b"other engine").unwrap();
        assert_ne!(executable_identity(&file).unwrap(), expected);
    }
    mod admission_tests {
        include!("promotion_ingress/admission_tests.rs");
    }
}
