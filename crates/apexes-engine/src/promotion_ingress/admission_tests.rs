// Exercise the actual axum routes, including cancellation before and
// after the boundary at which a durable operation becomes admitted.
use super::*;
use axum::body::{Body, Bytes};
use axum::http::{Method, Request};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;
use tower::ServiceExt;

fn request(path: &str, token: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .unwrap()
}

fn unread_body() -> Body {
    Body::from_stream(futures::stream::poll_fn(
        |_| -> std::task::Poll<Option<Result<Bytes, Infallible>>> {
            panic!("body should never be polled")
        },
    ))
}

fn pending_body(polled: Arc<Notify>) -> Body {
    Body::from_stream(futures::stream::poll_fn(
        move |_| -> std::task::Poll<Option<Result<Bytes, Infallible>>> {
            polled.notify_one();
            std::task::Poll::Pending
        },
    ))
}

async fn assert_refused(response: Response, expected: StatusCode) {
    assert_eq!(response.status(), expected);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert!(bytes.is_empty());
}

#[tokio::test(start_paused = true)]
async fn busy_body_reader_refuses_other_authorized_requests_before_polling() {
    let mock = Arc::new(Mock::default());
    let router = app(access(), mock.clone());
    let polled = Arc::new(Notify::new());
    let first = tokio::spawn(router.clone().oneshot(request(
        "/promotion/approve",
        ALICE,
        pending_body(polled.clone()),
    )));
    polled.notified().await;

    let response = router
        .clone()
        .oneshot(request("/promotion/activate", BOB, unread_body()))
        .await
        .unwrap();
    assert_refused(response, StatusCode::SERVICE_UNAVAILABLE).await;
    let response = router
        .clone()
        .oneshot(request("/promotion/approve", BOB, unread_body()))
        .await
        .unwrap();
    assert_refused(response, StatusCode::FORBIDDEN).await;
    let (status, _) = call(
        &router,
        Method::GET,
        "/promotion/selection",
        Some(ALICE),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(mock.calls.lock().unwrap().is_empty());

    tokio::time::advance(REQUEST_BODY_TIMEOUT + Duration::from_millis(1)).await;
    assert_refused(first.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
    assert!(mock.calls.lock().unwrap().is_empty());
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/promotion/approve",
            Some(ALICE),
            Some(approval().to_string())
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[tokio::test(start_paused = true)]
async fn body_deadline_is_absolute_not_extended_by_partial_chunks() {
    let mock = Arc::new(Mock::default());
    let router = app(access(), mock.clone());
    let body = Body::from_stream(futures::stream::unfold(0, |n| async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        Some((Ok::<_, Infallible>(Bytes::from_static(b" ")), n + 1))
    }));
    let started = tokio::time::Instant::now();
    let response = router
        .clone()
        .oneshot(request("/promotion/approve", ALICE, body))
        .await
        .unwrap();
    assert_refused(response, StatusCode::REQUEST_TIMEOUT).await;
    assert_eq!(started.elapsed(), REQUEST_BODY_TIMEOUT);
    assert!(mock.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn cancellation_before_complete_body_releases_slot_without_invoking_backend() {
    let mock = Arc::new(Mock::default());
    let router = app(access(), mock.clone());
    let polled = Arc::new(Notify::new());
    let waiter = tokio::spawn(router.clone().oneshot(request(
        "/promotion/activate",
        BOB,
        pending_body(polled.clone()),
    )));
    tokio::time::timeout(Duration::from_secs(2), polled.notified())
        .await
        .unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    assert!(mock.calls.lock().unwrap().is_empty());
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/promotion/activate",
            Some(BOB),
            Some(activation().to_string())
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn all_body_rejections_release_admission_and_redact_extractor_details() {
    let mock = Arc::new(Mock::default());
    let router = app(access(), mock.clone());
    for (body, expected) in [
        ("{".to_owned(), StatusCode::BAD_REQUEST),
        (
            "{\"private-field-secret\":true}".to_owned(),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            "x".repeat(MAX_REQUEST_BYTES + 1),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
    ] {
        let response = router
            .clone()
            .oneshot(request("/promotion/approve", ALICE, Body::from(body)))
            .await
            .unwrap();
        assert_refused(response, expected).await;
    }
    let no_content_type = Request::builder()
        .method(Method::POST)
        .uri("/promotion/approve")
        .header(header::AUTHORIZATION, format!("Bearer {ALICE}"))
        .body(Body::from(approval().to_string()))
        .unwrap();
    assert_refused(
        router.clone().oneshot(no_content_type).await.unwrap(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
    )
    .await;
    assert!(mock.calls.lock().unwrap().is_empty());
    assert_eq!(
        call(
            &router,
            Method::GET,
            "/promotion/selection",
            Some(ALICE),
            None
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[derive(Default)]
struct Controlled {
    calls: Mutex<Vec<String>>,
    entered: Notify,
    release: Notify,
    active: AtomicUsize,
    peak: AtomicUsize,
    finished: AtomicUsize,
}

impl Controlled {
    async fn operation(&self, name: String) {
        self.calls.lock().unwrap().push(name);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        self.finished.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl Backend for Controlled {
    async fn selection(&self) -> Result<Selection, IngressError> {
        self.operation("selection".into()).await;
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
        self.operation(format!("approve:{actor}:{}", request.operation))
            .await;
        Ok(Decision::Applied)
    }

    async fn activate(
        &self,
        actor: &str,
        request: ActivateRequest,
    ) -> Result<Decision, IngressError> {
        self.operation(format!("activate:{actor}:{}", request.operation))
            .await;
        Ok(Decision::Applied)
    }
}

async fn wait_for_entry(backend: &Controlled) {
    tokio::time::timeout(Duration::from_secs(2), backend.entered.notified())
        .await
        .unwrap();
}

async fn wait_for_free(admission: &Arc<tokio::sync::Semaphore>) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if admission.available_permits() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn canceling_admitted_mutation_does_not_release_permit_or_replay_it() {
    let backend = Arc::new(Controlled::default());
    let admission = Arc::new(tokio::sync::Semaphore::new(1));
    let router = app_with_admission(access(), backend.clone(), admission.clone());
    let first = tokio::spawn(router.clone().oneshot(request(
        "/promotion/approve",
        ALICE,
        Body::from(approval().to_string()),
    )));
    wait_for_entry(&backend).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert_eq!(admission.available_permits(), 0);
    for _ in 0..8 {
        assert_refused(
            router
                .clone()
                .oneshot(request("/promotion/activate", BOB, unread_body()))
                .await
                .unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
    }
    assert_eq!(
        backend.calls.lock().unwrap().as_slice(),
        ["approve:alice:approve-1"]
    );
    backend.release.notify_one();
    wait_for_free(&admission).await;
    assert_eq!(backend.finished.load(Ordering::SeqCst), 1);
    assert_eq!(backend.peak.load(Ordering::SeqCst), 1);
    // A subsequent explicit operation is admitted only after the earlier
    // backend finished, not after the HTTP waiter disappeared.
    backend.release.notify_one();
    assert_eq!(
        call(
            &router,
            Method::POST,
            "/promotion/activate",
            Some(BOB),
            Some(activation().to_string())
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(backend.finished.load(Ordering::SeqCst), 2);
    assert_eq!(backend.peak.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn canceled_selection_keeps_admission_until_its_verification_finishes() {
    let backend = Arc::new(Controlled::default());
    let admission = Arc::new(tokio::sync::Semaphore::new(1));
    let router = app_with_admission(access(), backend.clone(), admission.clone());
    let first = tokio::spawn(
        router.clone().oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/promotion/selection")
                .header(header::AUTHORIZATION, format!("Bearer {ALICE}"))
                .body(Body::empty())
                .unwrap(),
        ),
    );
    wait_for_entry(&backend).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert_refused(
        router
            .clone()
            .oneshot(request("/promotion/approve", ALICE, unread_body()))
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(backend.calls.lock().unwrap().as_slice(), ["selection"]);
    backend.release.notify_one();
    wait_for_free(&admission).await;
    assert_eq!(backend.finished.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn multiple_authorized_waiters_never_queue_backend_operations() {
    let backend = Arc::new(Controlled::default());
    let admission = Arc::new(tokio::sync::Semaphore::new(1));
    let router = app_with_admission(access(), backend.clone(), admission.clone());
    let first = tokio::spawn(router.clone().oneshot(request(
        "/promotion/activate",
        BOB,
        Body::from(activation().to_string()),
    )));
    wait_for_entry(&backend).await;
    let mut waiters = Vec::new();
    for _ in 0..32 {
        waiters.push(tokio::spawn(router.clone().oneshot(request(
            "/promotion/approve",
            ALICE,
            unread_body(),
        ))));
    }
    for waiter in waiters {
        assert_refused(
            waiter.await.unwrap().unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
    }
    backend.release.notify_one();
    assert_eq!(first.await.unwrap().unwrap().status(), StatusCode::OK);
    assert_eq!(
        backend.calls.lock().unwrap().as_slice(),
        ["activate:bob:activate-1"]
    );
    assert_eq!(backend.peak.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn admitted_backend_error_or_panic_never_claims_success_or_leaks_permit() {
    let admission = Arc::new(tokio::sync::Semaphore::new(1));
    let result = run_admitted(admission.clone().try_acquire_owned().unwrap(), async {
        Err::<Decision, _>(IngressError::JournalRefused)
    })
    .await;
    assert!(matches!(result, Err(IngressError::JournalRefused)));
    assert_eq!(admission.available_permits(), 1);
    let result = run_admitted::<Decision>(admission.clone().try_acquire_owned().unwrap(), async {
        panic!("fixture operation panicked");
    })
    .await;
    assert!(matches!(result, Err(IngressError::Unavailable)));
    assert_eq!(admission.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn incomplete_body_never_spawns_an_operation_even_when_other_waiter_times_out() {
    let backend = Arc::new(Controlled::default());
    let admission = Arc::new(tokio::sync::Semaphore::new(1));
    let router = app_with_admission(access(), backend.clone(), admission.clone());
    let polled = Arc::new(Notify::new());
    let first = tokio::spawn(router.clone().oneshot(request(
        "/promotion/approve",
        ALICE,
        pending_body(polled.clone()),
    )));
    polled.notified().await;
    assert_eq!(admission.available_permits(), 0);
    tokio::time::advance(REQUEST_BODY_TIMEOUT + Duration::from_millis(1)).await;
    assert_refused(first.await.unwrap().unwrap(), StatusCode::REQUEST_TIMEOUT).await;
    assert!(backend.calls.lock().unwrap().is_empty());
    assert_eq!(backend.finished.load(Ordering::SeqCst), 0);
    assert_eq!(admission.available_permits(), 1);
}
