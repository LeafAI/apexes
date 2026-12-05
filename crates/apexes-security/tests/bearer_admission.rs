//! Public bearer admission contract tests; synthetic credentials only.

use apexes_security::{
    BearerToken, MAX_ACTOR_NAME_LEN, MAX_TOKEN_ENTRIES, MAX_TOKEN_LEN, MIN_TOKEN_LEN, Role,
    SHARED_IDENTITY, TokenSet, require_bearer, validate_config_token,
};
use axum::{
    Router,
    body::Body,
    http::{HeaderMap, HeaderValue, Request, StatusCode, header},
    routing::get,
};
use std::{env::VarError, ffi::OsString, sync::Arc};
use tower::ServiceExt;

const OPERATOR: &str = "operator-fixture-token:01";
const VIEWER: &str = "viewer-fixture-token:0002";
const UNKNOWN: &str = "unknown-fixture-token:03";

fn named() -> TokenSet {
    TokenSet::from_spec(&format!("first:operator:{OPERATOR},second:viewer:{VIEWER}")).unwrap()
}

fn headers(values: &[&str]) -> HeaderMap {
    let mut result = HeaderMap::new();
    for value in values {
        result.append(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
    }
    result
}

fn bearer(value: &str) -> String {
    format!("Bearer {value}")
}

fn rejected(values: &[&str]) {
    let headers = headers(values);
    for token in [OPERATOR, VIEWER] {
        assert!(!BearerToken::new(token).check_headers(&headers));
    }
    assert!(named().identify_headers(&headers).is_none());
}

#[test]
fn accepts_single_matching_credential_with_exact_identity() {
    for (token, name, role) in [
        (OPERATOR, "first", Role::Operator),
        (VIEWER, "second", Role::Viewer),
    ] {
        let value = bearer(token);
        let request = headers(&[&value]);
        assert!(BearerToken::new(token).check_headers(&request));
        let set = named();
        let identity = set.identify_headers(&request).unwrap();
        assert_eq!(identity.name, name);
        assert_eq!(identity.role, role);
    }
}

#[test]
fn preserves_scheme_and_surrounding_ascii_whitespace_contract() {
    let header = format!("Bearer  {OPERATOR} \t");
    assert!(BearerToken::new(OPERATOR).check_headers(&headers(&[&header])));
    assert_eq!(
        named().identify_headers(&headers(&[&header])).unwrap().name,
        "first"
    );
    for value in [
        format!("bearer {OPERATOR}"),
        format!("Basic {OPERATOR}"),
        format!("Bearer\t{OPERATOR}"),
        format!(" Bearer {OPERATOR}"),
        format!("Bearer {} {}", OPERATOR, VIEWER),
        "Bearer ".into(),
        "Bearer".into(),
    ] {
        rejected(&[&value]);
    }
    rejected(&[]);
}

#[test]
fn duplicate_values_fail_closed_in_every_order() {
    let values = [
        bearer(OPERATOR),
        bearer(VIEWER),
        bearer(UNKNOWN),
        "Basic fixture".into(),
        "Bearer ".into(),
    ];
    for a in &values {
        for b in &values {
            rejected(&[a, b]);
        }
    }
    rejected(&[&values[0], &values[1], &values[0]]);
}

#[test]
fn comma_joined_credentials_never_become_a_token() {
    for value in [
        format!("Bearer {OPERATOR},Bearer {VIEWER}"),
        format!("Bearer {OPERATOR}, {VIEWER}"),
        format!("Bearer {OPERATOR},"),
        format!("Bearer ,{OPERATOR}"),
    ] {
        rejected(&[&value]);
    }
    let token = format!("{OPERATOR},{VIEWER}");
    assert!(!BearerToken::new(&token).check_headers(&headers(&[&bearer(&token)])));
    assert!(validate_config_token(&token).is_err());
    assert!(TokenSet::from_values(Some(&token), None).is_err());
}

#[test]
fn opaque_header_bytes_are_refused() {
    let mut h = headers(&[&bearer(OPERATOR)]);
    h.append(
        header::AUTHORIZATION,
        HeaderValue::from_bytes(b"Bearer \xff").unwrap(),
    );
    assert!(!BearerToken::new(OPERATOR).check_headers(&h));
    assert!(named().identify_headers(&h).is_none());
    h.remove(header::AUTHORIZATION);
    h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_bytes(b"Bearer \xff").unwrap(),
    );
    assert!(!BearerToken::new(OPERATOR).check_headers(&h));
    assert!(named().identify_headers(&h).is_none());
}

#[test]
fn unrelated_repeated_headers_do_not_affect_authentication() {
    let mut h = headers(&[&bearer(OPERATOR)]);
    h.append(header::ACCEPT, HeaderValue::from_static("text/plain"));
    h.append(header::ACCEPT, HeaderValue::from_static("application/json"));
    assert!(BearerToken::new(OPERATOR).check_headers(&h));
    assert_eq!(named().identify_headers(&h).unwrap().name, "first");
}

#[test]
fn configured_length_bounds_and_request_bounds_are_distinct() {
    for length in [
        MIN_TOKEN_LEN,
        MIN_TOKEN_LEN + 1,
        MAX_TOKEN_LEN - 1,
        MAX_TOKEN_LEN,
    ] {
        let value = "a".repeat(length);
        validate_config_token(&value).unwrap();
        let raw = bearer(&value);
        assert!(BearerToken::new(&value).check_headers(&headers(&[&raw])));
        let set = TokenSet::from_values(Some(&value), None).unwrap().unwrap();
        assert_eq!(
            set.identify_headers(&headers(&[&raw])).unwrap().name,
            SHARED_IDENTITY
        );
    }
    for length in [0, MIN_TOKEN_LEN - 1, MAX_TOKEN_LEN + 1] {
        let value = "a".repeat(length);
        assert!(validate_config_token(&value).is_err());
        assert!(TokenSet::from_values(Some(&value), None).is_err());
    }
    let value = "a".repeat(MAX_TOKEN_LEN + 1);
    let h = headers(&[&bearer(&value)]);
    assert!(!BearerToken::new(&value).check_headers(&h));
    assert!(TokenSet::single(&value).identify_headers(&h).is_none());
    // Programmatic in-process fixtures remain usable.
    let h = headers(&["Bearer abc"]);
    assert!(BearerToken::new("abc").check_headers(&h));
    assert!(TokenSet::single("abc").identify_headers(&h).is_some());
}

#[test]
fn configuration_refuses_ambiguous_or_unrepresentable_credentials() {
    for value in [
        format!("{OPERATOR} {VIEWER}"),
        format!("{OPERATOR}\t"),
        format!("{OPERATOR}\n"),
        format!("{OPERATOR}\r"),
        format!("{OPERATOR}\0"),
        format!("{OPERATOR}é"),
        format!("{OPERATOR},"),
        format!("{OPERATOR}\u{7f}"),
    ] {
        let error = validate_config_token(&value).unwrap_err();
        assert!(!error.contains(OPERATOR));
        assert!(TokenSet::from_values(Some(&value), None).is_err());
    }
    validate_config_token(OPERATOR).unwrap();
}

#[test]
fn gateway_environment_absence_is_the_only_disabled_state() {
    assert!(
        BearerToken::from_env_value(Err(VarError::NotPresent))
            .unwrap()
            .is_none()
    );
    for value in [
        "",
        " ",
        "\t\n",
        "short",
        "fixture token with spaces",
        "invalid-token-fixture-é",
    ] {
        let error = BearerToken::from_env_value(Ok(value.into())).unwrap_err();
        assert!(!error.is_empty());
        if value.trim().len() >= MIN_TOKEN_LEN {
            assert!(!error.contains(value));
        }
    }
    let error = BearerToken::from_env_value(Err(VarError::NotUnicode(OsString::from(OPERATOR))))
        .unwrap_err();
    assert!(!error.contains(OPERATOR));
    let token = BearerToken::from_env_value(Ok(format!(" {OPERATOR} ")))
        .unwrap()
        .unwrap();
    assert!(token.verify(OPERATOR));
    assert!(!token.verify(VIEWER));
}

#[test]
fn synthetic_audit_identities_cannot_be_claimed_by_named_users() {
    for name in [SHARED_IDENTITY, "anonymous", "unauthenticated"] {
        for role in ["viewer", "operator"] {
            let error = TokenSet::from_spec(&format!("{name}:{role}:{OPERATOR}")).unwrap_err();
            assert!(error.contains("reserved"));
            assert!(!error.contains(OPERATOR));
        }
    }
    let set = TokenSet::from_spec(&format!("anonymous-user:viewer:{VIEWER}")).unwrap();
    assert_eq!(set.identify(VIEWER).unwrap().name, "anonymous-user");
}

#[test]
fn actor_name_bound_matches_audit_review_contract() {
    let name = "a".repeat(MAX_ACTOR_NAME_LEN);
    let set = TokenSet::from_spec(&format!("{name}:operator:{OPERATOR}")).unwrap();
    assert_eq!(set.identify(OPERATOR).unwrap().name, name);
    let long = "a".repeat(MAX_ACTOR_NAME_LEN + 1);
    assert!(TokenSet::from_spec(&format!("{long}:viewer:{VIEWER}")).is_err());
}

fn spec(entries: usize) -> String {
    (0..entries)
        .map(|n| format!("actor-{n}:viewer:fixture-credential-{n:05}"))
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn configured_identity_limit_includes_legacy_shared_identity() {
    let full = spec(MAX_TOKEN_ENTRIES);
    let set = TokenSet::from_spec(&full).unwrap();
    assert_eq!(set.len(), MAX_TOKEN_ENTRIES);
    assert_eq!(
        set.identify("fixture-credential-00000").unwrap().name,
        "actor-0"
    );
    assert!(TokenSet::from_spec(&spec(MAX_TOKEN_ENTRIES + 1)).is_err());
    assert!(TokenSet::from_values(Some(OPERATOR), Some(&full)).is_err());
    let combined = TokenSet::from_values(Some(OPERATOR), Some(&spec(MAX_TOKEN_ENTRIES - 1)))
        .unwrap()
        .unwrap();
    assert_eq!(combined.len(), MAX_TOKEN_ENTRIES);
    assert_eq!(combined.identify(OPERATOR).unwrap().name, SHARED_IDENTITY);
}

#[test]
fn excessive_whitespace_does_not_evade_specification_budget() {
    let value = format!(
        "{}{}",
        " ".repeat(MAX_TOKEN_ENTRIES * (MAX_TOKEN_LEN + MAX_ACTOR_NAME_LEN + 16)),
        spec(1)
    );
    assert!(TokenSet::from_spec(&value).is_err());
}

#[tokio::test]
async fn middleware_never_runs_handler_for_ambiguous_header() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let app = Router::new()
        .route(
            "/fixture",
            get(move || {
                let observed = observed.clone();
                async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    "ok"
                }
            }),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            Arc::new(BearerToken::new(OPERATOR)),
            require_bearer,
        ));
    for pair in [(OPERATOR, VIEWER), (VIEWER, OPERATOR), (OPERATOR, OPERATOR)] {
        let request = Request::get("/fixture")
            .header(header::AUTHORIZATION, bearer(pair.0))
            .header(header::AUTHORIZATION, bearer(pair.1))
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    let request = Request::get("/fixture")
        .header(header::AUTHORIZATION, bearer(OPERATOR))
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.oneshot(request).await.unwrap().status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
