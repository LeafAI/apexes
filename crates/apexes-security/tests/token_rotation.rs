//! Explicit startup-only overlap for named control identities.
use apexes_security::{MAX_ACTOR_NAME_LEN, MAX_TOKEN_ENTRIES, MAX_TOKEN_LEN, Role, TokenSet};
use axum::http::{HeaderMap, HeaderValue, header};
use std::process::Command;

const ALICE: &str = "alice-fixture-primary-001";
const BOB: &str = "bob-fixture-primary-002";
const ALICE_NEXT: &str = "alice-fixture-next:0003";
const BOB_NEXT: &str = "bob-fixture-next:00004";
const SHARED: &str = "legacy-fixture-token-005";
const UNKNOWN: &str = "unknown-fixture-token-06";

fn primary() -> String {
    format!("alice:operator:{ALICE},bob:viewer:{BOB}")
}

fn rotations() -> String {
    format!("alice:{ALICE_NEXT},bob:{BOB_NEXT}")
}

fn admitted() -> TokenSet {
    TokenSet::from_values_with_rotation(Some(SHARED), Some(&primary()), Some(&rotations()))
        .unwrap()
        .unwrap()
}

fn assert_actor(set: &TokenSet, token: &str, name: &str, role: Role) {
    let identity = set.identify(token).unwrap();
    assert_eq!(identity.name, name);
    assert_eq!(identity.role, role);
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    assert_eq!(set.identify_headers(&headers), Some(identity));
}

#[test]
fn both_credentials_have_exact_original_identity_and_role() {
    let set = admitted();
    assert_eq!(set.len(), 5);
    for token in [ALICE, ALICE_NEXT] {
        assert_actor(&set, token, "alice", Role::Operator);
    }
    for token in [BOB, BOB_NEXT] {
        assert_actor(&set, token, "bob", Role::Viewer);
        assert!(!set.identify(token).unwrap().role.can_command());
    }
    assert_actor(&set, SHARED, "shared", Role::Operator);
    assert!(set.identify(UNKNOWN).is_none());
}

#[test]
fn primary_selection_without_overlap_is_unchanged() {
    let set = TokenSet::from_values_with_rotation(None, Some(&primary()), None)
        .unwrap()
        .unwrap();
    assert_eq!(set.len(), 2);
    assert_actor(&set, ALICE, "alice", Role::Operator);
    assert_actor(&set, BOB, "bob", Role::Viewer);
    assert!(set.identify(ALICE_NEXT).is_none());
    assert!(set.identify(BOB_NEXT).is_none());
    assert!(
        TokenSet::from_values_with_rotation(None, None, None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn final_startup_removes_old_credentials_and_retains_attribution() {
    let next = format!("alice:operator:{ALICE_NEXT},bob:viewer:{BOB_NEXT}");
    let final_set = TokenSet::from_values_with_rotation(Some(SHARED), Some(&next), None)
        .unwrap()
        .unwrap();
    assert_eq!(final_set.len(), 3);
    assert_actor(&final_set, ALICE_NEXT, "alice", Role::Operator);
    assert_actor(&final_set, BOB_NEXT, "bob", Role::Viewer);
    assert!(final_set.identify(ALICE).is_none());
    assert!(final_set.identify(BOB).is_none());
    assert_actor(&final_set, SHARED, "shared", Role::Operator);
}

#[test]
fn overlap_never_creates_an_identity_or_changes_a_role() {
    for spec in [
        format!("unknown:{UNKNOWN}"),
        format!("shared:{UNKNOWN}"),
        format!("anonymous:{UNKNOWN}"),
        format!("unauthenticated:{UNKNOWN}"),
        format!("Alice:{UNKNOWN}"),
        format!(" alice:{UNKNOWN}"),
        format!("alice :{UNKNOWN}"),
        format!("bob:operator:{ALICE}"),
    ] {
        let result =
            TokenSet::from_values_with_rotation(Some(SHARED), Some(&primary()), Some(&spec));
        // A token can itself contain colons, including strings that look
        // like role names. That never changes the inherited role.
        if spec.starts_with("bob:operator:") {
            let set = result.unwrap().unwrap();
            assert_actor(&set, &format!("operator:{ALICE}"), "bob", Role::Viewer);
        } else {
            assert!(result.is_err());
        }
    }
}

#[test]
fn rotation_without_named_primary_fails_closed() {
    let overlap = rotations();
    for primary in [None, Some(SHARED)] {
        assert!(TokenSet::from_values_with_rotation(primary, None, Some(&overlap)).is_err());
    }
    assert!(TokenSet::from_values_with_rotation(None, Some(""), Some(&overlap)).is_err());
}

#[test]
fn empty_malformed_or_invalid_token_spec_is_not_absent() {
    let too_long = format!("alice:{}", "a".repeat(MAX_TOKEN_LEN + 1));
    for spec in [
        "".into(),
        " ".into(),
        ",".into(),
        "alice".into(),
        "alice:".into(),
        "alice:short".into(),
        format!("alice:{ALICE_NEXT},"),
        format!(",alice:{ALICE_NEXT}"),
        format!("alice:{ALICE_NEXT},,bob:{BOB_NEXT}"),
        format!("alice:{ALICE_NEXT} "),
        format!("alice: {ALICE_NEXT}"),
        format!("alice:{ALICE_NEXT}\n"),
        format!("alice:{ALICE_NEXT}\t"),
        "alice:non-ascii-fixture-é".into(),
        too_long,
    ] {
        let error =
            TokenSet::from_values_with_rotation(None, Some(&primary()), Some(&spec)).unwrap_err();
        assert!(!error.is_empty());
        for value in [ALICE, BOB, ALICE_NEXT, BOB_NEXT] {
            assert!(!error.contains(value));
        }
    }
}

#[test]
fn duplicate_credentials_across_all_primary_and_overlap_entries_refused() {
    for spec in [
        format!("alice:{ALICE}"),
        format!("alice:{BOB}"),
        format!("alice:{SHARED}"),
        format!("alice:{ALICE_NEXT},bob:{ALICE_NEXT}"),
        format!("alice:{ALICE_NEXT},alice:{BOB_NEXT}"),
    ] {
        let error =
            TokenSet::from_values_with_rotation(Some(SHARED), Some(&primary()), Some(&spec))
                .unwrap_err();
        for value in [ALICE, BOB, SHARED, ALICE_NEXT, BOB_NEXT] {
            assert!(!error.contains(value));
        }
    }
}

#[test]
fn existing_legacy_primary_admission_is_not_relaxed() {
    for spec in [
        format!("alice:operator:{ALICE},alice:operator:{ALICE_NEXT}"),
        format!("alice:operator:{ALICE},alice:viewer:{ALICE_NEXT}"),
        format!("alice:operator:{ALICE},bob:viewer:{ALICE}"),
    ] {
        assert!(
            TokenSet::from_values_with_rotation(None, Some(&spec), Some(&rotations())).is_err()
        );
    }
}

#[test]
fn adding_another_rotation_to_an_already_overlapping_actor_refuses() {
    let initial = TokenSet::from_spec(&primary()).unwrap();
    let overlap = initial
        .clone()
        .with_rotation_spec(&format!("alice:{ALICE_NEXT}"))
        .unwrap();
    assert!(
        overlap
            .clone()
            .with_rotation_spec(&format!("alice:{UNKNOWN}"))
            .is_err()
    );
    assert!(initial.identify(ALICE_NEXT).is_none());
    let both = overlap
        .with_rotation_spec(&format!("bob:{BOB_NEXT}"))
        .unwrap();
    assert_eq!(both.len(), 4);
}

fn many_primary(n: usize) -> String {
    (0..n)
        .map(|i| format!("actor-{i}:viewer:primary-fixture-{i:06}"))
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn combined_capacity_counts_every_primary_and_replacement() {
    let primary = many_primary(MAX_TOKEN_ENTRIES - 2);
    let one = "actor-0:rotation-fixture-0001";
    let two = "actor-0:rotation-fixture-0001,actor-1:rotation-fixture-0002";
    let set = TokenSet::from_values_with_rotation(Some(SHARED), Some(&primary), Some(one))
        .unwrap()
        .unwrap();
    assert_eq!(set.len(), MAX_TOKEN_ENTRIES);
    assert_actor(&set, "rotation-fixture-0001", "actor-0", Role::Viewer);
    assert!(TokenSet::from_values_with_rotation(Some(SHARED), Some(&primary), Some(two)).is_err());
    assert!(
        TokenSet::from_values_with_rotation(
            None,
            Some(&many_primary(MAX_TOKEN_ENTRIES)),
            Some(one)
        )
        .is_err()
    );
}

#[test]
fn whole_rotation_input_is_bounded_including_malformed_content() {
    let huge = " ".repeat(MAX_TOKEN_ENTRIES * (MAX_ACTOR_NAME_LEN + MAX_TOKEN_LEN + 1) + 1);
    let error =
        TokenSet::from_values_with_rotation(None, Some(&primary()), Some(&huge)).unwrap_err();
    assert!(error.contains("size"));
}

#[test]
fn maximum_actor_and_token_lengths_remain_supported() {
    let actor = "a".repeat(MAX_ACTOR_NAME_LEN);
    let next = "z".repeat(MAX_TOKEN_LEN);
    let primary = format!("{actor}:viewer:{BOB}");
    let rotation = format!("{actor}:{next}");
    let set = TokenSet::from_values_with_rotation(None, Some(&primary), Some(&rotation))
        .unwrap()
        .unwrap();
    assert_actor(&set, &next, &actor, Role::Viewer);
}

#[test]
fn duplicate_and_combined_authorization_headers_refuse_during_overlap() {
    let set = admitted();
    for a in [ALICE, ALICE_NEXT, BOB, BOB_NEXT, SHARED, UNKNOWN] {
        for b in [ALICE, ALICE_NEXT, BOB, BOB_NEXT, SHARED, UNKNOWN] {
            let mut headers = HeaderMap::new();
            for token in [a, b] {
                headers.append(
                    header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
                );
            }
            assert!(set.identify_headers(&headers).is_none());
            headers.clear();
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {a}, Bearer {b}")).unwrap(),
            );
            assert!(set.identify_headers(&headers).is_none());
        }
    }
}

#[test]
fn debug_output_retains_no_raw_token_or_digest() {
    let text = format!("{:?}", admitted());
    for token in [ALICE, BOB, ALICE_NEXT, BOB_NEXT, SHARED] {
        assert!(!text.contains(token));
        use sha2::{Digest, Sha256};
        let digest = hex::encode(Sha256::digest(token.as_bytes()));
        assert!(!text.contains(&digest));
    }
}

const SINGLE_ENV: &str = "APEXES_ROTATION_TEST_SINGLE";
const MULTI_ENV: &str = "APEXES_ROTATION_TEST_MULTI";
const ROTATION_ENV: &str = "APEXES_ROTATION_TEST_OVERLAP";
const CASE_ENV: &str = "APEXES_ROTATION_TEST_CASE";

#[test]
fn isolated_environment_worker() {
    let Ok(case) = std::env::var(CASE_ENV) else {
        return;
    };
    let result = TokenSet::from_env_with_rotation(SINGLE_ENV, MULTI_ENV, ROTATION_ENV);
    match case.as_str() {
        "absent" => assert!(result.unwrap().is_none()),
        "legacy" => {
            let set = result.unwrap().unwrap();
            assert_actor(&set, SHARED, "shared", Role::Operator);
        }
        "valid" => {
            let set = result.unwrap().unwrap();
            assert_actor(&set, ALICE_NEXT, "alice", Role::Operator);
            assert_actor(&set, BOB_NEXT, "bob", Role::Viewer);
        }
        "invalid" => {
            let error = result.unwrap_err();
            assert!(error.contains(ROTATION_ENV));
            assert!(!error.contains(ALICE_NEXT));
        }
        _ => panic!("unexpected test case"),
    }
}

fn environment_case(
    case: &str,
    single: Option<&str>,
    multi: Option<&str>,
    overlap: Option<&std::ffi::OsStr>,
) {
    // Never mutate the parent process environment while other tests run.
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .arg("--exact")
        .arg("isolated_environment_worker")
        .arg("--nocapture");
    for name in [SINGLE_ENV, MULTI_ENV, ROTATION_ENV] {
        child.env_remove(name);
    }
    child.env(CASE_ENV, case);
    if let Some(value) = single {
        child.env(SINGLE_ENV, value);
    }
    if let Some(value) = multi {
        child.env(MULTI_ENV, value);
    }
    if let Some(value) = overlap {
        child.env(ROTATION_ENV, value);
    }
    let output = child.output().unwrap();
    assert!(
        output.status.success(),
        "environment worker failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn isolated_startup_environment_distinguishes_absent_empty_and_valid() {
    use std::ffi::OsStr;
    environment_case("absent", None, None, None);
    environment_case("legacy", Some(SHARED), None, None);
    environment_case(
        "valid",
        Some(SHARED),
        Some(&primary()),
        Some(OsStr::new(&rotations())),
    );
    environment_case("invalid", None, Some(&primary()), Some(OsStr::new("")));
    environment_case("invalid", None, Some(&primary()), Some(OsStr::new(" ")));
    environment_case("invalid", None, None, Some(OsStr::new(&rotations())));
}

#[cfg(unix)]
#[test]
fn isolated_non_unicode_rotation_environment_refuses() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    environment_case(
        "invalid",
        None,
        Some(&primary()),
        Some(OsStr::from_bytes(b"alice:\xff")),
    );
}
