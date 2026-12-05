//! CLI tests deliberately never initiate a network connection.
use std::process::Command;

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_alpaca-observe"));
    command
        .env_remove("APEXES_ALPACA_KEY_ID")
        .env_remove("APEXES_ALPACA_SECRET_KEY");
    command
}

#[test]
fn bad_scope_or_bounds_are_refused_before_credentials() {
    for args in [
        vec!["0", "1", "NASDAQ:AAPL"],
        vec!["1", "0", "NASDAQ:AAPL"],
        vec!["1", "1", "private-marker"],
        vec!["1", "1", "NASDAQ:AAPL", "extra-marker"],
    ] {
        let result = cli().args(args).output().unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8(result.stderr).unwrap();
        assert!(!error.contains("private-marker"));
        assert!(!error.contains("extra-marker"));
        assert!(!error.contains("credentials"));
    }
}

#[test]
fn missing_or_invalid_credentials_are_refused_without_network_or_echo() {
    let result = cli().args(["1", "1", "NASDAQ:AAPL"]).output().unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(
        String::from_utf8(result.stderr)
            .unwrap()
            .contains("credentials required")
    );
    let result = cli()
        .env("APEXES_ALPACA_KEY_ID", "invalid private-marker")
        .env("APEXES_ALPACA_SECRET_KEY", "fixture-secret")
        .args(["1", "1", "NASDAQ:AAPL"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    let error = String::from_utf8(result.stderr).unwrap();
    assert!(error.contains("credentials refused"));
    assert!(!error.contains("private-marker"));
    assert!(!error.contains("fixture-secret"));
}

#[test]
fn optional_trace_flag_does_not_bypass_validation_or_expose_credentials() {
    for (args, expected) in [
        (
            vec!["1", "1", "NASDAQ:AAPL", "--startup-trace"],
            "credentials required",
        ),
        (
            vec!["0", "1", "NASDAQ:AAPL", "--startup-trace"],
            "configuration refused",
        ),
        (
            vec!["1", "1", "NASDAQ:AAPL", "--startup-trace", "private-marker"],
            "usage:",
        ),
    ] {
        let result = cli().args(args).output().unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let error = String::from_utf8(result.stderr).unwrap();
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("private-marker"));
        assert!(!error.contains("alpaca_iex_startup_trace"));
    }
}

#[test]
fn reconnect_flag_validates_aggregate_bounds_and_exclusive_mode_before_credentials() {
    for (args, expected) in [
        (
            vec!["1", "1", "NASDAQ:AAPL", "--reconnect-epochs", "2"],
            "credentials required",
        ),
        (
            vec!["301", "1", "NASDAQ:AAPL", "--reconnect-epochs", "2"],
            "reconnect configuration refused",
        ),
        (
            vec!["1", "5001", "NASDAQ:AAPL", "--reconnect-epochs", "2"],
            "reconnect configuration refused",
        ),
        (
            vec!["1", "1", "NASDAQ:AAPL", "--reconnect-epochs", "1"],
            "reconnect configuration refused",
        ),
        (
            vec!["1", "1", "NASDAQ:AAPL", "--reconnect-epochs", "5"],
            "reconnect configuration refused",
        ),
        (
            vec!["1", "1", "NASDAQ:AAPL", "--reconnect-epochs"],
            "usage:",
        ),
        (
            vec![
                "1",
                "1",
                "NASDAQ:AAPL",
                "--reconnect-epochs",
                "private-marker",
            ],
            "usage:",
        ),
        (
            vec![
                "1",
                "1",
                "NASDAQ:AAPL",
                "--reconnect-epochs",
                "2",
                "--startup-trace",
            ],
            "usage:",
        ),
    ] {
        let result = cli().args(args).output().unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let stderr = String::from_utf8(result.stderr).unwrap();
        assert!(stderr.contains(expected), "{stderr}");
        assert!(!stderr.contains("private-marker"));
    }
}
