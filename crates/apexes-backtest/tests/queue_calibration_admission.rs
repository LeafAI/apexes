//! Strict wire admission and CLI refusal tests. No live market/order access.
use apexes_backtest::queue_calibration::{
    MAX_GRID_WORK, MAX_INPUT_BYTES, MAX_MARKET_ROWS, MAX_OBSERVATIONS, MAX_REPORT_BYTES,
    QueueCalibrationInput, calibrate_queue, encode_calibration_report, read_calibration_input,
};
use apexes_core::DepthSourceRange;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::{
    io::{self, Read},
    path::PathBuf,
    process::Command,
};

const FIXTURE: &str = include_str!("fixtures/queue-calibration-synthetic.json");

fn parse(text: &str) -> Result<QueueCalibrationInput, String> {
    read_calibration_input(text.as_bytes())
}

fn value() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

fn typed() -> QueueCalibrationInput {
    parse(FIXTURE).unwrap()
}

fn refuse(v: &Value) {
    assert!(parse(&v.to_string()).is_err());
}

#[test]
fn original_report_and_serialization_are_preserved() {
    let generic: QueueCalibrationInput = serde_json::from_str(FIXTURE).unwrap();
    let expected = calibrate_queue(&generic).unwrap();
    let report = calibrate_queue(&typed()).unwrap();
    assert_eq!(report, expected);
    assert_eq!(report.selected_factor, dec!(0.5));
    let bytes = encode_calibration_report(&report).unwrap();
    let mut expected = serde_json::to_vec_pretty(&report).unwrap();
    expected.push(b'\n');
    assert_eq!(bytes, expected);
}

#[test]
fn nested_unknown_duplicate_and_missing_fields_refused() {
    for pointer in [
        "",
        "/observations/0",
        "/observations/0/snapshot",
        "/observations/0/snapshot/bids/0",
        "/observations/0/trades/0",
    ] {
        let mut v = value();
        v.pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("unexpected".into(), json!(1));
        refuse(&v);
    }
    for (pointer, field) in [
        ("/observations/0/snapshot", "bids"),
        ("/observations/0/snapshot/bids/0", "price"),
        ("/observations/0/trades/0", "side"),
        ("/observations/0/trades/0", "trade_id"),
        ("/observations/0", "quantity"),
    ] {
        let mut v = value();
        v.pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(field);
        refuse(&v);
    }
    for (from, to) in [
        (
            "\"dataset_id\":",
            "\"dataset_id\":\"duplicate\",\"dataset_id\":",
        ),
        ("\"order_id\":", "\"order_id\":\"duplicate\",\"order_id\":"),
        ("\"bids\":", "\"bids\":[],\"bids\":"),
        ("\"price\":", "\"price\":\"1\",\"price\":"),
        ("\"trade_id\":", "\"trade_id\":null,\"trade_id\":"),
    ] {
        assert!(parse(&FIXTURE.replacen(from, to, 1)).is_err());
    }
}

#[test]
fn exact_prices_and_quantities_do_not_pass_through_float() {
    for token in [
        "0.1234567890123456789012345678",
        "\"0.1234567890123456789012345678\"",
    ] {
        let raw = FIXTURE.replacen("\"price\": \"100\"", &format!("\"price\": {token}"), 1);
        let input = parse(&raw).unwrap();
        assert_eq!(
            input.observations[0].snapshot.bids[0].price,
            dec!(0.1234567890123456789012345678)
        );
    }
    let raw = FIXTURE.replacen(
        "\"quantity\": \"8\"",
        "\"quantity\": 79228162514264337593543950335",
        1,
    );
    assert_eq!(
        parse(&raw).unwrap().observations[0].snapshot.bids[0].quantity,
        Decimal::MAX
    );
}

#[test]
fn unsupported_decimal_tokens_refused_at_every_boundary() {
    for token in [
        "1e2",
        "\"1e2\"",
        "\"+1\"",
        "\" 1\"",
        "\"1_\"",
        "\".5\"",
        "\"1.\"",
        "null",
        "true",
        "[]",
        "{}",
        "79228162514264337593543950336",
        "0.00000000000000000000000000001",
        "\"0.00000000000000000000000000001\"",
        "79228162514264337593543950335.1",
    ] {
        let raw = FIXTURE.replacen("\"quantity\": \"8\"", &format!("\"quantity\": {token}"), 1);
        assert!(parse(&raw).is_err(), "accepted {token}");
    }
    let raw = FIXTURE.replacen("\"0.5\"", "0.5000000000000000000000000001", 1);
    assert!(
        parse(&raw)
            .unwrap()
            .factors
            .contains(&dec!(0.5000000000000000000000000001))
    );
    let raw = FIXTURE.replacen("\"limit_price\": \"100\"", "\"limit_price\": 1e2", 1);
    assert!(parse(&raw).is_err());
}

#[test]
fn timestamps_preserve_nanos_and_normalize_offset() {
    let mut v = value();
    v["observations"][0]["accepted_at"] = json!("2026-01-01T09:00:10.123456789+09:00");
    let t = parse(&v.to_string()).unwrap().observations[0].accepted_at;
    assert_eq!(t.timestamp_subsec_nanos(), 123456789);
    assert_eq!(
        t.timestamp(),
        typed().observations[0].accepted_at.timestamp()
    );
    for bad in [
        "2026-01-01T00:00:10.1234567890Z",
        "2026-01-01T00:00:60Z",
        "2026-01-01 00:00:10Z",
        "2026-01-01t00:00:10z",
        "2026-01-01T00:00:10",
        "2026-01-01T00:00:10+24:00",
        "2026-01-01T00:00:10+01:60",
        "2026-01-01T00:00:10.Z",
        "2026-02-30T00:00:10Z",
    ] {
        v["observations"][0]["accepted_at"] = json!(bad);
        refuse(&v);
    }
}

#[test]
fn full_snapshot_refuses_incremental_source_range_in_typed_and_wire_paths() {
    let mut v = value();
    v["observations"][0]["snapshot"]["source_range"] =
        json!({"first":1,"last":1,"previous_final":null});
    assert!(calibrate_queue(&parse(&v.to_string()).unwrap()).is_err());
    v["observations"][0]["snapshot"]["source_range"] = Value::Null;
    assert!(calibrate_queue(&parse(&v.to_string()).unwrap()).is_ok());
    v["observations"][0]["snapshot"]
        .as_object_mut()
        .unwrap()
        .remove("sequence");
    assert!(calibrate_queue(&parse(&v.to_string()).unwrap()).is_ok());
    let mut input = typed();
    input.observations[0].snapshot.source_range = Some(DepthSourceRange {
        first: 1,
        last: 1,
        previous_final: None,
    });
    assert!(calibrate_queue(&input).is_err());
}

#[test]
fn unknown_side_and_missing_trade_id_rejected_at_wire_boundary() {
    for (key, bad) in [
        ("side", Value::Null),
        ("trade_id", Value::Null),
        ("side", json!("unknown")),
        ("trade_id", json!(1)),
    ] {
        let mut v = value();
        v["observations"][0]["trades"][0][key] = bad;
        refuse(&v);
    }
}

#[test]
fn direct_typed_text_admission_bounds_labels_and_ids() {
    for invalid in [
        " ".into(),
        "a\0b".into(),
        "a".repeat(1025),
        "é".repeat(1025),
    ] {
        let mut input = typed();
        input.dataset_id = invalid.clone();
        assert!(calibrate_queue(&input).is_err());
        let mut input = typed();
        input.observations[0].order_id = invalid.clone();
        assert!(calibrate_queue(&input).is_err());
        let mut input = typed();
        input.observations[0].trades[0].trade_id = Some(invalid);
        assert!(calibrate_queue(&input).is_err());
    }
    let mut input = typed();
    input.dataset_id = "é".repeat(1024);
    assert!(calibrate_queue(&input).is_ok());
}

#[test]
fn direct_typed_grid_and_sample_budgets_are_preflighted() {
    let mut input = typed();
    let row = input.observations[0].clone();
    input.observations.resize(MAX_OBSERVATIONS + 1, row);
    assert!(calibrate_queue(&input).unwrap_err().contains("budget"));
    let mut input = typed();
    input.factors.resize(1002, Decimal::ZERO);
    assert!(calibrate_queue(&input).unwrap_err().contains("budget"));
    let mut input = typed();
    input.factors.resize(1000, Decimal::ZERO);
    let row = input.observations[0].clone();
    input.observations.resize(MAX_GRID_WORK / 1000 + 1, row);
    assert!(calibrate_queue(&input).unwrap_err().contains("budget"));
}

#[test]
fn total_market_row_budget_applies_before_semantics() {
    let mut input = typed();
    let level = input.observations[0].snapshot.bids[0];
    input.observations[0]
        .snapshot
        .bids
        .resize(MAX_MARKET_ROWS, level);
    assert!(
        calibrate_queue(&input)
            .unwrap_err()
            .contains("market row budget")
    );
}

struct Counter {
    remaining: usize,
    total: usize,
}
impl Read for Counter {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = self.remaining.min(out.len());
        out[..n].fill(b' ');
        self.remaining -= n;
        self.total += n;
        Ok(n)
    }
}

#[test]
fn input_reads_at_most_one_byte_over_bound_and_requires_one_document() {
    let mut reader = Counter {
        remaining: MAX_INPUT_BYTES * 2,
        total: 0,
    };
    assert!(
        read_calibration_input(&mut reader)
            .unwrap_err()
            .contains("byte budget")
    );
    assert_eq!(reader.total, MAX_INPUT_BYTES + 1);
    assert!(parse("").is_err());
    assert!(parse(&format!("{FIXTURE} {{}}")).is_err());
    assert!(parse(&format!("{FIXTURE} \n\t")).is_ok());
    struct Failing;
    impl Read for Failing {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("private-marker"))
        }
    }
    let error = read_calibration_input(Failing).unwrap_err();
    assert!(!error.contains("private-marker"));
}

#[test]
fn report_budget_refuses_before_returning_partial_bytes() {
    let mut report = calibrate_queue(&typed()).unwrap();
    report.dataset_id = "a".repeat(MAX_REPORT_BYTES);
    assert!(
        encode_calibration_report(&report)
            .unwrap_err()
            .contains("byte budget")
    );
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("queue-admission-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn cli_emits_no_partial_success_or_untrusted_text() {
    let root = TempDir::new();
    let path = root.0.join("private-evidence-fixture.json");
    let bin = env!("CARGO_BIN_EXE_queue-calibrate");
    std::fs::write(&path, FIXTURE).unwrap();
    let output = Command::new(bin).arg(&path).output().unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_eq!(
        output.stdout,
        encode_calibration_report(&calibrate_queue(&typed()).unwrap()).unwrap()
    );
    for bad in [
        r#"{"private-marker":"credential-fixture"}"#.to_string(),
        FIXTURE.replace("\"observed_filled\": \"2\"", "\"observed_filled\": \"9\""),
    ] {
        std::fs::write(&path, bad).unwrap();
        let output = Command::new(bin).arg(&path).output().unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(!stderr.contains("private-evidence-fixture"));
        assert!(!stderr.contains("credential-fixture"));
    }
    let output = Command::new(bin).arg(&root.0).output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
}
