//! Strict JSON admission for the standalone calibration CLI.
//! Keep generic MarketEvent serialization unchanged. This narrower wire
//! contract protects a selected evidence document against silent coercion.

use super::{EvidenceKind, QueueCalibrationInput, QueueCalibrationReport, QueueObservation};
use apexes_core::{DepthSourceRange, DepthUpdate, PriceLevel, Side, TradeEvent, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, de::Error};
use serde_json::value::RawValue;
use std::io::{self, Read, Write};

pub const MAX_INPUT_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_REPORT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_OBSERVATIONS: usize = 10_000;
pub const MAX_GRID_WORK: usize = 250_000;
pub const MAX_MARKET_ROWS: usize = 250_000;
const MAX_TEXT: usize = 1024;
const MAX_FACTORS: usize = 1001;

pub(super) fn bounded_text(value: &str) -> bool {
    value.len() <= MAX_TEXT * 4
        && value.chars().count() <= MAX_TEXT
        && !value.trim().is_empty()
        && !value.contains('\0')
}

/// Bound work before allocating the sorted factor grid or scoring any row.
/// This also protects direct typed callers; JSON byte limits apply to CLI only.
pub(super) fn validate_budget(input: &QueueCalibrationInput) -> Result<(), String> {
    if input.observations.len() > MAX_OBSERVATIONS
        || input.factors.len() > MAX_FACTORS
        || input.observations.len().saturating_mul(input.factors.len()) > MAX_GRID_WORK
    {
        return Err("calibration factor/sample budget exceeded".into());
    }
    let mut rows = 0usize;
    for o in &input.observations {
        for count in [o.snapshot.bids.len(), o.snapshot.asks.len(), o.trades.len()] {
            rows = rows.saturating_add(count);
            if rows > MAX_MARKET_ROWS {
                return Err("calibration market row budget exceeded".into());
            }
        }
    }
    Ok(())
}

/// Deserialize directly from the original JSON token. Standard Decimal's
/// generic numeric visitor may receive a binary float or round excess scale.
struct Exact(Decimal);

impl<'de> Deserialize<'de> for Exact {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        let token = raw.get();
        let decoded;
        let text = if token.starts_with('"') {
            decoded = serde_json::from_str::<String>(token)
                .map_err(|_| D::Error::custom("invalid decimal string"))?;
            decoded.as_str()
        } else {
            token
        };
        if text.len() > 59 {
            return Err(D::Error::custom("decimal token exceeds bounds"));
        }
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let (whole, fractional) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if whole.is_empty()
            || whole.len() > 29
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || fractional.len() > 28
            || (unsigned.contains('.') && fractional.is_empty())
            || !fractional.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(D::Error::custom("expected fixed exact decimal"));
        }
        Decimal::from_str_exact(text)
            .map(Self)
            .map_err(|_| D::Error::custom("decimal exceeds exact capacity"))
    }
}

/// Match the reviewer's nanosecond-resolution RFC3339 contract.
/// Do not admit leap seconds or silently truncate excessive precision.
struct Timestamp(DateTime<Utc>);

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let bytes = text.as_bytes();
        let valid = || {
            if !(20..=35).contains(&bytes.len()) || !text.is_ascii() {
                return false;
            }
            for i in [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18] {
                if !bytes[i].is_ascii_digit() {
                    return false;
                }
            }
            if bytes[4] != b'-'
                || bytes[7] != b'-'
                || bytes[10] != b'T'
                || bytes[13] != b':'
                || bytes[16] != b':'
                || bytes[17] > b'5'
            {
                return false;
            }
            let mut end = 19;
            if bytes[end] == b'.' {
                end += 1;
                let start = end;
                while bytes.get(end).is_some_and(u8::is_ascii_digit) {
                    end += 1;
                }
                if !(1..=9).contains(&(end - start)) {
                    return false;
                }
            }
            match &bytes[end..] {
                [b'Z'] => true,
                [b'+' | b'-', h1, h2, b':', m1, m2] => {
                    [h1, h2, m1, m2].into_iter().all(u8::is_ascii_digit)
                        && (*h1 - b'0') * 10 + (*h2 - b'0') <= 23
                        && *m1 <= b'5'
                }
                _ => false,
            }
        };
        if !valid() {
            return Err(D::Error::custom("invalid exact timestamp"));
        }
        DateTime::parse_from_rfc3339(&text)
            .map(|value| Self(value.with_timezone(&Utc)))
            .map_err(|_| D::Error::custom("invalid exact timestamp"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LevelWire {
    price: Exact,
    quantity: Exact,
}

impl From<LevelWire> for PriceLevel {
    fn from(wire: LevelWire) -> Self {
        Self {
            price: wire.price.0,
            quantity: wire.quantity.0,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotWire {
    symbol: String,
    venue: Venue,
    bids: Vec<LevelWire>,
    asks: Vec<LevelWire>,
    sequence: Option<u64>,
    source_range: Option<DepthSourceRange>,
    is_snapshot: bool,
    timestamp: Timestamp,
}

impl From<SnapshotWire> for DepthUpdate {
    fn from(wire: SnapshotWire) -> Self {
        Self {
            source: None,
            asset_class: None,
            symbol: wire.symbol,
            venue: wire.venue,
            bids: wire.bids.into_iter().map(Into::into).collect(),
            asks: wire.asks.into_iter().map(Into::into).collect(),
            sequence: wire.sequence,
            source_range: wire.source_range,
            is_snapshot: wire.is_snapshot,
            timestamp: wire.timestamp.0,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TradeWire {
    symbol: String,
    venue: Venue,
    price: Exact,
    quantity: Exact,
    side: Side,
    trade_id: String,
    timestamp: Timestamp,
}

impl From<TradeWire> for TradeEvent {
    fn from(wire: TradeWire) -> Self {
        Self {
            symbol: wire.symbol,
            venue: wire.venue,
            price: wire.price.0,
            quantity: wire.quantity.0,
            side: Some(wire.side),
            trade_id: Some(wire.trade_id),
            timestamp: wire.timestamp.0,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservationWire {
    order_id: String,
    accepted_at: Timestamp,
    observed_until: Timestamp,
    side: Side,
    limit_price: Exact,
    quantity: Exact,
    observed_filled: Exact,
    snapshot: SnapshotWire,
    trades: Vec<TradeWire>,
}

impl From<ObservationWire> for QueueObservation {
    fn from(wire: ObservationWire) -> Self {
        Self {
            order_id: wire.order_id,
            accepted_at: wire.accepted_at.0,
            observed_until: wire.observed_until.0,
            side: wire.side,
            limit_price: wire.limit_price.0,
            quantity: wire.quantity.0,
            observed_filled: wire.observed_filled.0,
            snapshot: wire.snapshot.into(),
            trades: wire.trades.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputWire {
    dataset_id: String,
    dataset_version: String,
    market_source: String,
    order_fill_source: String,
    evidence: EvidenceKind,
    venue: Venue,
    symbol: String,
    holdout_start: Timestamp,
    max_snapshot_age_ms: u32,
    factors: Vec<Exact>,
    observations: Vec<ObservationWire>,
}

impl From<InputWire> for QueueCalibrationInput {
    fn from(wire: InputWire) -> Self {
        Self {
            dataset_id: wire.dataset_id,
            dataset_version: wire.dataset_version,
            market_source: wire.market_source,
            order_fill_source: wire.order_fill_source,
            evidence: wire.evidence,
            venue: wire.venue,
            symbol: wire.symbol,
            holdout_start: wire.holdout_start.0,
            max_snapshot_age_ms: wire.max_snapshot_age_ms,
            factors: wire.factors.into_iter().map(|v| v.0).collect(),
            observations: wire.observations.into_iter().map(Into::into).collect(),
        }
    }
}

/// Read one complete, strictly typed JSON document. No prefix parsing or
/// unbounded read. Return only redacted static errors; caller still runs
/// semantic validation via calibrate_queue.
pub fn read_calibration_input(reader: impl Read) -> Result<QueueCalibrationInput, String> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_INPUT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "calibration input read failed".to_string())?;
    if bytes.is_empty() || bytes.len() > MAX_INPUT_BYTES {
        return Err("calibration input byte budget exceeded".into());
    }
    let wire: InputWire = serde_json::from_slice(&bytes)
        .map_err(|_| "invalid strict calibration JSON".to_string())?;
    let input = wire.into();
    validate_budget(&input)?;
    Ok(input)
}

struct BoundedReport(Vec<u8>);

impl Write for BoundedReport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Reserve one byte for the terminal newline.
        if bytes.len() > (MAX_REPORT_BYTES - 1).saturating_sub(self.0.len()) {
            return Err(io::Error::other("calibration report byte budget exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Serialize a complete bounded report before writing any bytes to stdout.
/// I/O failure may still interrupt emission; consumers must check exit status.
pub fn encode_calibration_report(report: &QueueCalibrationReport) -> Result<Vec<u8>, String> {
    // Preserve the CLI's pretty JSON plus terminal newline; stop growing the
    // buffer at the report limit even for direct typed callers.
    let mut output = BoundedReport(Vec::new());
    serde_json::to_writer_pretty(&mut output, report)
        .map_err(|_| "calibration report serialization or byte budget exceeded".to_string())?;
    output.0.push(b'\n');
    Ok(output.0)
}
