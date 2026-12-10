//! Verify a selected Internet Archive capture of Binance Spot exchangeInfo.
//! A historical capture proves a narrower fact than a historical rule policy:
//! observed values at a dated capture, not their publication or validity
//! across any trading interval. The output cannot authorize replay.
use super::{ArchivedSpotRuleMatch, ExchangeInfo, Symbol, named_object, selected_symbol, sha};
use apexes_core::{Instrument, SymbolRules, spot_wallet::wallet_pair};
use chrono::{DateTime, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha1::{Digest, Sha1};

pub const MAX_SNAPSHOT_SELECTION: usize = 8 * 1024;
pub const MAX_CDX_BYTES: usize = 32 * 1024;
pub const MAX_SNAPSHOT_BODY: usize = 16 * 1024;
const KIND: &str = "binance_spot_wayback_rule_snapshot";
const ORIGINAL: &str = "https://api.binance.com/api/v3/exchangeInfo?symbol=";
const HEADER: [&str; 5] = ["timestamp", "original", "statuscode", "mimetype", "digest"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    schema_version: u32,
    kind: String,
    capture_timestamp: String,
    cdx_sha256: String,
    response_sha256: String,
    instrument: Instrument,
    rules: SymbolRules,
}

/// No effective interval or publication time is present, by construction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HistoricalSpotSnapshotReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub selection_sha256: String,
    pub cdx_sha256: String,
    pub response_sha256: String,
    pub archive_capture_at: DateTime<Utc>,
    pub archive_original_url: String,
    pub archive_replay_url: String,
    pub archive_payload_sha1_base32: String,
    pub selected_rule: ArchivedSpotRuleMatch,
    pub archive_record_matches_payload: bool,
    pub selected_modeled_rules_match: bool,
    pub archive_origin_independently_authenticated: bool,
    pub publication_time_authenticated: bool,
    pub effective_interval_continuity_verified: bool,
    pub full_venue_rules_verified: bool,
    pub event_coverage_verified: bool,
    pub replay_authorized: bool,
    pub trading_authorization: bool,
}

// CDX uses unpadded RFC 4648 base32 of the archived SHA-1 payload digest.
// SHA-1 is checked only for correspondence with the archive index; the
// independently selected SHA-256 byte pins remain mandatory.
fn cdx_digest(body: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let digest = Sha1::digest(body);
    let mut output = String::with_capacity(32);
    let mut accumulator = 0_u16;
    let mut bits = 0;
    for byte in digest {
        accumulator = (accumulator << 8) | u16::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            output.push(char::from(ALPHABET[((accumulator >> bits) & 31) as usize]));
        }
        accumulator &= (1 << bits) - 1;
    }
    debug_assert_eq!(bits, 0);
    output
}

fn parse_capture(value: &str) -> Result<DateTime<Utc>, String> {
    if value.len() != 14 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid archive capture timestamp".into());
    }
    NaiveDateTime::parse_from_str(value, "%Y%m%d%H%M%S")
        .map(|time| time.and_utc())
        .map_err(|_| "invalid archive capture timestamp".into())
}

fn rules_match_instrument(instrument: &Instrument, rules: &SymbolRules) -> bool {
    wallet_pair(instrument).is_some()
        && rules.price_tick == instrument.tick_size
        && rules.quantity_step == instrument.lot_size
        && rules.min_quantity > Decimal::ZERO
        && rules.max_quantity >= rules.min_quantity
        && rules.min_notional > Decimal::ZERO
        && rules.quantity_step <= rules.min_quantity
        && rules.min_quantity.checked_rem(rules.quantity_step) == Some(Decimal::ZERO)
        && rules.max_quantity.checked_rem(rules.quantity_step) == Some(Decimal::ZERO)
}

/// Three exact inputs, with selection SHA-256 supplied independently.
/// The selected CDX record must be a single HTTP 200 JSON capture for the
/// exact symbol query. No network request, redirect, decompression or
/// fallback is attempted, and the original archived bytes are not rewritten.
pub fn verify_wayback_spot_snapshot(
    selection_raw: &[u8],
    expected_selection_sha256: &str,
    cdx_raw: &[u8],
    response_raw: &[u8],
) -> Result<HistoricalSpotSnapshotReview, String> {
    if selection_raw.is_empty()
        || selection_raw.len() > MAX_SNAPSHOT_SELECTION
        || sha(selection_raw) != expected_selection_sha256
        || cdx_raw.is_empty()
        || cdx_raw.len() > MAX_CDX_BYTES
        || response_raw.is_empty()
        || response_raw.len() > MAX_SNAPSHOT_BODY
    {
        return Err("invalid snapshot pin or input size".into());
    }
    let selected: Selection =
        serde_json::from_slice(selection_raw).map_err(|_| "invalid snapshot selection")?;
    if selected.schema_version != 1
        || selected.kind != KIND
        || !rules_match_instrument(&selected.instrument, &selected.rules)
        || selected.cdx_sha256 != sha(cdx_raw)
        || selected.response_sha256 != sha(response_raw)
    {
        return Err("invalid snapshot scope or independently selected byte pin".into());
    }
    let capture_at = parse_capture(&selected.capture_timestamp)?;
    let original = format!("{ORIGINAL}{}", selected.instrument.symbol);
    let index: Vec<Vec<String>> =
        serde_json::from_slice(cdx_raw).map_err(|_| "invalid CDX index response")?;
    if index.len() != 2 || index[0] != HEADER || index[1].len() != HEADER.len() {
        return Err("expected exactly one selected CDX record".into());
    }
    let record = &index[1];
    let digest = cdx_digest(response_raw);
    if record[0] != selected.capture_timestamp
        || record[1] != original
        || record[2] != "200"
        || record[3] != "application/json"
        || record[4] != digest
    {
        return Err("archive record does not bind selected original payload".into());
    }
    let root: &RawValue =
        serde_json::from_slice(response_raw).map_err(|_| "invalid captured exchangeInfo")?;
    named_object(root)?;
    let info: ExchangeInfo<'_> =
        serde_json::from_str(root.get()).map_err(|_| "invalid captured symbol inventory")?;
    // The archive was captured using an exact symbol query, not full inventory.
    let [raw] = info.symbols.as_slice() else {
        return Err("expected one exact symbol response".into());
    };
    let row: Symbol<'_> = serde_json::from_str(raw.get()).map_err(|_| "invalid captured symbol")?;
    if row.symbol != selected.instrument.symbol {
        return Err("captured symbol differs from selection".into());
    }
    let selected_rule = selected_symbol(row, &selected.instrument, &selected.rules)?;
    Ok(HistoricalSpotSnapshotReview {
        schema_version: 1,
        kind: "selected_binance_spot_wayback_rule_snapshot_review",
        selection_sha256: expected_selection_sha256.into(),
        cdx_sha256: selected.cdx_sha256,
        response_sha256: selected.response_sha256,
        archive_capture_at: capture_at,
        archive_replay_url: format!(
            "https://web.archive.org/web/{}id_/{original}",
            selected.capture_timestamp
        ),
        archive_original_url: original,
        archive_payload_sha1_base32: digest,
        selected_rule,
        archive_record_matches_payload: true,
        selected_modeled_rules_match: true,
        archive_origin_independently_authenticated: false,
        publication_time_authenticated: false,
        effective_interval_continuity_verified: false,
        full_venue_rules_verified: false,
        event_coverage_verified: false,
        replay_authorized: false,
        trading_authorization: false,
    })
}

#[cfg(test)]
mod tests;
