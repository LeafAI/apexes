//! Offline evidence binding for the modeled subset of archived Spot rules.
//! This does not prove publication time, source authenticity, completeness,
//! effective-interval continuity or execution validity at the exchange.
use crate::{SimulatedExecution, historical_rule_evidence::HistoricalRuleSelection};
use apexes_core::{Instrument, SymbolRules};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_ARCHIVE_DECLARATION_BYTES: usize = 16 * 1024;
pub const MAX_EXCHANGE_INFO_BYTES: usize = 16 * 1024 * 1024;
const MAX_SYMBOLS: usize = 20_000;
const MAX_FILTERS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedSpotRuleSource {
    pub schema_version: u32,
    pub kind: String,
    pub network: String,
    pub endpoint: String,
    pub source_id: String,
    /// Independently selected declaration, not an authenticated clock.
    pub captured_at: DateTime<Utc>,
    pub declared_published_at: DateTime<Utc>,
    pub declared_effective_from: DateTime<Utc>,
    pub declared_effective_until_exclusive: DateTime<Utc>,
    pub historical_rule_sha256: String,
    pub response_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedSpotRuleMatch {
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub rules: SymbolRules,
    pub minimum_notional_filter: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRuleSourceReview {
    pub schema_version: u32,
    pub kind: String,
    pub archive_declaration_sha256: String,
    pub response_sha256: String,
    pub historical_rule_sha256: String,
    pub source_id: String,
    pub declared_capture_at: DateTime<Utc>,
    pub declared_published_at: DateTime<Utc>,
    pub declared_effective_from: DateTime<Utc>,
    pub declared_effective_until_exclusive: DateTime<Utc>,
    pub archive_symbol_count: usize,
    pub selected_symbols: Vec<ArchivedSpotRuleMatch>,
    pub selected_modeled_rules_match: bool,
    pub independent_external_source_authenticated: bool,
    pub publication_time_authenticated: bool,
    pub effective_interval_continuity_verified: bool,
    pub full_venue_rules_verified: bool,
    pub event_coverage_verified: bool,
    pub trading_authorization: bool,
}

/// A process-local proof produced only by comparing the independently pinned
/// archive inputs against a V2 rule selection. A deserialized review is not
/// such a proof. Keep the exact selected rule policy to prevent reuse across
/// a different replay, even with a matching native symbol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedHistoricalRuleArchive {
    selection: HistoricalRuleSelection,
    review: HistoricalRuleSourceReview,
}

impl VerifiedHistoricalRuleArchive {
    /// The declaration and the response are independently selected alongside
    /// the existing domain-separated V2 rule commitment. The archive must
    /// also bind the same response digest internally.
    pub fn verify(
        selection: &HistoricalRuleSelection,
        expected_rule_sha256: &str,
        declaration_raw: &[u8],
        expected_declaration_sha256: &str,
        response_raw: &[u8],
        expected_response_sha256: &str,
    ) -> Result<Self, String> {
        if response_raw.len() > MAX_EXCHANGE_INFO_BYTES
            || sha(response_raw) != expected_response_sha256
        {
            return Err("selected archive response digest or size mismatch".into());
        }
        let review = verify_archived_spot_rules(
            selection,
            expected_rule_sha256,
            declaration_raw,
            expected_declaration_sha256,
            response_raw,
        )?;
        Ok(Self {
            selection: selection.clone(),
            review,
        })
    }

    pub fn matches_selection(&self, selection: &HistoricalRuleSelection) -> bool {
        &self.selection == selection
    }

    pub fn review(&self) -> &HistoricalRuleSourceReview {
        &self.review
    }

    /// Requalify the selected report against the original archive comparison
    /// and the independent report commitment, in addition to the existing
    /// sealed dataset and actual modeled rule policy. No fill/performance or
    /// publication/venue authentication is implied.
    pub fn verify_selected_report(
        &self,
        report: &crate::BacktestReport,
        expected_report_sha256: &str,
        manifest: &crate::historical_dataset::DatasetManifest,
        instruments: &[Instrument],
        range: &std::ops::Range<chrono::NaiveDate>,
        events: &[apexes_core::MarketEvent],
    ) -> Result<(), String> {
        if report.historical_rule_archive.as_ref() != Some(&self.review) {
            return Err("report historical archive comparison mismatch".into());
        }
        self.selection.verify_selected_report(
            report,
            expected_report_sha256,
            manifest,
            instruments,
            range,
            events,
        )
    }
}

fn sha(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}

fn named_object(raw: &RawValue) -> Result<(), String> {
    if !raw.get().trim_start().starts_with('{') {
        return Err("expected named archive object".into());
    }
    Ok(())
}

fn valid_asset(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 32
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

fn exact_positive(value: &str) -> Result<Decimal, String> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if value.len() > 64
        || whole.is_empty()
        || whole.bytes().any(|b| !b.is_ascii_digit())
        || fraction.bytes().any(|b| !b.is_ascii_digit())
        || (value.contains('.') && fraction.is_empty())
    {
        return Err("invalid archive rule decimal".into());
    }
    Decimal::from_str_exact(value)
        .ok()
        .filter(|d| *d > Decimal::ZERO)
        .ok_or_else(|| "invalid or nonpositive archive rule decimal".into())
}

// RawValue preserves duplicate relevant fields until typed decoding;
// serde_json::Value would silently replace duplicate object keys.
#[derive(Deserialize)]
struct ExchangeInfo<'a> {
    #[serde(borrow)]
    symbols: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Symbol<'a> {
    symbol: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    is_spot_trading_allowed: bool,
    order_types: Vec<String>,
    #[serde(borrow)]
    filters: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilterIdentity {
    filter_type: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lot {
    step_size: String,
    min_qty: String,
    max_qty: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Price {
    tick_size: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notional {
    min_notional: String,
}

fn decode<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, String> {
    named_object(raw)?;
    serde_json::from_str(raw.get()).map_err(|_| "invalid archived rule object".into())
}

fn selected_symbol(
    row: Symbol<'_>,
    instrument: &Instrument,
    expected: &SymbolRules,
) -> Result<ArchivedSpotRuleMatch, String> {
    if !valid_asset(&row.base_asset)
        || !valid_asset(&row.quote_asset)
        || row.base_asset == row.quote_asset
        || row.symbol != format!("{}{}", row.base_asset, row.quote_asset)
        || instrument.base_currency.as_deref() != Some(&row.base_asset)
        || instrument.quote_currency.as_deref() != Some(&row.quote_asset)
        || row.status != "TRADING"
        || !row.is_spot_trading_allowed
        || row.order_types.len() > MAX_FILTERS
        || !row.order_types.iter().any(|value| value == "LIMIT")
        || row.order_types.iter().collect::<BTreeSet<_>>().len() != row.order_types.len()
        || row.filters.is_empty()
        || row.filters.len() > MAX_FILTERS
    {
        return Err("archived symbol identity or modeled order eligibility differs".into());
    }
    let mut types = BTreeSet::new();
    let mut lot = None;
    let mut tick = None;
    let mut minimum = None;
    for filter in row.filters {
        let kind: FilterIdentity = decode(filter)?;
        if kind.filter_type.is_empty()
            || kind.filter_type.len() > 64
            || !types.insert(kind.filter_type.clone())
        {
            return Err("duplicate or invalid archived filter identity".into());
        }
        match kind.filter_type.as_str() {
            "LOT_SIZE" => {
                let wire: Lot = decode(filter)?;
                lot = Some((
                    exact_positive(&wire.step_size)?,
                    exact_positive(&wire.min_qty)?,
                    exact_positive(&wire.max_qty)?,
                ));
            }
            "PRICE_FILTER" => {
                let wire: Price = decode(filter)?;
                tick = Some(exact_positive(&wire.tick_size)?);
            }
            "MIN_NOTIONAL" | "NOTIONAL" => {
                if minimum.is_some() {
                    return Err("ambiguous archived minimum notional filters".into());
                }
                let wire: Notional = decode(filter)?;
                minimum = Some((kind.filter_type, exact_positive(&wire.min_notional)?));
            }
            // Other filters are deliberately not modeled; the exact raw bytes
            // remain committed but do not confer full exchange validity.
            _ => {}
        }
    }
    let (quantity_step, min_quantity, max_quantity) = lot.ok_or("missing archived lot filter")?;
    let price_tick = tick.ok_or("missing archived price filter")?;
    let (minimum_notional_filter, min_notional) =
        minimum.ok_or("missing archived notional filter")?;
    let rules = SymbolRules {
        quantity_step,
        min_quantity,
        max_quantity,
        price_tick,
        min_notional,
    };
    if &rules != expected {
        return Err("archived modeled rule values differ from historical selection".into());
    }
    Ok(ArchivedSpotRuleMatch {
        symbol: row.symbol,
        base_asset: row.base_asset,
        quote_asset: row.quote_asset,
        rules,
        minimum_notional_filter,
    })
}

/// The two pins must be retained independently of the candidate declaration
/// and selection. The existing V2 commitment binds instrument identities and
/// policy. This new review binds only the matching modeled subset of the
/// retained archive, not any independent publication or venue authority.
pub fn verify_archived_spot_rules(
    selection: &HistoricalRuleSelection,
    expected_rule_sha256: &str,
    declaration_raw: &[u8],
    expected_declaration_sha256: &str,
    response_raw: &[u8],
) -> Result<HistoricalRuleSourceReview, String> {
    if declaration_raw.is_empty()
        || declaration_raw.len() > MAX_ARCHIVE_DECLARATION_BYTES
        || response_raw.is_empty()
        || response_raw.len() > MAX_EXCHANGE_INFO_BYTES
        || sha(declaration_raw) != expected_declaration_sha256
        || selection.expected_sha256 != expected_rule_sha256
    {
        return Err("invalid archive capacity or independently selected pin".into());
    }
    let scope = selection
        .evidence
        .instrument_scope
        .as_ref()
        .ok_or("archived source review requires V2 selected instruments")?;
    selection.verify_selection_scope(scope, &selection.evidence.execution)?;
    let SimulatedExecution::BoundedSpotIoc { rules, .. } = &selection.evidence.execution else {
        return Err("archive review requires bounded Spot IOC policy".into());
    };
    let declaration_object: &RawValue =
        serde_json::from_slice(declaration_raw).map_err(|_| "invalid archive declaration")?;
    let declaration: ArchivedSpotRuleSource = decode(declaration_object)?;
    let evidence = &selection.evidence;
    let response_sha256 = sha(response_raw);
    if declaration.schema_version != 1
        || declaration.kind != "binance_spot_archived_exchange_info"
        || declaration.network != "mainnet"
        || declaration.endpoint != "/api/v3/exchangeInfo"
        || declaration.source_id != evidence.source_id
        || declaration.declared_published_at != evidence.published_at
        || declaration.declared_effective_from != evidence.effective_from
        || declaration.declared_effective_until_exclusive != evidence.effective_until_exclusive
        || declaration.captured_at < evidence.published_at
        || declaration.captured_at > evidence.effective_from
        || declaration.historical_rule_sha256 != expected_rule_sha256
        || declaration.response_sha256 != response_sha256
    {
        return Err("archive declaration differs from independently selected scope or time".into());
    }
    // No interpretation of exchangeInfo serverTime as publication time.
    let root: &RawValue =
        serde_json::from_slice(response_raw).map_err(|_| "invalid archived exchangeInfo")?;
    named_object(root)?;
    let info: ExchangeInfo<'_> =
        serde_json::from_str(root.get()).map_err(|_| "invalid archived exchangeInfo inventory")?;
    if info.symbols.is_empty() || info.symbols.len() > MAX_SYMBOLS {
        return Err("archive symbol inventory outside capacity".into());
    }
    let count = info.symbols.len();
    let by_symbol: BTreeMap<_, _> = scope.iter().map(|i| (i.symbol.as_str(), i)).collect();
    let mut seen = BTreeSet::new();
    let mut matched = BTreeMap::new();
    for raw in info.symbols {
        named_object(raw)?;
        let row: Symbol<'_> =
            serde_json::from_str(raw.get()).map_err(|_| "invalid archived symbol row")?;
        if !valid_asset(&row.symbol) || !seen.insert(row.symbol.clone()) {
            return Err("duplicate or invalid archive symbol identity".into());
        }
        if let Some(instrument) = by_symbol.get(row.symbol.as_str()) {
            let rule = rules.get(&row.symbol).ok_or("missing selected rule")?;
            let result = selected_symbol(row, instrument, rule)?;
            matched.insert(result.symbol.clone(), result);
        }
    }
    if matched.len() != scope.len() {
        return Err("archive does not cover selected instrument scope".into());
    }
    Ok(HistoricalRuleSourceReview {
        schema_version: 1,
        kind: "selected_historical_spot_rule_source_review".into(),
        archive_declaration_sha256: expected_declaration_sha256.into(),
        response_sha256,
        historical_rule_sha256: expected_rule_sha256.into(),
        source_id: declaration.source_id,
        declared_capture_at: declaration.captured_at,
        declared_published_at: declaration.declared_published_at,
        declared_effective_from: declaration.declared_effective_from,
        declared_effective_until_exclusive: declaration.declared_effective_until_exclusive,
        archive_symbol_count: count,
        selected_symbols: matched.into_values().collect(),
        selected_modeled_rules_match: true,
        independent_external_source_authenticated: false,
        publication_time_authenticated: false,
        effective_interval_continuity_verified: false,
        full_venue_rules_verified: false,
        event_coverage_verified: false,
        trading_authorization: false,
    })
}

/// Independently archived point-in-time observations, deliberately distinct
/// from interval-bound replay authorization.
pub mod snapshot;

#[cfg(test)]
mod tests;
