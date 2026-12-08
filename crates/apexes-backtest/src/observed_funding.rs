//! F03.05: caller-supplied, boundary-specific funding observations for verified replay.

use crate::funding_attribution::{FundingMovement, FundingPriceSource};
use apexes_core::{ApexesError, AssetClass, Instrument, MarketEvent, Venue};
use apexes_strategy::Position;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::{collections::BTreeSet, str::FromStr};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingObservation {
    pub symbol: String,
    pub venue: Venue,
    pub boundary: DateTime<Utc>,
    /// Conservative modeled availability of the final rate, not a prediction.
    /// Historical sources without independently verified publication evidence
    /// must use the settlement boundary exactly; earlier availability is refused.
    pub published_at: DateTime<Utc>,
    pub rate_bps: Decimal,
    pub settlement_price: Decimal,
}

/// Retained input evidence, not proof of external source authenticity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedFundingPolicy {
    pub source_id: String,
    pub observations: Vec<FundingObservation>,
}

/// Bounded raw-response evidence for a caller-selected Binance funding-rate
/// response. It preserves exact UTF-8 response bytes; timestamps and endpoint
/// are caller supplied and are not cryptographically authenticated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedFundingSourceReceipt {
    pub source_id: String,
    pub endpoint: String,
    pub http_status: u16,
    pub response_sha256: String,
    pub policy_sha256: String,
    pub response_bytes: u64,
    pub record_count: u32,
    pub retrieved_started_at: DateTime<Utc>,
    pub retrieved_completed_at: DateTime<Utc>,
    /// DER-encoded leaf certificate observed on the verified HTTPS connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_peer_certificate_der: Option<Vec<u8>>,
    /// SHA-256 commitment to the retained TLS leaf certificate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_peer_certificate_sha256: Option<String>,
    /// Acquisition path version; absent for caller-supplied legacy receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquisition_method: Option<String>,
    pub raw_response: String,
    /// Empty on older receipts; when present, exactly one reference per policy row.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reference_responses: Vec<ObservedFundingReferenceReceipt>,
}

/// Independently retained mark-price candle response for one funding boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedFundingReferenceReceipt {
    pub symbol: String,
    pub boundary: DateTime<Utc>,
    pub endpoint: String,
    pub http_status: u16,
    pub response_sha256: String,
    pub response_bytes: u64,
    pub retrieved_started_at: DateTime<Utc>,
    pub retrieved_completed_at: DateTime<Utc>,
    /// DER-encoded leaf certificate observed on the verified HTTPS connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_peer_certificate_der: Option<Vec<u8>>,
    /// SHA-256 commitment to the retained TLS leaf certificate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_peer_certificate_sha256: Option<String>,
    /// Acquisition path version; absent for caller-supplied legacy receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquisition_method: Option<String>,
    pub raw_response: String,
}

pub const MAX_FUNDING_SOURCE_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_FUNDING_TLS_CERTIFICATE_BYTES: usize = 64 * 1024;
pub const MAX_FUNDING_REFERENCE_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_FUNDING_REFERENCE_BATCH: usize = 64;
const BINANCE_FUNDING_ENDPOINT: &str = "https://fapi.binance.com/fapi/v1/fundingRate?";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BinanceFundingRateRecord {
    symbol: String,
    funding_time: i64,
    funding_rate: String,
    mark_price: String,
    rate_type: String,
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", sha2::Sha256::digest(bytes))
}

fn binance_endpoint_window(endpoint: &str, symbol: &str) -> Option<(i64, i64)> {
    if endpoint.len() > 2048
        || !endpoint.starts_with(BINANCE_FUNDING_ENDPOINT)
        || endpoint.chars().any(char::is_control)
        || endpoint.contains('#')
    {
        return None;
    }
    let query = endpoint.split_once('?')?.1;
    let mut values = std::collections::BTreeMap::new();
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=')?;
        if values.insert(key, value).is_some() {
            return None;
        }
    }
    if values.len() != 4 || values.get("symbol").copied() != Some(symbol) {
        return None;
    }
    let start = values.get("startTime")?.parse::<i64>().ok()?;
    let end = values.get("endTime")?.parse::<i64>().ok()?;
    let limit = values.get("limit")?.parse::<u16>().ok()?;
    (start >= 0 && end >= start && (1..=1000).contains(&limit)).then_some((start, end))
}

fn parse_binance_funding_response(bytes: &[u8]) -> Result<Vec<FundingObservation>, ApexesError> {
    if bytes.is_empty() || bytes.len() > MAX_FUNDING_SOURCE_RESPONSE_BYTES {
        return Err(invalid(
            "raw funding response is empty or exceeds the byte limit",
        ));
    }
    let records: Vec<BinanceFundingRateRecord> = serde_json::from_slice(bytes)
        .map_err(|_| invalid("invalid Binance funding response JSON"))?;
    if records.is_empty() || records.len() > 4096 {
        return Err(invalid(
            "funding response record count is outside the supported bound",
        ));
    }
    let mut observations = Vec::with_capacity(records.len());
    let mut previous: Option<(i64, String)> = None;
    for record in records {
        if record.rate_type != "Regular"
            || record.symbol.is_empty()
            || record.symbol.len() > 128
            || !record
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            || previous
                .as_ref()
                .is_some_and(|prior| (record.funding_time, record.symbol.clone()) <= *prior)
        {
            return Err(invalid(
                "unsupported, malformed, duplicate or reordered funding response row",
            ));
        }
        let scheduled_ms = record.funding_time.div_euclid(28_800_000) * 28_800_000;
        if record.funding_time < scheduled_ms || record.funding_time - scheduled_ms > 1_000 {
            return Err(invalid(
                "funding timestamp is outside the one-second settlement tolerance",
            ));
        }
        let boundary = DateTime::from_timestamp_millis(scheduled_ms)
            .ok_or_else(|| invalid("funding timestamp is outside UTC range"))?;
        let rate = Decimal::from_str(&record.funding_rate)
            .map_err(|_| invalid("invalid funding rate decimal"))?;
        let rate_bps = rate
            .checked_mul(Decimal::from(10_000))
            .ok_or_else(|| invalid("funding rate conversion overflow"))?;
        let settlement_price = Decimal::from_str(&record.mark_price)
            .map_err(|_| invalid("invalid funding mark-price decimal"))?;
        if settlement_price <= Decimal::ZERO || rate_bps.abs() > Decimal::from(10_000) {
            return Err(invalid(
                "funding response price or rate is outside supported bounds",
            ));
        }
        previous = Some((record.funding_time, record.symbol.clone()));
        observations.push(FundingObservation {
            symbol: record.symbol,
            venue: Venue::Binance,
            boundary,
            // The historical endpoint exposes fundingTime but no separate
            // publication timestamp. Do not claim pre-boundary availability.
            published_at: boundary,
            rate_bps,
            settlement_price,
        });
    }
    Ok(observations)
}

fn reference_endpoint_matches(endpoint: &str, symbol: &str, boundary: DateTime<Utc>) -> bool {
    if endpoint.len() > 2048
        || !endpoint.starts_with("https://fapi.binance.com/fapi/v1/markPriceKlines?")
        || endpoint.chars().any(char::is_control)
        || endpoint.contains('#')
    {
        return false;
    }
    let Some((_, query)) = endpoint.split_once('?') else {
        return false;
    };
    let mut values = std::collections::BTreeMap::new();
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return false;
        };
        if values.insert(key, value).is_some() {
            return false;
        }
    }
    let start = boundary.timestamp_millis();
    values.len() == 5
        && values.get("symbol").copied() == Some(symbol)
        && values.get("interval").copied() == Some("1m")
        && values.get("startTime").and_then(|v| v.parse::<i64>().ok()) == Some(start)
        && values.get("endTime").and_then(|v| v.parse::<i64>().ok()) == Some(start + 60_000)
        && values.get("limit").and_then(|v| v.parse::<u8>().ok()) == Some(2)
}

/// Build the exact two-candle Binance mark-price reference query for a
/// funding boundary. This intentionally fetches the boundary candle and its
/// successor so the retained response proves the complete requested window.
pub fn binance_mark_price_reference_url(
    symbol: &str,
    boundary: DateTime<Utc>,
) -> Result<String, ApexesError> {
    if symbol.is_empty()
        || symbol.len() > 128
        || !symbol
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        || boundary.timestamp().rem_euclid(28_800) != 0
        || boundary.timestamp_subsec_nanos() != 0
    {
        return Err(invalid("invalid Binance mark-price reference identity"));
    }
    let start = boundary.timestamp_millis();
    let end = start
        .checked_add(60_000)
        .ok_or_else(|| invalid("mark-price reference window overflow"))?;
    Ok(format!(
        "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol={symbol}&interval=1m&startTime={start}&endTime={end}&limit=2"
    ))
}

fn mark_reference_range(
    bytes: &[u8],
    boundary: DateTime<Utc>,
) -> Result<(Decimal, Decimal), ApexesError> {
    if bytes.is_empty() || bytes.len() > MAX_FUNDING_REFERENCE_RESPONSE_BYTES {
        return Err(invalid(
            "mark-price reference response is empty or exceeds the byte limit",
        ));
    }
    let rows: Vec<Vec<serde_json::Value>> = serde_json::from_slice(bytes)
        .map_err(|_| invalid("invalid Binance mark-price kline JSON"))?;
    if rows.len() != 2 {
        return Err(invalid(
            "mark-price reference must contain exactly two one-minute candles",
        ));
    }
    let mut first_range = None;
    for (index, row) in rows.iter().enumerate() {
        let open = boundary.timestamp_millis() + index as i64 * 60_000;
        if row.len() < 7 || row[0].as_i64() != Some(open) || row[6].as_i64() != Some(open + 59_999)
        {
            return Err(invalid(
                "mark-price candle timestamps do not match the requested reference window",
            ));
        }
        let high = Decimal::from_str(
            row[2]
                .as_str()
                .ok_or_else(|| invalid("missing mark candle high"))?,
        )
        .map_err(|_| invalid("invalid mark candle high"))?;
        let low = Decimal::from_str(
            row[3]
                .as_str()
                .ok_or_else(|| invalid("missing mark candle low"))?,
        )
        .map_err(|_| invalid("invalid mark candle low"))?;
        if low <= Decimal::ZERO || high < low {
            return Err(invalid("invalid mark-price candle range"));
        }
        if index == 0 {
            first_range = Some((low, high));
        }
    }
    first_range.ok_or_else(|| invalid("missing first mark-price candle"))
}

fn verified_binance_http_client() -> Result<reqwest::Client, ApexesError> {
    reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(20))
        .tls_info(true)
        .build()
        .map_err(|_| invalid("cannot construct verified Binance mark-price HTTP client"))
}

impl ObservedFundingReferenceReceipt {
    /// Fetch the exact two-candle mark-price reference over verified HTTPS.
    /// Rustls performs normal chain and hostname verification; redirects and
    /// environment proxies are disabled. The retained leaf certificate is
    /// auditable metadata, not a signed attestation of the original handshake.
    pub async fn fetch_binance_mark_price_reference(
        symbol: impl Into<String>,
        boundary: DateTime<Utc>,
    ) -> Result<Self, ApexesError> {
        let client = verified_binance_http_client()?;
        Self::fetch_binance_mark_price_reference_with_client(&client, symbol.into(), boundary).await
    }

    /// Fetch every policy reference sequentially through one verified client.
    /// The batch is deliberately bounded to avoid an unbounded request burst;
    /// callers with larger datasets should split the policy into explicit
    /// batches and retain each returned receipt set independently.
    pub async fn fetch_binance_mark_price_references(
        policy: &ObservedFundingPolicy,
    ) -> Result<Vec<Self>, ApexesError> {
        if policy.observations.is_empty() || policy.observations.len() > MAX_FUNDING_REFERENCE_BATCH
        {
            return Err(invalid(
                "mark-price reference batch is outside the supported bound",
            ));
        }
        let mut ordered = policy.observations.iter().collect::<Vec<_>>();
        ordered.sort_by(|a, b| (&a.symbol, a.boundary).cmp(&(&b.symbol, b.boundary)));
        if ordered
            .windows(2)
            .any(|w| w[0].symbol == w[1].symbol && w[0].boundary == w[1].boundary)
            || ordered.iter().any(|observation| {
                observation.venue != Venue::Binance
                    || observation.boundary.timestamp().rem_euclid(28_800) != 0
                    || observation.boundary.timestamp_subsec_nanos() != 0
            })
        {
            return Err(invalid(
                "mark-price reference batch contains duplicate or unsupported observations",
            ));
        }
        let client = verified_binance_http_client()?;
        let mut receipts = Vec::with_capacity(ordered.len());
        for observation in ordered {
            receipts.push(
                Self::fetch_binance_mark_price_reference_with_client(
                    &client,
                    observation.symbol.clone(),
                    observation.boundary,
                )
                .await?,
            );
        }
        Ok(receipts)
    }

    async fn fetch_binance_mark_price_reference_with_client(
        client: &reqwest::Client,
        symbol: String,
        boundary: DateTime<Utc>,
    ) -> Result<Self, ApexesError> {
        let endpoint = binance_mark_price_reference_url(&symbol, boundary)?;
        let started = Utc::now();
        let mut response = client
            .get(&endpoint)
            .send()
            .await
            .map_err(|_| invalid("Binance mark-price reference HTTPS request failed"))?;
        let completed_headers = Utc::now();
        if response.url().as_str() != endpoint || response.status() != reqwest::StatusCode::OK {
            return Err(invalid(
                "Binance mark-price reference URL or HTTP status is invalid",
            ));
        }
        if response
            .content_length()
            .is_some_and(|length| length as usize > MAX_FUNDING_REFERENCE_RESPONSE_BYTES)
        {
            return Err(invalid(
                "mark-price reference response exceeds the byte limit",
            ));
        }
        let peer_certificate = response
            .extensions()
            .get::<reqwest::tls::TlsInfo>()
            .and_then(reqwest::tls::TlsInfo::peer_certificate)
            .map(ToOwned::to_owned)
            .filter(|certificate| {
                !certificate.is_empty() && certificate.len() <= MAX_FUNDING_TLS_CERTIFICATE_BYTES
            })
            .ok_or_else(|| invalid("verified TLS peer certificate is unavailable or oversized"))?;
        let mut raw = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| invalid("failed while reading Binance mark-price reference"))?
        {
            if raw.len().saturating_add(chunk.len()) > MAX_FUNDING_REFERENCE_RESPONSE_BYTES {
                return Err(invalid(
                    "mark-price reference response exceeds the byte limit",
                ));
            }
            raw.extend_from_slice(&chunk);
        }
        let completed = Utc::now().max(completed_headers);
        let mut receipt = Self::from_binance_mark_price_klines_response(
            symbol, boundary, endpoint, 200, &raw, started, completed,
        )?;
        receipt.tls_peer_certificate_sha256 = Some(digest(&peer_certificate));
        receipt.tls_peer_certificate_der = Some(peer_certificate);
        receipt.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        receipt.validate_transport_metadata()?;
        Ok(receipt)
    }

    pub fn from_binance_mark_price_klines_response(
        symbol: impl Into<String>,
        boundary: DateTime<Utc>,
        endpoint: impl Into<String>,
        http_status: u16,
        raw_response: &[u8],
        retrieved_started_at: DateTime<Utc>,
        retrieved_completed_at: DateTime<Utc>,
    ) -> Result<Self, ApexesError> {
        let symbol = symbol.into();
        let endpoint = endpoint.into();
        if symbol.is_empty()
            || symbol.len() > 128
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            || boundary.timestamp().rem_euclid(28_800) != 0
            || boundary.timestamp_subsec_nanos() != 0
            || http_status != 200
            || retrieved_started_at > retrieved_completed_at
            || !reference_endpoint_matches(&endpoint, &symbol, boundary)
        {
            return Err(invalid(
                "invalid mark-price reference identity, route, status or retrieval interval",
            ));
        }
        mark_reference_range(raw_response, boundary)?;
        let raw_response = std::str::from_utf8(raw_response)
            .map_err(|_| invalid("mark-price response is not UTF-8 JSON"))?
            .to_owned();
        let receipt = Self {
            symbol,
            boundary,
            endpoint,
            http_status,
            response_sha256: digest(raw_response.as_bytes()),
            response_bytes: raw_response.len() as u64,
            retrieved_started_at,
            retrieved_completed_at,
            tls_peer_certificate_der: None,
            tls_peer_certificate_sha256: None,
            acquisition_method: None,
            raw_response,
        };
        Ok(receipt)
    }

    fn validate_transport_metadata(&self) -> Result<(), ApexesError> {
        if self.tls_peer_certificate_der.is_some() != self.tls_peer_certificate_sha256.is_some()
            || self
                .tls_peer_certificate_der
                .as_ref()
                .is_some_and(|der| der.is_empty() || der.len() > MAX_FUNDING_TLS_CERTIFICATE_BYTES)
            || self
                .tls_peer_certificate_sha256
                .as_ref()
                .is_some_and(|hash| {
                    hash.len() != 64
                        || !hash
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                })
            || self
                .tls_peer_certificate_der
                .as_ref()
                .zip(self.tls_peer_certificate_sha256.as_ref())
                .is_some_and(|(der, hash)| digest(der) != *hash)
            || self.acquisition_method.as_ref().is_some_and(|method| {
                method != "reqwest-rustls-verified-https-v1"
                    || self.tls_peer_certificate_der.is_none()
            })
        {
            return Err(invalid("mark-price TLS transport metadata is invalid"));
        }
        Ok(())
    }

    fn validate_for_observation(
        &self,
        observation: &FundingObservation,
    ) -> Result<(), ApexesError> {
        self.validate_transport_metadata()?;
        if self.symbol != observation.symbol
            || self.boundary != observation.boundary
            || self.http_status != 200
            || self.retrieved_started_at > self.retrieved_completed_at
            || self.raw_response.is_empty()
            || self.raw_response.len() > MAX_FUNDING_REFERENCE_RESPONSE_BYTES
            || self.response_bytes != self.raw_response.len() as u64
            || self.response_sha256 != digest(self.raw_response.as_bytes())
            || !self
                .response_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !reference_endpoint_matches(&self.endpoint, &self.symbol, self.boundary)
        {
            return Err(invalid(
                "mark-price reference receipt metadata or digest mismatch",
            ));
        }
        let (low, high) = mark_reference_range(self.raw_response.as_bytes(), self.boundary)?;
        if observation.settlement_price < low || observation.settlement_price > high {
            return Err(invalid(
                "funding settlement mark price is outside independent candle range",
            ));
        }
        Ok(())
    }
}

impl ObservedFundingPolicy {
    /// Parse exact Binance USDⓈ-M funding-rate response bytes into the policy
    /// used by the replay and a receipt that can later reparse those same bytes.
    pub fn from_binance_funding_rate_response(
        source_id: impl Into<String>,
        endpoint: impl Into<String>,
        http_status: u16,
        raw_response: &[u8],
        retrieved_started_at: DateTime<Utc>,
        retrieved_completed_at: DateTime<Utc>,
    ) -> Result<(Self, ObservedFundingSourceReceipt), ApexesError> {
        let source_id = source_id.into();
        let endpoint = endpoint.into();
        if !apexes_strategy::ObservedFundingContext::valid_source_id(&source_id)
            || retrieved_started_at > retrieved_completed_at
            || http_status != 200
            || raw_response.is_empty()
            || raw_response.len() > MAX_FUNDING_SOURCE_RESPONSE_BYTES
        {
            return Err(invalid(
                "invalid source ID, retrieval window or raw response size",
            ));
        }
        let raw_text = std::str::from_utf8(raw_response)
            .map_err(|_| invalid("funding response is not UTF-8 JSON"))?
            .to_owned();
        let observations = parse_binance_funding_response(raw_response)?;
        if observations.iter().any(|o| {
            binance_endpoint_window(&endpoint, &o.symbol).is_none_or(|(start, end)| {
                o.boundary.timestamp_millis() < start || o.boundary.timestamp_millis() > end
            })
        }) {
            return Err(invalid(
                "endpoint must be the Binance USD-M fundingRate route for the response symbol",
            ));
        }
        let policy = Self {
            source_id: source_id.clone(),
            observations,
        };
        let policy_bytes = serde_json::to_vec(&policy)
            .map_err(|_| invalid("cannot serialize parsed funding policy"))?;
        let receipt = ObservedFundingSourceReceipt {
            source_id,
            endpoint,
            http_status,
            response_sha256: digest(raw_response),
            policy_sha256: digest(&policy_bytes),
            response_bytes: raw_response.len() as u64,
            record_count: policy.observations.len() as u32,
            retrieved_started_at,
            retrieved_completed_at,
            tls_peer_certificate_der: None,
            tls_peer_certificate_sha256: None,
            acquisition_method: None,
            raw_response: raw_text,
            reference_responses: Vec::new(),
        };
        receipt.validate_for_policy(&policy)?;
        Ok((policy, receipt))
    }
}

impl ObservedFundingPolicy {
    /// Fetch one bounded Binance USDⓈ-M funding-rate page over a verified
    /// HTTPS connection. The default Rustls verifier validates the certificate
    /// chain and hostname; redirects and environment proxies are disabled.
    /// This captures the TLS leaf certificate and exact response bytes, but
    /// does not prove pagination completeness or create a signed attestation.
    pub async fn fetch_binance_funding_rate_page(
        source_id: impl Into<String>,
        symbol: &str,
        start_time_ms: i64,
        end_time_ms: i64,
        limit: u16,
    ) -> Result<(Self, ObservedFundingSourceReceipt), ApexesError> {
        let endpoint = binance_funding_request_url(symbol, start_time_ms, end_time_ms, limit)?;
        let client = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(20))
            .tls_info(true)
            .build()
            .map_err(|_| invalid("cannot construct verified Binance funding HTTP client"))?;
        let started = Utc::now();
        let mut response = client
            .get(&endpoint)
            .send()
            .await
            .map_err(|_| invalid("Binance funding-rate HTTPS request failed"))?;
        let completed_headers = Utc::now();
        if response.url().as_str() != endpoint || response.status() != reqwest::StatusCode::OK {
            return Err(invalid(
                "Binance funding-rate response URL or HTTP status is invalid",
            ));
        }
        if response
            .content_length()
            .is_some_and(|length| length as usize > MAX_FUNDING_SOURCE_RESPONSE_BYTES)
        {
            return Err(invalid(
                "Binance funding-rate response exceeds the byte limit",
            ));
        }
        let peer_certificate = response
            .extensions()
            .get::<reqwest::tls::TlsInfo>()
            .and_then(reqwest::tls::TlsInfo::peer_certificate)
            .map(ToOwned::to_owned)
            .filter(|certificate| !certificate.is_empty())
            .ok_or_else(|| {
                invalid("verified TLS peer certificate was not exposed by the HTTP client")
            })?;
        let mut raw = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| invalid("failed while reading Binance funding-rate response"))?
        {
            if raw.len().saturating_add(chunk.len()) > MAX_FUNDING_SOURCE_RESPONSE_BYTES {
                return Err(invalid(
                    "Binance funding-rate response exceeds the byte limit",
                ));
            }
            raw.extend_from_slice(&chunk);
        }
        let completed = Utc::now().max(completed_headers);
        let (policy, mut receipt) = Self::from_binance_funding_rate_response(
            source_id, endpoint, 200, &raw, started, completed,
        )?;
        receipt.tls_peer_certificate_sha256 = Some(digest(&peer_certificate));
        receipt.tls_peer_certificate_der = Some(peer_certificate);
        receipt.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        receipt.validate_for_policy(&policy)?;
        Ok((policy, receipt))
    }

    /// Acquire a funding-rate page and all of its independent mark-price
    /// references using verified HTTPS. The reference batch is capped at 64.
    pub async fn fetch_binance_funding_page_with_verified_references(
        source_id: impl Into<String>,
        symbol: &str,
        start_time_ms: i64,
        end_time_ms: i64,
        limit: u16,
    ) -> Result<(Self, ObservedFundingSourceReceipt), ApexesError> {
        let (policy, receipt) = Self::fetch_binance_funding_rate_page(
            source_id,
            symbol,
            start_time_ms,
            end_time_ms,
            limit,
        )
        .await?;
        let references =
            ObservedFundingReferenceReceipt::fetch_binance_mark_price_references(&policy).await?;
        let receipt = receipt.with_reference_responses(&policy, references)?;
        receipt.validate_verified_acquisition(&policy)?;
        Ok((policy, receipt))
    }
}

/// Build a canonical, bounded funding-rate query. A page is deliberately
/// limited to 1000 records; callers must not infer range completeness from a
/// single page unless they independently know the requested interval fits.
pub fn binance_funding_request_url(
    symbol: &str,
    start_time_ms: i64,
    end_time_ms: i64,
    limit: u16,
) -> Result<String, ApexesError> {
    if symbol.is_empty()
        || symbol.len() > 128
        || !symbol
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        || start_time_ms < 0
        || end_time_ms < start_time_ms
        || !(1..=1000).contains(&limit)
    {
        return Err(invalid("invalid Binance funding-rate query bounds"));
    }
    Ok(format!(
        "{BINANCE_FUNDING_ENDPOINT}symbol={symbol}&startTime={start_time_ms}&endTime={end_time_ms}&limit={limit}"
    ))
}

impl ObservedFundingSourceReceipt {
    /// Attach a complete set of independent one-minute mark-price references.
    pub fn with_reference_responses(
        mut self,
        policy: &ObservedFundingPolicy,
        mut references: Vec<ObservedFundingReferenceReceipt>,
    ) -> Result<Self, ApexesError> {
        references.sort_by(|a, b| (a.boundary, &a.symbol).cmp(&(b.boundary, &b.symbol)));
        self.reference_responses = references;
        self.validate_for_policy(policy)?;
        Ok(self)
    }

    /// Reparse the exact retained response bytes. This verifies
    /// local derivation, not TLS identity, venue authorship or completeness.
    pub fn reconstruct_policy(&self) -> Result<ObservedFundingPolicy, ApexesError> {
        if !apexes_strategy::ObservedFundingContext::valid_source_id(&self.source_id)
            || self.http_status != 200
            || self.retrieved_started_at > self.retrieved_completed_at
            || self.raw_response.is_empty()
            || self.raw_response.len() > MAX_FUNDING_SOURCE_RESPONSE_BYTES
            || self.response_bytes != self.raw_response.len() as u64
            || self.response_sha256 != digest(self.raw_response.as_bytes())
            || !self
                .response_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !self
                .policy_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.tls_peer_certificate_der.is_some() != self.tls_peer_certificate_sha256.is_some()
            || self
                .tls_peer_certificate_der
                .as_ref()
                .is_some_and(|der| der.is_empty() || der.len() > MAX_FUNDING_TLS_CERTIFICATE_BYTES)
            || self
                .tls_peer_certificate_sha256
                .as_ref()
                .is_some_and(|hash| {
                    hash.len() != 64
                        || !hash
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                })
            || self
                .tls_peer_certificate_der
                .as_ref()
                .zip(self.tls_peer_certificate_sha256.as_ref())
                .is_some_and(|(der, hash)| digest(der) != *hash)
            || self.acquisition_method.as_ref().is_some_and(|method| {
                method != "reqwest-rustls-verified-https-v1"
                    || self.tls_peer_certificate_der.is_none()
            })
        {
            return Err(invalid(
                "raw source receipt identity, size, digest or retrieval window mismatch",
            ));
        }
        let observations = parse_binance_funding_response(self.raw_response.as_bytes())?;
        if observations.len() != self.record_count as usize
            || observations.iter().any(|o| {
                binance_endpoint_window(&self.endpoint, &o.symbol).is_none_or(|(start, end)| {
                    o.boundary.timestamp_millis() < start || o.boundary.timestamp_millis() > end
                })
            })
        {
            return Err(invalid(
                "raw source receipt endpoint or record count does not match response",
            ));
        }
        let policy = ObservedFundingPolicy {
            source_id: self.source_id.clone(),
            observations,
        };
        let policy_bytes = serde_json::to_vec(&policy)
            .map_err(|_| invalid("cannot serialize reparsed funding policy"))?;
        if digest(&policy_bytes) != self.policy_sha256 {
            return Err(invalid(
                "raw source bytes do not reproduce the committed policy digest",
            ));
        }
        if !self.reference_responses.is_empty() {
            if self.reference_responses.len() != policy.observations.len() {
                return Err(invalid("mark-price reference coverage is incomplete"));
            }
            for observation in &policy.observations {
                let reference = self
                    .reference_responses
                    .iter()
                    .find(|r| r.symbol == observation.symbol && r.boundary == observation.boundary)
                    .ok_or_else(|| {
                        invalid("missing mark-price reference for funding observation")
                    })?;
                reference.validate_for_observation(observation)?;
            }
        }
        Ok(policy)
    }

    pub fn validate_for_policy(&self, policy: &ObservedFundingPolicy) -> Result<(), ApexesError> {
        if self.reconstruct_policy()? != *policy {
            return Err(invalid(
                "raw source bytes do not reproduce the selected funding policy",
            ));
        }
        Ok(())
    }

    pub fn validate_complete_references(
        &self,
        policy: &ObservedFundingPolicy,
    ) -> Result<(), ApexesError> {
        self.validate_for_policy(policy)?;
        if self.reference_responses.len() != policy.observations.len() {
            return Err(invalid(
                "complete independent mark-price reference coverage is required",
            ));
        }
        Ok(())
    }

    /// Require verified-HTTPS acquisition metadata for both the funding-rate
    /// response and every independent mark-price reference. This checks the
    /// retained metadata and byte commitments; it cannot re-prove a historical
    /// TLS handshake or authenticate a venue signature.
    pub fn validate_verified_acquisition(
        &self,
        policy: &ObservedFundingPolicy,
    ) -> Result<(), ApexesError> {
        self.validate_complete_references(policy)?;
        let source_has_verified_transport = self.acquisition_method.as_deref()
            == Some("reqwest-rustls-verified-https-v1")
            && self.tls_peer_certificate_der.is_some()
            && self.tls_peer_certificate_sha256.is_some();
        if !source_has_verified_transport {
            return Err(invalid(
                "funding-rate response lacks verified-HTTPS acquisition metadata",
            ));
        }
        for observation in &policy.observations {
            let reference = self
                .reference_responses
                .iter()
                .find(|r| r.symbol == observation.symbol && r.boundary == observation.boundary)
                .ok_or_else(|| invalid("missing verified mark-price reference"))?;
            reference.validate_transport_metadata()?;
            if reference.acquisition_method.as_deref() != Some("reqwest-rustls-verified-https-v1")
                || reference.tls_peer_certificate_der.is_none()
                || reference.tls_peer_certificate_sha256.is_none()
            {
                return Err(invalid(
                    "mark-price reference lacks verified-HTTPS acquisition metadata",
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn invalid(reason: impl Into<String>) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("observed funding: {}", reason.into()),
    }
}

impl ObservedFundingPolicy {
    pub fn validate(&self, instruments: &[Instrument]) -> Result<(), ApexesError> {
        if !apexes_strategy::ObservedFundingContext::valid_source_id(&self.source_id)
            || self.observations.is_empty()
        {
            return Err(invalid(
                "nonempty bounded source ID and observations required",
            ));
        }
        let keys = self
            .observations
            .iter()
            .map(|o| (&o.symbol, o.boundary))
            .collect::<BTreeSet<_>>();
        if keys.len() != self.observations.len() {
            return Err(invalid("duplicate observation"));
        }
        for o in &self.observations {
            let scoped = instruments.iter().any(|i| {
                i.symbol == o.symbol
                    && i.venue == o.venue
                    && i.asset_class == AssetClass::Perpetual
                    && i.multiplier == Decimal::ONE
                    && i.quote_currency.as_ref().is_some_and(|q| !q.is_empty())
            });
            if !scoped
                || o.boundary.timestamp().rem_euclid(28800) != 0
                || o.boundary.timestamp_subsec_nanos() != 0
                || o.published_at != o.boundary
                || o.settlement_price <= Decimal::ZERO
                || o.rate_bps.abs() > Decimal::from(10000)
            {
                return Err(invalid(
                    "invalid scope, boundary, non-conservative publication time, price, rate or duplicate observation",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn prepare(
        &self,
        config: &crate::BacktestConfig,
        events: &[MarketEvent],
        verified: bool,
        event_time: bool,
    ) -> Result<(), ApexesError> {
        self.validate(&config.instruments)?;
        if !verified
            || !event_time
            || config.control.is_some()
            || config.cost_model.funding_rate_bps.is_some()
        {
            return Err(invalid(
                "requires verified event-time replay, no control and no fixed funding rate",
            ));
        }
        self.validate_timeline(events)
    }

    fn validate_timeline(&self, events: &[MarketEvent]) -> Result<(), ApexesError> {
        crate::replay_identity::validate_observation_order(events, true).map_err(invalid)?;
        let times = events
            .iter()
            .map(crate::market_data_source::observation_timestamp)
            .collect::<BTreeSet<_>>();
        if times.iter().zip(times.iter().skip(1)).any(|(prior, next)| {
            let crossed = next.timestamp().div_euclid(28800) - prior.timestamp().div_euclid(28800);
            crossed > 1
                || (crossed == 1
                    && (next.timestamp().rem_euclid(28800) != 0
                        || next.timestamp_subsec_nanos() != 0))
        }) {
            return Err(invalid(
                "replay must observe every crossed eight-hour boundary exactly",
            ));
        }
        if self
            .observations
            .iter()
            .any(|o| !times.contains(&o.boundary))
        {
            return Err(invalid(
                "every settlement needs an exact boundary event; gap interpolation is unsupported",
            ));
        }
        Ok(())
    }

    /// Called only after offline policy preflight. No future or prior
    /// boundary is exposed, including when the instrument has no position.
    pub(crate) fn callback_observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_strategy::ObservedFundingContext> {
        if now.timestamp().rem_euclid(28800) != 0 || now.timestamp_subsec_nanos() != 0 {
            return None;
        }
        let o = self.observation(&instrument.symbol, now).ok()?;
        let context = apexes_strategy::ObservedFundingContext {
            source_id: self.source_id.clone(),
            symbol: o.symbol.clone(),
            venue: o.venue,
            quote_currency: instrument.quote_currency.clone()?,
            boundary: o.boundary,
            published_at: o.published_at,
            rate_bps: o.rate_bps,
            settlement_price: o.settlement_price,
        };
        context.matches_at(instrument, now).then_some(context)
    }

    pub(crate) fn observation(
        &self,
        symbol: &str,
        boundary: DateTime<Utc>,
    ) -> Result<&FundingObservation, ApexesError> {
        self.observations
            .iter()
            .find(|o| o.symbol == symbol && o.boundary == boundary)
            .ok_or_else(|| {
                invalid(format!(
                    "missing boundary observation for {symbol} at {boundary}"
                ))
            })
    }
}

pub(crate) fn movement(
    o: &FundingObservation,
    instrument: &Instrument,
    position: &Position,
) -> Result<FundingMovement, ApexesError> {
    if instrument.symbol != o.symbol
        || instrument.venue != o.venue
        || instrument.multiplier != Decimal::ONE
        || instrument.asset_class != AssetClass::Perpetual
        || o.settlement_price <= Decimal::ZERO
    {
        return Err(invalid("incompatible settlement instrument or valuation"));
    }
    let notional = position
        .quantity
        .abs()
        .checked_mul(o.settlement_price)
        .filter(|notional| !notional.is_zero() || position.quantity.is_zero())
        .ok_or_else(|| invalid("notional overflow or precision loss"))?;
    let delta = position
        .quantity
        .checked_mul(o.settlement_price)
        .and_then(|n| n.checked_mul(o.rate_bps))
        .and_then(|n| n.checked_div(Decimal::from(10000)))
        .and_then(|n| Decimal::ZERO.checked_sub(n))
        .filter(|delta| !delta.is_zero() || o.rate_bps.is_zero() || position.quantity.is_zero())
        .ok_or_else(|| invalid("payment overflow or precision loss"))?;
    Ok(FundingMovement {
        symbol: o.symbol.clone(),
        venue: o.venue,
        quote_currency: instrument
            .quote_currency
            .clone()
            .ok_or_else(|| invalid("missing quote currency"))?,
        position_quantity: position.quantity,
        valuation_price: o.settlement_price,
        price_source: FundingPriceSource::ObservedSettlement,
        notional,
        rate_bps: o.rate_bps,
        balance_delta: delta,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketType};
    use apexes_strategy::Position;
    use chrono::{TimeDelta, TimeZone};
    use rust_decimal_macros::dec;
    use sha2::{Digest, Sha256};
    use std::{collections::HashMap, str::FromStr};

    fn boundary() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 8, 0, 0).unwrap()
    }

    fn observation() -> FundingObservation {
        FundingObservation {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            boundary: boundary(),
            published_at: boundary(),
            rate_bps: dec!(10),
            settlement_price: dec!(120),
        }
    }

    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn position(quantity: Decimal) -> Position {
        Position {
            symbol: "BTCUSDT".into(),
            quantity,
            average_entry_price: dec!(100),
            leverage: Some(dec!(2)),
            margin_mode: None,
            allocated_margin: dec!(100),
        }
    }

    #[test]
    fn observed_settlement_uses_boundary_price_and_signed_actual_rate() {
        let movement = movement(&observation(), &instrument(), &position(dec!(2))).unwrap();
        assert_eq!(movement.notional, dec!(240));
        assert_eq!(movement.balance_delta, dec!(-0.24));
        let negative = FundingObservation {
            rate_bps: dec!(-10),
            ..observation()
        };
        assert_eq!(movement_for(&negative, dec!(2)), dec!(0.24));
        assert_eq!(movement_for(&observation(), dec!(-2)), dec!(0.24));
        assert_eq!(movement_for(&negative, dec!(-2)), dec!(-0.24));
    }

    fn movement_for(observation: &FundingObservation, quantity: Decimal) -> Decimal {
        movement(observation, &instrument(), &position(quantity))
            .unwrap()
            .balance_delta
    }

    #[test]
    fn invalid_funding_source_labels_are_refused_at_policy_admission() {
        for source_id in [
            String::new(),
            " ".into(),
            " source".into(),
            "source ".into(),
            "bad\nsource".into(),
            "a".repeat(257),
        ] {
            let policy = ObservedFundingPolicy {
                source_id,
                observations: vec![observation()],
            };
            assert!(policy.validate(&[instrument()]).is_err());
        }
        let valid = ObservedFundingPolicy {
            source_id: "fixture final settlement rates v1".into(),
            observations: vec![observation()],
        };
        assert!(valid.validate(&[instrument()]).is_ok());
        assert!(
            valid
                .callback_observation(&instrument(), boundary())
                .is_some()
        );
    }

    #[test]
    fn invalid_future_duplicate_and_unaligned_observations_fail_closed() {
        let policy = |observations| ObservedFundingPolicy {
            source_id: "fixture-v1".into(),
            observations,
        };
        assert!(
            policy(vec![observation()])
                .validate(&[instrument()])
                .is_ok()
        );
        assert!(
            policy(vec![observation(), observation()])
                .validate(&[instrument()])
                .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                published_at: boundary() + TimeDelta::seconds(1),
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                published_at: boundary() - TimeDelta::nanoseconds(1),
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                boundary: boundary() + TimeDelta::seconds(1),
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
        assert!(
            policy(vec![FundingObservation {
                settlement_price: Decimal::ZERO,
                ..observation()
            }])
            .validate(&[instrument()])
            .is_err()
        );
    }

    #[test]
    fn nonzero_payment_underflow_is_not_reported_as_zero_funding() {
        let tiny = FundingObservation {
            rate_bps: dec!(0.0000000000000000000000000001),
            settlement_price: Decimal::ONE,
            ..observation()
        };
        assert!(movement(&tiny, &instrument(), &position(Decimal::ONE)).is_err());
        let zero = FundingObservation {
            rate_bps: Decimal::ZERO,
            ..tiny
        };
        assert_eq!(
            movement(&zero, &instrument(), &position(Decimal::ONE))
                .unwrap()
                .balance_delta,
            Decimal::ZERO
        );
    }

    #[test]
    fn settlement_overflow_leaves_all_balances_unchanged() {
        for quantity in [dec!(-1), dec!(-1000)] {
            let i = instrument();
            let mut ledger = crate::ledger::PortfolioLedger::new(
                HashMap::from([(i.symbol.clone(), i)]),
                HashMap::from([("USDT".into(), Decimal::MAX)]),
            )
            .with_positions(HashMap::from([("BTCUSDT".into(), position(quantity))]));
            let policy = ObservedFundingPolicy {
                source_id: "fixture-v1".into(),
                observations: vec![observation()],
            };
            assert!(ledger.settle_observed_funding(&policy, boundary()).is_err());
            assert_eq!(ledger.balances()["USDT"], Decimal::MAX);
        }
    }

    #[test]
    fn ledger_settlement_is_atomic_and_requires_each_open_symbols_observation() {
        let i = instrument();
        let ledger = || {
            crate::ledger::PortfolioLedger::new(
                HashMap::from([(i.symbol.clone(), i.clone())]),
                HashMap::from([("USDT".into(), dec!(1000))]),
            )
            .with_positions(HashMap::from([("BTCUSDT".into(), position(dec!(2)))]))
        };
        let mut missing = ledger();
        let p = ObservedFundingPolicy {
            source_id: "fixture-v1".into(),
            observations: vec![],
        };
        assert!(missing.settle_observed_funding(&p, boundary()).is_err());
        assert_eq!(missing.balances()["USDT"], dec!(1000));
        let mut valid = ledger();
        let p = ObservedFundingPolicy {
            observations: vec![observation()],
            ..p
        };
        let movements = valid.settle_observed_funding(&p, boundary()).unwrap();
        assert_eq!(valid.balances()["USDT"], dec!(999.76));
        assert_eq!(movements[0].balance_delta, dec!(-0.24));
    }
    #[test]
    fn raw_binance_response_receipt_reproduces_exact_policy_and_bytes() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let endpoint = "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1796083200000&endTime=1796169599999&limit=10";
        let started = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let completed = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let (policy, receipt) = ObservedFundingPolicy::from_binance_funding_rate_response(
            "binance-usdm-fapi-v1-fundingRate-2026-12-01",
            endpoint,
            200,
            bytes,
            started,
            completed,
        )
        .unwrap();
        assert_eq!(policy.observations.len(), 3);
        assert_eq!(receipt.record_count, 3);
        assert_eq!(receipt.response_bytes, bytes.len() as u64);
        assert_eq!(receipt.response_sha256, digest(bytes));
        receipt.validate_for_policy(&policy).unwrap();
        policy.validate(&[instrument()]).unwrap();

        let mut changed_policy = policy.clone();
        changed_policy.observations[0].rate_bps += Decimal::ONE;
        assert!(receipt.validate_for_policy(&changed_policy).is_err());
        let mut changed_bytes = receipt.clone();
        changed_bytes.raw_response.push(' ');
        assert!(changed_bytes.validate_for_policy(&policy).is_err());
        let mut changed_endpoint = receipt.clone();
        changed_endpoint.endpoint = endpoint.replace("BTCUSDT", "ETHUSDT");
        assert!(changed_endpoint.validate_for_policy(&policy).is_err());
        let mut changed_count = receipt.clone();
        changed_count.record_count += 1;
        assert!(changed_count.validate_for_policy(&policy).is_err());
        let mut changed_window = receipt;
        changed_window.retrieved_started_at = completed + chrono::TimeDelta::seconds(1);
        assert!(changed_window.validate_for_policy(&policy).is_err());
    }

    #[test]
    fn mark_price_reference_url_is_canonical_and_rejects_injection() {
        let boundary = Utc.timestamp_opt(1_798_761_600, 0).unwrap();
        assert_eq!(
            binance_mark_price_reference_url("BTCUSDT", boundary).unwrap(),
            format!(
                "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol=BTCUSDT&interval=1m&startTime={}&endTime={}&limit=2",
                boundary.timestamp_millis(),
                boundary.timestamp_millis() + 60_000
            )
        );
        assert!(binance_mark_price_reference_url("btcUsdt", boundary).is_err());
        assert!(binance_mark_price_reference_url("BTCUSDT&limit=100", boundary).is_err());
        assert!(
            binance_mark_price_reference_url("BTCUSDT", boundary + chrono::TimeDelta::seconds(1))
                .is_err()
        );
    }

    #[tokio::test]
    async fn verified_reference_batch_rejects_unbounded_duplicate_and_non_binance_inputs() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let endpoint = "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1796083200000&endTime=1796169599999&limit=10";
        let started = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let completed = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let (policy, _) = ObservedFundingPolicy::from_binance_funding_rate_response(
            "batch-source",
            endpoint,
            200,
            bytes,
            started,
            completed,
        )
        .unwrap();
        assert!(
            ObservedFundingReferenceReceipt::fetch_binance_mark_price_references(
                &ObservedFundingPolicy {
                    source_id: policy.source_id.clone(),
                    observations: Vec::new(),
                }
            )
            .await
            .is_err()
        );

        let mut oversized = policy.clone();
        oversized.observations = (0..=MAX_FUNDING_REFERENCE_BATCH)
            .map(|index| {
                let mut observation = policy.observations[0].clone();
                observation.symbol = format!("BTC{index}USDT");
                observation
            })
            .collect();
        assert!(
            ObservedFundingReferenceReceipt::fetch_binance_mark_price_references(&oversized)
                .await
                .is_err()
        );

        let mut duplicate = policy.clone();
        duplicate
            .observations
            .push(duplicate.observations[0].clone());
        assert!(
            ObservedFundingReferenceReceipt::fetch_binance_mark_price_references(&duplicate)
                .await
                .is_err()
        );

        let mut unsupported = policy;
        unsupported.observations[0].venue = Venue::Okx;
        assert!(
            ObservedFundingReferenceReceipt::fetch_binance_mark_price_references(&unsupported)
                .await
                .is_err()
        );
    }

    #[test]
    fn mark_price_reference_tls_metadata_is_digest_bound_and_legacy_compatible() {
        let selection: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/selection.json"
        )))
        .unwrap();
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-0000.json"
        ));
        let boundary = DateTime::parse_from_rfc3339(
            selection["selected_funding_boundaries_utc"][0]
                .as_str()
                .unwrap(),
        )
        .unwrap()
        .with_timezone(&Utc);
        let endpoint = selection["mark_price_kline_endpoints"][0].as_str().unwrap();
        let start = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let mut receipt = ObservedFundingReferenceReceipt::from_binance_mark_price_klines_response(
            "BTCUSDT", boundary, endpoint, 200, bytes, start, end,
        )
        .unwrap();
        // Legacy caller-supplied references remain valid with no transport metadata.
        let legacy_json = serde_json::to_value(&receipt).unwrap();
        let mut legacy_json = legacy_json;
        let object = legacy_json.as_object_mut().unwrap();
        object.remove("tls_peer_certificate_der");
        object.remove("tls_peer_certificate_sha256");
        object.remove("acquisition_method");
        let legacy: ObservedFundingReferenceReceipt = serde_json::from_value(legacy_json).unwrap();
        assert!(legacy.validate_transport_metadata().is_ok());

        let certificate = vec![0x30, 0x82, 0x01, 0x00, 0x01, 0x02, 0x03];
        receipt.tls_peer_certificate_sha256 = Some(digest(&certificate));
        receipt.tls_peer_certificate_der = Some(certificate);
        receipt.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        receipt.validate_transport_metadata().unwrap();
        let mut changed = receipt.clone();
        changed.tls_peer_certificate_der.as_mut().unwrap()[0] ^= 1;
        assert!(changed.validate_transport_metadata().is_err());
        let mut missing = receipt.clone();
        missing.tls_peer_certificate_sha256 = None;
        assert!(missing.validate_transport_metadata().is_err());
        let mut unknown = receipt.clone();
        unknown.acquisition_method = Some("caller-asserted-tls".into());
        assert!(unknown.validate_transport_metadata().is_err());
        let mut oversized = receipt;
        oversized.tls_peer_certificate_der = Some(vec![0; MAX_FUNDING_TLS_CERTIFICATE_BYTES + 1]);
        oversized.tls_peer_certificate_sha256 =
            Some(digest(oversized.tls_peer_certificate_der.as_ref().unwrap()));
        assert!(oversized.validate_transport_metadata().is_err());
    }

    #[test]
    fn independent_mark_price_references_bind_every_policy_observation() {
        let selection: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/selection.json"
        )))
        .unwrap();
        let funding_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let started = DateTime::parse_from_rfc3339("2026-12-03T12:26:41Z")
            .unwrap()
            .with_timezone(&Utc);
        let completed = DateTime::parse_from_rfc3339("2026-12-03T12:26:44Z")
            .unwrap()
            .with_timezone(&Utc);
        let endpoint = selection["funding_rate_endpoint"].as_str().unwrap();
        let (policy, receipt) = ObservedFundingPolicy::from_binance_funding_rate_response(
            "binance-usdm-fapi-v1-fundingRate-2026-12-01",
            endpoint,
            200,
            funding_bytes,
            started,
            completed,
        )
        .unwrap();

        let files: [(&str, &[u8]); 3] = [
            (
                "mark-price-0000.json",
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/binance-funding-2026-12-01/mark-price-0000.json"
                )),
            ),
            (
                "mark-price-0800.json",
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/binance-funding-2026-12-01/mark-price-0800.json"
                )),
            ),
            (
                "mark-price-1600.json",
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/binance-funding-2026-12-01/mark-price-1600.json"
                )),
            ),
        ];
        let mut references = Vec::new();
        for (index, (name, bytes)) in files.iter().enumerate() {
            let boundary = DateTime::parse_from_rfc3339(
                selection["selected_funding_boundaries_utc"][index]
                    .as_str()
                    .unwrap(),
            )
            .unwrap()
            .with_timezone(&Utc);
            let window = &selection["retrieval_window_by_file_utc"][*name];
            let retrieved_start =
                DateTime::parse_from_rfc3339(window["started_at_utc"].as_str().unwrap())
                    .unwrap()
                    .with_timezone(&Utc);
            let retrieved_end =
                DateTime::parse_from_rfc3339(window["completed_at_utc"].as_str().unwrap())
                    .unwrap()
                    .with_timezone(&Utc);
            references.push(
                ObservedFundingReferenceReceipt::from_binance_mark_price_klines_response(
                    "BTCUSDT",
                    boundary,
                    selection["mark_price_kline_endpoints"][index]
                        .as_str()
                        .unwrap(),
                    200,
                    bytes,
                    retrieved_start,
                    retrieved_end,
                )
                .unwrap(),
            );
        }
        assert!(receipt.validate_complete_references(&policy).is_err());
        let qualified = receipt
            .clone()
            .with_reference_responses(&policy, references.clone())
            .unwrap();
        qualified.validate_complete_references(&policy).unwrap();
        assert!(qualified.validate_verified_acquisition(&policy).is_err());
        let certificate = vec![0x30, 0x82, 0x01, 0x00, 0x01, 0x02, 0x03];
        let mut verified = qualified.clone();
        verified.tls_peer_certificate_sha256 = Some(digest(&certificate));
        verified.tls_peer_certificate_der = Some(certificate.clone());
        verified.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        for reference in &mut verified.reference_responses {
            reference.tls_peer_certificate_sha256 = Some(digest(&certificate));
            reference.tls_peer_certificate_der = Some(certificate.clone());
            reference.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        }
        verified.validate_verified_acquisition(&policy).unwrap();
        let mut missing_transport = verified.clone();
        missing_transport.reference_responses[0].tls_peer_certificate_der = None;
        assert!(
            missing_transport
                .validate_verified_acquisition(&policy)
                .is_err()
        );
        assert_eq!(
            qualified.reference_responses.len(),
            policy.observations.len()
        );
        let encoded = serde_json::to_vec(&qualified).unwrap();
        let decoded: ObservedFundingSourceReceipt = serde_json::from_slice(&encoded).unwrap();
        decoded.validate_complete_references(&policy).unwrap();
        assert_eq!(decoded, qualified);

        let mut missing = references.clone();
        missing.pop();
        assert!(
            receipt
                .clone()
                .with_reference_responses(&policy, missing)
                .is_err()
        );
        let mut duplicate = references.clone();
        duplicate.push(duplicate[0].clone());
        assert!(
            receipt
                .clone()
                .with_reference_responses(&policy, duplicate)
                .is_err()
        );

        let mut outside = references[0].clone();
        let mut rows: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(&outside.raw_response).unwrap();
        rows[0][2] = serde_json::Value::String("1.0".into());
        rows[0][3] = serde_json::Value::String("0.5".into());
        outside.raw_response = serde_json::to_string(&rows).unwrap();
        outside.response_bytes = outside.raw_response.len() as u64;
        outside.response_sha256 = digest(outside.raw_response.as_bytes());
        let mut altered = references.clone();
        altered[0] = outside;
        assert!(
            receipt
                .clone()
                .with_reference_responses(&policy, altered)
                .is_err()
        );

        let mut bad_second_candle = references[1].clone();
        let mut rows: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(&bad_second_candle.raw_response).unwrap();
        rows[1][0] = serde_json::Value::Number(
            (policy.observations[1].boundary.timestamp_millis() + 120_000).into(),
        );
        bad_second_candle.raw_response = serde_json::to_string(&rows).unwrap();
        bad_second_candle.response_bytes = bad_second_candle.raw_response.len() as u64;
        bad_second_candle.response_sha256 = digest(bad_second_candle.raw_response.as_bytes());
        let mut broken_window = references;
        broken_window[1] = bad_second_candle;
        assert!(
            receipt
                .with_reference_responses(&policy, broken_window)
                .is_err()
        );
    }

    #[test]
    fn raw_binance_response_parser_refuses_untrusted_route_and_malformed_rows() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let started = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let completed = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let endpoint = "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1&endTime=2&limit=10";
        for bad_endpoint in [
            "http://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT",
            "https://example.com/fapi/v1/fundingRate?symbol=BTCUSDT",
            "https://fapi.binance.com/fapi/v1/markPriceKlines?symbol=BTCUSDT",
            "https://fapi.binance.com/fapi/v1/fundingRate?symbol=ETHUSDT",
        ] {
            assert!(
                ObservedFundingPolicy::from_binance_funding_rate_response(
                    "fixture-source",
                    bad_endpoint,
                    200,
                    bytes,
                    started,
                    completed
                )
                .is_err()
            );
        }
        assert!(
            ObservedFundingPolicy::from_binance_funding_rate_response(
                "fixture-source",
                endpoint,
                200,
                b"not-json",
                started,
                completed
            )
            .is_err()
        );
        assert!(
            ObservedFundingPolicy::from_binance_funding_rate_response(
                "fixture-source",
                endpoint,
                503,
                bytes,
                started,
                completed
            )
            .is_err()
        );
        assert!(
            ObservedFundingPolicy::from_binance_funding_rate_response(
                "fixture-source",
                endpoint,
                200,
                bytes,
                completed,
                started
            )
            .is_err()
        );
        assert!(
            ObservedFundingPolicy::from_binance_funding_rate_response(
                "fixture-source",
                endpoint,
                200,
                &[],
                started,
                completed
            )
            .is_err()
        );
        assert!(
            ObservedFundingPolicy::from_binance_funding_rate_response(
                "\n", endpoint, 200, bytes, started, completed
            )
            .is_err()
        );
    }

    #[test]
    fn funding_rate_request_url_is_canonical_and_strictly_bounded() {
        assert_eq!(
            binance_funding_request_url("BTCUSDT", 1000, 2000, 100).unwrap(),
            "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1000&endTime=2000&limit=100"
        );
        for (symbol, start, end, limit) in [
            ("", 0, 1, 1),
            ("btcUsdt", 0, 1, 1),
            ("BTCUSDT&limit=1000", 0, 1, 1),
            ("BTCUSDT", -1, 1, 1),
            ("BTCUSDT", 2, 1, 1),
            ("BTCUSDT", 0, 1, 0),
            ("BTCUSDT", 0, 1, 1001),
        ] {
            assert!(binance_funding_request_url(symbol, start, end, limit).is_err());
        }
    }

    #[test]
    fn legacy_funding_source_receipts_deserialize_without_tls_metadata() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let endpoint = "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1796083200000&endTime=1796169599999&limit=10";
        let started = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let completed = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let (policy, receipt) = ObservedFundingPolicy::from_binance_funding_rate_response(
            "legacy-source",
            endpoint,
            200,
            bytes,
            started,
            completed,
        )
        .unwrap();
        let mut json = serde_json::to_value(&receipt).unwrap();
        let object = json.as_object_mut().unwrap();
        object.remove("tls_peer_certificate_der");
        object.remove("tls_peer_certificate_sha256");
        object.remove("acquisition_method");
        let legacy: ObservedFundingSourceReceipt = serde_json::from_value(json).unwrap();
        assert!(legacy.tls_peer_certificate_der.is_none());
        assert!(legacy.tls_peer_certificate_sha256.is_none());
        assert!(legacy.acquisition_method.is_none());
        legacy.validate_for_policy(&policy).unwrap();
    }

    #[test]
    fn retained_tls_leaf_certificate_is_digest_bound_and_versioned() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let endpoint = "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1796083200000&endTime=1796169599999&limit=10";
        let started = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 41).unwrap();
        let completed = Utc.with_ymd_and_hms(2026, 12, 3, 12, 26, 42).unwrap();
        let (policy, mut receipt) = ObservedFundingPolicy::from_binance_funding_rate_response(
            "tls-bound-source",
            endpoint,
            200,
            bytes,
            started,
            completed,
        )
        .unwrap();
        let certificate = vec![0x30, 0x82, 0x01, 0x00, 0x01, 0x02, 0x03];
        receipt.tls_peer_certificate_sha256 = Some(digest(&certificate));
        receipt.tls_peer_certificate_der = Some(certificate);
        receipt.acquisition_method = Some("reqwest-rustls-verified-https-v1".into());
        receipt.validate_for_policy(&policy).unwrap();

        let mut changed_certificate = receipt.clone();
        changed_certificate
            .tls_peer_certificate_der
            .as_mut()
            .unwrap()[0] ^= 1;
        assert!(changed_certificate.validate_for_policy(&policy).is_err());
        let mut missing_certificate = receipt.clone();
        missing_certificate.tls_peer_certificate_der = None;
        assert!(missing_certificate.validate_for_policy(&policy).is_err());
        let mut unknown_method = receipt.clone();
        unknown_method.acquisition_method = Some("caller-asserted-tls".into());
        assert!(unknown_method.validate_for_policy(&policy).is_err());
        let mut oversized_certificate = receipt;
        oversized_certificate.tls_peer_certificate_der =
            Some(vec![0; MAX_FUNDING_TLS_CERTIFICATE_BYTES + 1]);
        oversized_certificate.tls_peer_certificate_sha256 = Some(digest(
            oversized_certificate
                .tls_peer_certificate_der
                .as_ref()
                .unwrap(),
        ));
        assert!(oversized_certificate.validate_for_policy(&policy).is_err());
    }

    #[test]
    fn retained_binance_funding_records_match_independent_mark_prices_and_cash_math() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct FundingRecord {
            symbol: String,
            funding_time: i64,
            funding_rate: String,
            mark_price: String,
            rate_type: String,
        }

        const ROOT: &str = "../tests/fixtures/binance-funding-2026-12-01/";
        let selection: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/selection.json"
        )))
        .unwrap();
        let funding_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
        ));
        let mark_0000_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-0000.json"
        ));
        let mark_0800_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-0800.json"
        ));
        let mark_1600_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-1600.json"
        ));
        assert_eq!(selection["schema_version"], 1);
        assert_eq!(
            selection["source"],
            "Binance USDⓈ-M Futures public REST API"
        );
        assert_eq!(selection["symbol"], "BTCUSDT");
        assert_eq!(selection["settlement_date_utc"], "2026-12-01");
        let retrieval_windows = selection["retrieval_window_by_file_utc"]
            .as_object()
            .expect("per-response retrieval windows");
        assert_eq!(retrieval_windows.len(), 4);
        for (name, window) in retrieval_windows {
            let started = DateTime::parse_from_rfc3339(
                window["started_at_utc"].as_str().expect("retrieval start"),
            )
            .unwrap();
            let completed = DateTime::parse_from_rfc3339(
                window["completed_at_utc"]
                    .as_str()
                    .expect("retrieval completion"),
            )
            .unwrap();
            assert!(started <= completed, "invalid retrieval window for {name}");
        }
        for (name, bytes) in [
            ("funding-rate.json", funding_bytes.as_slice()),
            ("mark-price-0000.json", mark_0000_bytes.as_slice()),
            ("mark-price-0800.json", mark_0800_bytes.as_slice()),
            ("mark-price-1600.json", mark_1600_bytes.as_slice()),
        ] {
            let expected = selection["files"][name]["sha256"]
                .as_str()
                .expect("selected digest");
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                expected,
                "{ROOT}{name}"
            );
            assert_eq!(
                bytes.len(),
                selection["files"][name]["bytes"].as_u64().unwrap() as usize
            );
        }

        let records: Vec<FundingRecord> = serde_json::from_slice(funding_bytes).unwrap();
        let mark_klines: [Vec<Vec<serde_json::Value>>; 3] = [
            serde_json::from_slice(mark_0000_bytes).unwrap(),
            serde_json::from_slice(mark_0800_bytes).unwrap(),
            serde_json::from_slice(mark_1600_bytes).unwrap(),
        ];
        assert_eq!(records.len(), 3);
        assert_eq!(mark_klines.len(), records.len());

        let mut observations = Vec::with_capacity(records.len());
        for (record, klines) in records.iter().zip(&mark_klines) {
            assert_eq!(record.symbol, "BTCUSDT");
            assert_eq!(record.rate_type, "Regular");
            // Binance reports one historical fundingTime 7 ms after the
            // scheduled boundary. Normalize only within a strict 1-second
            // tolerance, while preserving the raw timestamp in the fixture.
            let scheduled_ms = record.funding_time / 28_800_000 * 28_800_000;
            assert!(record.funding_time - scheduled_ms <= 1_000);
            let boundary = DateTime::from_timestamp_millis(scheduled_ms).unwrap();
            assert_eq!(boundary.timestamp().rem_euclid(28_800), 0);
            assert_eq!(boundary.timestamp_subsec_nanos(), 0);
            let mark = Decimal::from_str(&record.mark_price).unwrap();
            let first_kline = klines.first().unwrap();
            assert_eq!(first_kline[0].as_i64().unwrap(), scheduled_ms);
            let candle_high = Decimal::from_str(first_kline[2].as_str().unwrap()).unwrap();
            let candle_low = Decimal::from_str(first_kline[3].as_str().unwrap()).unwrap();
            assert!(
                candle_low <= mark && mark <= candle_high,
                "funding mark price is outside its independent minute candle"
            );

            let rate = Decimal::from_str(&record.funding_rate).unwrap();
            observations.push(FundingObservation {
                symbol: record.symbol.clone(),
                venue: Venue::Binance,
                boundary,
                // Binance's historical response supplies fundingTime but no
                // separate publication timestamp. This is the explicit
                // settlement-boundary availability assumption in selection.json.
                published_at: boundary,
                rate_bps: rate * Decimal::from(10_000),
                settlement_price: mark,
            });
        }

        let policy = ObservedFundingPolicy {
            source_id: "binance-usdm-fapi-v1-fundingRate-2026-12-01".into(),
            observations: observations.clone(),
        };
        policy.validate(&[instrument()]).unwrap();

        for observation in &observations {
            let rate = observation.rate_bps / Decimal::from(10_000);
            for quantity in [dec!(1.25), dec!(-0.75)] {
                let movement = movement(observation, &instrument(), &position(quantity)).unwrap();
                // Independently restate Binance's signed linear funding cash
                // equation: positive longs pay; negative shorts receive.
                let independently_calculated =
                    Decimal::ZERO - quantity * observation.settlement_price * rate;
                assert_eq!(movement.balance_delta, independently_calculated);
                assert_eq!(
                    movement.price_source,
                    FundingPriceSource::ObservedSettlement
                );
            }
        }

        // Independently recompute fee-free fixed-unit 2x long and short
        // references over all three retained mark observations, including
        // actual funding cash flows at the 08:00 and 16:00 settlements.
        // These are research identities, not executable fills or liquidation
        // simulations.
        let capital = dec!(10000);
        let leverage = dec!(2);
        let units = capital * leverage / observations[0].settlement_price;
        let price_change = observations[2].settlement_price - observations[0].settlement_price;
        let funding_cash = observations[1..]
            .iter()
            .map(|observation| {
                Decimal::ZERO
                    - units
                        * observation.settlement_price
                        * (observation.rate_bps / Decimal::from(10_000))
            })
            .sum::<Decimal>();
        let long_equity = capital + units * price_change + funding_cash;
        let short_equity = capital - units * price_change - funding_cash;
        assert_eq!(long_equity.round_dp(8), dec!(10470.01089889));
        assert_eq!(short_equity.round_dp(8), dec!(9529.98910111));
    }

    #[test]
    fn retained_negative_binance_funding_record_reverses_long_short_cash_signs() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct FundingRecord {
            symbol: String,
            funding_time: i64,
            funding_rate: String,
            mark_price: String,
            rate_type: String,
        }

        const ROOT: &str = "../tests/fixtures/binance-funding-negative-2026-11-21/";
        let selection: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-negative-2026-11-21/selection.json"
        )))
        .unwrap();
        let funding_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-negative-2026-11-21/funding-rate.json"
        ));
        let mark_bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-negative-2026-11-21/mark-price.json"
        ));
        assert_eq!(selection["schema_version"], 1);
        assert_eq!(selection["symbol"], "BTCUSDT");
        assert_eq!(selection["settlement_date_utc"], "2026-11-21");
        for (name, bytes) in [
            ("funding-rate.json", funding_bytes.as_slice()),
            ("mark-price.json", mark_bytes.as_slice()),
        ] {
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                selection["files"][name]["sha256"].as_str().unwrap(),
                "{ROOT}{name}"
            );
            assert_eq!(
                bytes.len(),
                selection["files"][name]["bytes"].as_u64().unwrap() as usize
            );
            let window = &selection["retrieval_window_by_file_utc"][name];
            let started =
                DateTime::parse_from_rfc3339(window["started_at_utc"].as_str().unwrap()).unwrap();
            let completed =
                DateTime::parse_from_rfc3339(window["completed_at_utc"].as_str().unwrap()).unwrap();
            assert!(started <= completed);
        }

        let records: Vec<FundingRecord> = serde_json::from_slice(funding_bytes).unwrap();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.symbol, "BTCUSDT");
        assert_eq!(record.rate_type, "Regular");
        let scheduled_ms = 1_795_219_200_000_i64;
        assert!(record.funding_time >= scheduled_ms);
        assert!(record.funding_time - scheduled_ms <= 1_000);
        let boundary = DateTime::from_timestamp_millis(scheduled_ms).unwrap();
        let mark = Decimal::from_str(&record.mark_price).unwrap();
        let klines: Vec<Vec<serde_json::Value>> = serde_json::from_slice(mark_bytes).unwrap();
        let candle = klines.first().unwrap();
        assert_eq!(candle[0].as_i64().unwrap(), scheduled_ms);
        let low = Decimal::from_str(candle[3].as_str().unwrap()).unwrap();
        let high = Decimal::from_str(candle[2].as_str().unwrap()).unwrap();
        assert!(low <= mark && mark <= high);

        let rate = Decimal::from_str(&record.funding_rate).unwrap();
        assert!(rate < Decimal::ZERO);
        let observation = FundingObservation {
            symbol: record.symbol.clone(),
            venue: Venue::Binance,
            boundary,
            published_at: boundary,
            rate_bps: rate * Decimal::from(10_000),
            settlement_price: mark,
        };
        ObservedFundingPolicy {
            source_id: "binance-usdm-negative-funding-2026-11-21".into(),
            observations: vec![observation.clone()],
        }
        .validate(&[instrument()])
        .unwrap();

        for (quantity, expected_sign) in [(dec!(1.25), 1), (dec!(-0.75), -1)] {
            let movement = movement(&observation, &instrument(), &position(quantity)).unwrap();
            let independently_calculated =
                Decimal::ZERO - quantity * mark * (observation.rate_bps / Decimal::from(10_000));
            assert_eq!(movement.balance_delta, independently_calculated);
            assert_eq!(
                movement.balance_delta.cmp(&Decimal::ZERO),
                if expected_sign > 0 {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            );
        }
    }
}
