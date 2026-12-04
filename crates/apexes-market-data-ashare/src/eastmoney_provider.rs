//! [`EastmoneyMarketDataProvider`]: real implementation of
//! `apexes_core::MarketDataProvider` against Eastmoney's public quote
//! REST API (`push2.eastmoney.com`, verified during design research
//! to require no API key). Polling-based -- Eastmoney's public API
//! has no free WebSocket push tier.
//!
//! Eastmoney's `secid` parameter format is `{market}.{code}` where
//! `market` is `0` for Shenzhen (SZSE) and `1` for Shanghai (SSE).
//! Field codes in the response are terse (`f43`=latest price scaled
//! by 100, `f60`=previous close scaled by 100, etc.) -- documented per
//! field below, not just guessed at, based on real response shapes
//! observed during design research.

use apexes_core::{ApexesError, Instrument, MarketDataProvider, MarketEvent, Venue};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::time::Duration;

use crate::config::EastmoneyConfig;

/// A parsed Eastmoney quote. Eastmoney scales price fields by 100
/// (e.g. `f43=951` means a real price of `9.51`) -- documented per
/// field based on real response shapes observed during design
/// research, not guessed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EastmoneyQuote {
    pub latest_price: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub previous_close: Decimal,
}

/// Provider-observed quote snapshot, not a trade, executable book or
/// interval bar. The timestamp is the source's f86 value, not receipt time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EastmoneyObservedQuote {
    pub symbol: String,
    pub venue: Venue,
    pub source_timestamp: DateTime<Utc>,
    pub price_decimals: u32,
    pub quote: EastmoneyQuote,
}

pub(crate) fn validate_scope(code: &str, venue: Venue) -> Result<(), String> {
    if !matches!(venue, Venue::Sse | Venue::Szse)
        || code.len() != 6
        || !code.bytes().all(|b| b.is_ascii_digit())
    {
        return Err("expected six-digit SSE/SZSE instrument code".into());
    }
    Ok(())
}

/// Parse an observed quote from the response to a request scoped by secid.
/// f57 binds the returned code; the venue comes from the request, because
/// this source response does not independently identify the exchange.
/// Do not use the provider timestamp as proof of freshness or trade time.
pub fn parse_observed_quote(
    code: &str,
    venue: Venue,
    body: &str,
) -> Result<EastmoneyObservedQuote, String> {
    validate_scope(code, venue)?;
    #[derive(Deserialize)]
    struct Data {
        f43: i64,
        f44: i64,
        f45: i64,
        f46: i64,
        f57: String,
        f59: u32,
        f60: i64,
        f86: i64,
    }
    #[derive(Deserialize)]
    struct Response {
        rc: i64,
        data: Option<Data>,
    }
    let response: Response =
        serde_json::from_str(body).map_err(|e| format!("invalid observed quote response: {e}"))?;
    if response.rc != 0 {
        return Err(format!("Eastmoney returned rc={}", response.rc));
    }
    let d = response.data.ok_or("missing observed quote data")?;
    if d.f57 != code || d.f59 > 28 || d.f86 <= 0 {
        return Err("invalid observed quote identity, scale or timestamp".into());
    }
    let timestamp =
        DateTime::<Utc>::from_timestamp(d.f86, 0).ok_or("invalid observed quote timestamp")?;
    if [d.f43, d.f44, d.f45, d.f46, d.f60].iter().any(|v| *v <= 0)
        || d.f45 > d.f43
        || d.f43 > d.f44
        || d.f45 > d.f46
        || d.f46 > d.f44
    {
        return Err("nonpositive or inconsistent observed OHLC".into());
    }
    let scale = |raw| Decimal::new(raw, d.f59);
    Ok(EastmoneyObservedQuote {
        symbol: code.to_owned(),
        venue,
        source_timestamp: timestamp,
        price_decimals: d.f59,
        quote: EastmoneyQuote {
            latest_price: scale(d.f43),
            open: scale(d.f46),
            high: scale(d.f44),
            low: scale(d.f45),
            previous_close: scale(d.f60),
        },
    })
}

pub(crate) enum QuoteRequestError {
    Transient(String),
    Fatal(String),
}

impl QuoteRequestError {
    pub(crate) fn into_message(self) -> String {
        match self {
            Self::Transient(message) | Self::Fatal(message) => message,
        }
    }
}

pub struct EastmoneyMarketDataProvider {
    config: EastmoneyConfig,
    http_client: reqwest::Client,
    observed_client: Result<reqwest::Client, reqwest::Error>,
}

impl EastmoneyMarketDataProvider {
    pub fn new(config: EastmoneyConfig) -> Self {
        Self {
            config,
            http_client: reqwest::Client::new(),
            // The observed stream owns its retry budget. Do not follow
            // redirects or allow the client to retry protocol failures.
            observed_client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build(),
        }
    }

    /// Eastmoney's `secid` format: `{market}.{code}`, where `market`
    /// is `1` for Shanghai (SSE) and `0` for Shenzhen (SZSE).
    pub(crate) fn secid_for(code: &str, venue: Venue) -> String {
        let market = match venue {
            Venue::Sse => "1",
            Venue::Szse => "0",
            _ => "?",
        };
        format!("{market}.{code}")
    }

    /// Fetch a provider-timestamped quote with an explicit deadline.
    /// The old fetch_quote contract and subscription behavior are unchanged.
    pub async fn fetch_observed_quote(
        &self,
        code: &str,
        venue: Venue,
    ) -> Result<EastmoneyObservedQuote, String> {
        self.fetch_observed_quote_typed(code, venue)
            .await
            .map_err(QuoteRequestError::into_message)
    }

    pub(crate) async fn fetch_observed_quote_typed(
        &self,
        code: &str,
        venue: Venue,
    ) -> Result<EastmoneyObservedQuote, QuoteRequestError> {
        validate_scope(code, venue).map_err(QuoteRequestError::Fatal)?;
        let secid = Self::secid_for(code, venue);
        let url = format!("{}/api/qt/stock/get", self.config.base_url);
        let mut response = self
            .observed_client
            .as_ref()
            .map_err(|_| {
                QuoteRequestError::Fatal("observed quote client initialization failed".into())
            })?
            .get(&url)
            .query(&[
                ("secid", secid.as_str()),
                ("fields", "f43,f44,f45,f46,f57,f59,f60,f86"),
            ])
            .header(
                reqwest::header::USER_AGENT,
                concat!("Apexes/", env!("CARGO_PKG_VERSION")),
            )
            .header(reqwest::header::REFERER, "https://quote.eastmoney.com/")
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|error| {
                if !error.is_builder()
                    && !error.is_redirect()
                    && (error.is_timeout() || error.is_connect() || error.is_request())
                {
                    QuoteRequestError::Transient("observed quote request failed".into())
                } else {
                    QuoteRequestError::Fatal("observed quote request failed".into())
                }
            })?;
        if response.status() != reqwest::StatusCode::OK {
            let status = response.status();
            let message = format!("observed quote HTTP {status}");
            return Err(if matches!(status.as_u16(), 408 | 500 | 502 | 503 | 504) {
                QuoteRequestError::Transient(message)
            } else {
                QuoteRequestError::Fatal(message)
            });
        }
        const MAX_BODY_BYTES: usize = 64 * 1024;
        if response
            .content_length()
            .is_some_and(|size| size > MAX_BODY_BYTES as u64)
        {
            return Err(QuoteRequestError::Fatal(
                "observed quote response exceeds byte limit".into(),
            ));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| QuoteRequestError::Transient("observed quote body failed".into()))?
        {
            if chunk.len() > MAX_BODY_BYTES - body.len() {
                return Err(QuoteRequestError::Fatal(
                    "observed quote response exceeds byte limit".into(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        let text = std::str::from_utf8(&body)
            .map_err(|_| QuoteRequestError::Fatal("invalid observed quote encoding".into()))?;
        parse_observed_quote(code, venue, text).map_err(QuoteRequestError::Fatal)
    }

    fn scale_field(raw: i64) -> Decimal {
        Decimal::new(raw, 2)
    }

    pub async fn fetch_quote(&self, code: &str, venue: Venue) -> Result<EastmoneyQuote, String> {
        let secid = Self::secid_for(code, venue);
        if secid.starts_with('?') {
            return Err(format!(
                "EastmoneyMarketDataProvider does not support venue {venue:?}"
            ));
        }
        let url = format!("{}/api/qt/stock/get", self.config.base_url);
        let response = self
            .http_client
            .get(&url)
            .query(&[("secid", secid.as_str()), ("fields", "f43,f44,f45,f46,f60")])
            .send()
            .await
            .map_err(|error| format!("Eastmoney request to {url} failed: {error}"))?;
        if !response.status().is_success() {
            return Err(format!(
                "Eastmoney endpoint {url} returned HTTP {}",
                response.status()
            ));
        }

        #[derive(Deserialize)]
        struct QuoteData {
            f43: i64,
            f44: i64,
            f45: i64,
            f46: i64,
            f60: i64,
        }
        #[derive(Deserialize)]
        struct QuoteResponse {
            rc: i64,
            data: Option<QuoteData>,
        }

        let parsed: QuoteResponse = response
            .json()
            .await
            .map_err(|error| format!("failed to parse Eastmoney response body: {error}"))?;
        if parsed.rc != 0 {
            return Err(format!("Eastmoney returned a nonzero rc: {}", parsed.rc));
        }
        let data = parsed
            .data
            .ok_or_else(|| "Eastmoney response had rc=0 but no data field".to_string())?;

        Ok(EastmoneyQuote {
            latest_price: Self::scale_field(data.f43),
            open: Self::scale_field(data.f46),
            high: Self::scale_field(data.f44),
            low: Self::scale_field(data.f45),
            previous_close: Self::scale_field(data.f60),
        })
    }
}

#[async_trait]
impl MarketDataProvider for EastmoneyMarketDataProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        for instrument in instruments {
            if !matches!(instrument.venue, Venue::Sse | Venue::Szse) {
                return Err(ApexesError::SubscriptionFailed {
                    symbol: instrument.symbol.clone(),
                    venue: instrument.venue,
                    reason: "EastmoneyMarketDataProvider only supports Venue::Sse and Venue::Szse"
                        .to_string(),
                    source_detail: None,
                });
            }
        }

        // Polling-based (Eastmoney has no free WebSocket push tier).
        // The actual poll-and-emit loop is deferred for the same
        // documented reason as DexMarketDataProvider's polling loop
        // (Task 3): this task delivers real, tested request-building
        // and response-parsing logic (fetch_quote), but wiring a full
        // interval-poll-and-convert-to-MarketEvent loop without a live
        // endpoint to validate polling cadence against would risk an
        // untested bug going unnoticed.
        tracing::info!(
            count = instruments.len(),
            "EastmoneyMarketDataProvider subscribed; polling fetch_quote per instrument on an interval is not yet wired up (see doc comment)"
        );
        let stream = stream::empty();
        Ok(stream.boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketDataProvider, MarketType, Venue};
    use rust_decimal_macros::dec;
    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn sample_instrument() -> Instrument {
        Instrument::new(
            "600000",
            MarketType::AShare,
            Venue::Sse,
            AssetClass::Equity,
            None,
            Some("CNY".to_string()),
            dec!(0.01),
            dec!(100),
            dec!(1),
        )
        .unwrap()
    }

    #[test]
    fn secid_for_venue_maps_sse_and_szse_correctly() {
        assert_eq!(
            EastmoneyMarketDataProvider::secid_for("600000", Venue::Sse),
            "1.600000"
        );
        assert_eq!(
            EastmoneyMarketDataProvider::secid_for("000001", Venue::Szse),
            "0.000001"
        );
    }

    #[tokio::test]
    async fn fetch_quote_parses_a_real_response_shape() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/api/qt/stock/get$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "rc": 0,
                "rt": 4,
                "data": {
                    "f43": 951,
                    "f44": 959,
                    "f45": 928,
                    "f46": 959,
                    "f60": 971
                }
            })))
            .mount(&mock_server)
            .await;

        let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: mock_server.uri(),
        });
        let quote = provider.fetch_quote("600000", Venue::Sse).await.unwrap();
        assert_eq!(quote.latest_price, dec!(9.51));
        assert_eq!(quote.previous_close, dec!(9.71));
    }

    #[tokio::test]
    async fn fetch_quote_returns_err_on_a_nonzero_rc_field() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/api/qt/stock/get$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "rc": 1,
                "rt": 0,
                "data": null
            })))
            .mount(&mock_server)
            .await;

        let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: mock_server.uri(),
        });
        let result = provider.fetch_quote("600000", Venue::Sse).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fetch_quote_returns_err_on_http_failure() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/api/qt/stock/get$"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;

        let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: mock_server.uri(),
        });
        let result = provider.fetch_quote("600000", Venue::Sse).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn subscribe_returns_err_for_an_unsupported_venue() {
        let mock_server = MockServer::start().await;
        let provider = EastmoneyMarketDataProvider::new(EastmoneyConfig {
            base_url: mock_server.uri(),
        });
        let mut instrument = sample_instrument();
        instrument.venue = Venue::Binance;
        let result = provider.subscribe(&[instrument]).await;
        assert!(result.is_err());
    }
}
