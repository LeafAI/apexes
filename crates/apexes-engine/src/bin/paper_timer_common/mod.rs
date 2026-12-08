//! Shared fresh-paper producer and offline-review configuration admission.
use apexes_backtest::observation_receipt::ObservationReceipt;
use apexes_core::{AssetClass, Instrument, MarketType, Venue, binance_network::BinanceNetwork};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::{collections::HashMap, io};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) version: u32,
    pub(crate) gateway_url: String,
    pub(crate) network: BinanceNetwork,
    pub(crate) instruments: Vec<Instrument>,
    pub(crate) initial_balances: HashMap<String, Decimal>,
    pub(crate) maker_bps: Decimal,
    pub(crate) taker_bps: Decimal,
    pub(crate) duration_secs: u64,
    pub(crate) max_event_age_secs: u64,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

impl Config {
    pub(crate) fn scope(&self) -> Vec<(Venue, String)> {
        self.instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect()
    }

    pub(crate) fn validate(&self) -> io::Result<()> {
        let url =
            url::Url::parse(&self.gateway_url).map_err(|_| invalid("gateway endpoint invalid"))?;
        if self.version != 1
            || self.network != BinanceNetwork::Testnet
            || url.scheme() != "ws"
            || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
            || url.port().is_none()
            || url.path() != "/market"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !(1..=3600).contains(&self.duration_secs)
            || !(1..=300).contains(&self.max_event_age_secs)
            || self.instruments.is_empty()
            || self.instruments.len() > 16
            || self.initial_balances.is_empty()
            || self.initial_balances.len() > 64
            || self.initial_balances.values().any(|v| *v < Decimal::ZERO)
            || [self.maker_bps, self.taker_bps]
                .iter()
                .any(|v| *v < Decimal::ZERO || *v > Decimal::from(100))
        {
            return Err(invalid("unsupported paper timer configuration"));
        }
        for instrument in &self.instruments {
            if instrument.venue != Venue::Binance
                || instrument.market_type != MarketType::Crypto
                || instrument.asset_class != AssetClass::Spot
                || instrument.tick_size <= Decimal::ZERO
                || instrument.lot_size <= Decimal::ZERO
                || instrument.multiplier != Decimal::ONE
                || instrument.base_currency == instrument.quote_currency
                || instrument
                    .base_currency
                    .as_deref()
                    .is_none_or(|s| !currency(s))
                || instrument
                    .quote_currency
                    .as_deref()
                    .is_none_or(|s| !currency(s))
                || !currency(&instrument.symbol)
                || instrument.symbol
                    != format!(
                        "{}{}",
                        instrument.base_currency.as_deref().unwrap_or_default(),
                        instrument.quote_currency.as_deref().unwrap_or_default()
                    )
            {
                return Err(invalid("invalid selected Spot instrument"));
            }
        }
        if self.initial_balances.keys().any(|s| !currency(s)) {
            return Err(invalid("invalid paper balance currency"));
        }
        ObservationReceipt::validate_scope(&self.scope()).map_err(io::Error::other)
    }
}

fn currency(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}
