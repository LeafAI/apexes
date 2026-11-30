use apexes_core::binance_network::BinanceNetwork;
use apexes_core::{ApexesError, AssetClass, Instrument, MarketDataProvider, MarketEvent, Venue};
use async_trait::async_trait;
use futures::stream::BoxStream;
use tokio_stream::wrappers::UnboundedReceiverStream;

/// Which Binance market this instrument's data comes from -- Spot public
/// market data and USDS-M Perpetual Futures public market data are
/// separate `barter-data` exchange types (`BinanceSpot` vs.
/// `BinanceFuturesUsd`) with separate WebSocket hosts, so every
/// ingestion task takes this enum to know which one to use per
/// subscription batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceExchangeKind {
    Spot,
    Perpetual,
}

/// Filters `instruments` down to those tradable via this provider:
/// `Venue::Binance` + (`AssetClass::Spot` or `AssetClass::Perpetual`).
/// Non-matching instruments are skipped with a warning rather than
/// causing the whole call to fail. Returns `(spot_instruments,
/// perpetual_instruments)` so `subscribe` can route each group to its
/// own `BinanceExchangeKind`.
fn filter_binance_instruments(instruments: &[Instrument]) -> (Vec<&Instrument>, Vec<&Instrument>) {
    let mut spot = Vec::new();
    let mut perpetual = Vec::new();
    for instrument in instruments {
        if instrument.venue != Venue::Binance {
            tracing::warn!(
                symbol = %instrument.symbol,
                venue = ?instrument.venue,
                "skipping instrument: BinanceMarketDataProvider only supports Venue::Binance"
            );
            continue;
        }
        match instrument.asset_class {
            AssetClass::Spot => spot.push(instrument),
            AssetClass::Perpetual => perpetual.push(instrument),
            other => {
                tracing::warn!(
                    symbol = %instrument.symbol,
                    asset_class = ?other,
                    "skipping instrument: BinanceMarketDataProvider only supports AssetClass::Spot and AssetClass::Perpetual"
                );
            }
        }
    }
    (spot, perpetual)
}

/// A `MarketDataProvider` backed by Binance Spot and USDS-M Perpetual
/// public WebSocket feeds, via `barter-data` (plus a hand-rolled
/// mark-price stream for Perpetual). Produces `Trade`, `Tick`, `Depth`,
/// self-aggregated `Bar`, and (Perpetual only) `MarkPrice` events.
///
/// [`Self::new`] targets mainnet. [`Self::for_network`] selects the Spot
/// Test Network: Spot only (there is no Futures testnet here), trades,
/// ticks and bars, and **no depth** -- `barter-data` implements L2 only for
/// the mainnet type.
pub struct BinanceMarketDataProvider {
    network: BinanceNetwork,
    quiet_bars: bool,
}

impl BinanceMarketDataProvider {
    pub fn new() -> Self {
        Self {
            network: BinanceNetwork::Mainnet,
            quiet_bars: false,
        }
    }

    pub fn for_network(network: BinanceNetwork) -> Self {
        Self {
            network,
            quiet_bars: false,
        }
    }

    /// Opt in to timer finalization of nonempty bars during quiet periods.
    /// Mainnet Spot trades and ticks use the canonical public TLS endpoint;
    /// depth uses the native-range public snapshot/delta synchronizer.
    pub fn with_quiet_bars(mut self, enabled: bool) -> Self {
        self.quiet_bars = enabled;
        self
    }

    pub fn network(&self) -> BinanceNetwork {
        self.network
    }
}

impl Default for BinanceMarketDataProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl MarketDataProvider for BinanceMarketDataProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        let (spot, mut perpetual) = filter_binance_instruments(instruments);
        if self.network == BinanceNetwork::Testnet && !perpetual.is_empty() {
            tracing::warn!(
                count = perpetual.len(),
                "skipping Perpetual instruments: the Binance testnet is Spot only"
            );
            perpetual.clear();
        }
        let network = self.network;
        let quiet_bars = self.quiet_bars;

        if spot.is_empty() && perpetual.is_empty() {
            return Err(ApexesError::SubscriptionFailed {
                symbol: instruments
                    .first()
                    .map(|i| i.symbol.clone())
                    .unwrap_or_default(),
                venue: Venue::Binance,
                reason: "no instruments matched Venue::Binance + (AssetClass::Spot or AssetClass::Perpetual) after filtering"
                    .to_string(),
                source_detail: None,
            });
        }

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();

        if !spot.is_empty() {
            let symbols: Vec<String> = spot.iter().map(|i| i.symbol.clone()).collect();
            spawn_task_thread("trade_task_spot", {
                let symbols = symbols.clone();
                let tx = tx.clone();
                move || {
                    crate::trade_task::run(
                        symbols,
                        BinanceExchangeKind::Spot,
                        network,
                        tx,
                        quiet_bars,
                    )
                }
            });
            spawn_task_thread("ticker_task_spot", {
                let symbols = symbols.clone();
                let tx = tx.clone();
                move || {
                    crate::ticker_task::run_with_public_transport(
                        symbols,
                        BinanceExchangeKind::Spot,
                        network,
                        tx,
                        quiet_bars,
                    )
                }
            });
            if network == BinanceNetwork::Mainnet {
                spawn_task_thread("depth_task_spot", {
                    let tx = tx.clone();
                    move || {
                        if quiet_bars {
                            crate::public_spot_depth::run(symbols, tx);
                        } else {
                            crate::depth_task::run(symbols, BinanceExchangeKind::Spot, tx);
                        }
                    }
                });
            } else {
                tracing::info!("order-book depth is not available on the Binance testnet");
            }
        }

        if !perpetual.is_empty() {
            let symbols: Vec<String> = perpetual.iter().map(|i| i.symbol.clone()).collect();
            spawn_task_thread("trade_task_perpetual", {
                let symbols = symbols.clone();
                let tx = tx.clone();
                move || {
                    crate::trade_task::run(
                        symbols,
                        BinanceExchangeKind::Perpetual,
                        network,
                        tx,
                        quiet_bars,
                    )
                }
            });
            spawn_task_thread("ticker_task_perpetual", {
                let symbols = symbols.clone();
                let tx = tx.clone();
                move || {
                    crate::ticker_task::run(symbols, BinanceExchangeKind::Perpetual, network, tx)
                }
            });
            spawn_task_thread("depth_task_perpetual", {
                let symbols = symbols.clone();
                let tx = tx.clone();
                move || crate::depth_task::run(symbols, BinanceExchangeKind::Perpetual, tx)
            });
            spawn_task_thread("mark_price_task", {
                let tx = tx.clone();
                move || crate::mark_price_task::run(symbols, tx)
            });
        }

        Ok(Box::pin(UnboundedReceiverStream::new(rx)))
    }
}

/// Runs a market-data task on a dedicated OS thread. The task blocks that
/// thread for its whole life and owns its runtimes (`crate::supervised`
/// builds a fresh one per connection attempt): `barter-data` 0.11's
/// `StreamBuilder::init()` awaits non-`Send` futures, so it cannot be
/// `tokio::spawn`ed onto a multi-threaded runtime, and a fresh runtime per
/// attempt is what lets a dead connection's tasks be torn down.
fn spawn_task_thread<F>(task_name: &'static str, task: F)
where
    F: FnOnce() + Send + 'static,
{
    let spawned = std::thread::Builder::new()
        .name(task_name.to_string())
        .spawn(task);
    if let Err(error) = spawned {
        tracing::warn!(
            ?error,
            task_name,
            "failed to spawn market-data task thread, task will not run"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::MarketType;
    use rust_decimal_macros::dec;

    fn binance_spot_instrument(symbol: &str) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            None,
            None,
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    fn non_binance_instrument() -> Instrument {
        Instrument::new(
            "600519",
            MarketType::AShare,
            Venue::Sse,
            AssetClass::Equity,
            None,
            None,
            dec!(0.01),
            dec!(100),
            dec!(1),
        )
        .unwrap()
    }

    fn binance_perpetual_instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            None,
            None,
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    fn binance_unsupported_asset_class_instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Future,
            None,
            None,
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    #[test]
    fn filters_out_non_binance_venue() {
        let instruments = vec![non_binance_instrument(), binance_spot_instrument("BTCUSDT")];
        let (spot, perpetual) = filter_binance_instruments(&instruments);
        assert_eq!(spot.len(), 1);
        assert_eq!(spot[0].symbol, "BTCUSDT");
        assert!(perpetual.is_empty());
    }

    #[test]
    fn filters_out_unsupported_asset_class() {
        let instruments = vec![
            binance_unsupported_asset_class_instrument(),
            binance_spot_instrument("ETHUSDT"),
        ];
        let (spot, perpetual) = filter_binance_instruments(&instruments);
        assert_eq!(spot.len(), 1);
        assert_eq!(spot[0].symbol, "ETHUSDT");
        assert!(perpetual.is_empty());
    }

    #[test]
    fn keeps_binance_spot_instruments() {
        let instruments = vec![
            binance_spot_instrument("BTCUSDT"),
            binance_spot_instrument("ETHUSDT"),
        ];
        let (spot, perpetual) = filter_binance_instruments(&instruments);
        assert_eq!(spot.len(), 2);
        assert!(perpetual.is_empty());
    }

    #[test]
    fn perpetual_instruments_are_kept_separately_from_spot() {
        let instruments = vec![
            binance_spot_instrument("BTCUSDT"),
            binance_perpetual_instrument(),
        ];
        let (spot, perpetual) = filter_binance_instruments(&instruments);
        assert_eq!(spot.len(), 1);
        assert_eq!(spot[0].symbol, "BTCUSDT");
        assert_eq!(perpetual.len(), 1);
        assert_eq!(perpetual[0].symbol, "BTCUSDT");
    }

    #[tokio::test]
    async fn subscribe_returns_subscription_failed_when_all_instruments_filtered_out() {
        let provider = BinanceMarketDataProvider::new();
        let instruments = vec![non_binance_instrument()];

        let result = provider.subscribe(&instruments).await;

        assert!(matches!(
            result,
            Err(ApexesError::SubscriptionFailed { .. })
        ));
    }
}
