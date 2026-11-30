use apexes_core::binance_network::BinanceNetwork;
use barter_data::exchange::{ExchangeServer, binance::Binance};

/// Opt-in quiet-bar public Spot trades and ticks use the same canonical standard TLS
/// endpoint as public raw depth capture. Keep legacy subscriptions unchanged.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default)]
pub(crate) struct BinanceServerSpotPublic;

impl ExchangeServer for BinanceServerSpotPublic {
    const ID: barter_instrument::exchange::ExchangeId =
        barter_instrument::exchange::ExchangeId::BinanceSpot;

    fn websocket_url() -> &'static str {
        BinanceNetwork::Mainnet.spot_public_capture_ws()
    }
}

pub(crate) type BinanceSpotPublic = Binance<BinanceServerSpotPublic>;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quiet_spot_trades_use_canonical_public_endpoint() {
        assert_eq!(
            BinanceServerSpotPublic::websocket_url(),
            BinanceNetwork::Mainnet.spot_public_capture_ws()
        );
        assert_ne!(
            BinanceServerSpotPublic::websocket_url(),
            BinanceNetwork::Mainnet.endpoints().spot_market_ws
        );
        assert_eq!(
            BinanceServerSpotPublic::ID,
            barter_instrument::exchange::ExchangeId::BinanceSpot
        );
    }
}
