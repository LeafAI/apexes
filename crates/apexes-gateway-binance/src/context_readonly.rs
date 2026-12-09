//! Credential-bearing gateway exposed to the context qualifier. The only
//! delegated operations are the five selected observation methods. All
//! order/recovery methods are unavailable, including synthetic defaults.
use super::*;
use apexes_core::{
    FuturesFeeSchedule, SpotWalletSnapshot, UsdmPositionRiskObservation, UsdmWalletSnapshot,
};

pub struct ContextReadOnlyGateway {
    inner: BinanceExecutionGateway,
    instrument: Instrument,
}

const REFUSED: &str = "operation outside read-only context qualification scope";

impl ContextReadOnlyGateway {
    /// Exact selected instrument and fixed mainnet endpoints. The underlying
    /// full gateway is private and additionally has a signed REST allowlist.
    /// This is not a proof that the provisioned API key is read-only.
    pub fn new(
        instrument: Instrument,
        api_key: String,
        api_secret: String,
    ) -> Result<Self, &'static str> {
        let family = match instrument.asset_class {
            AssetClass::Spot if apexes_core::spot_wallet::wallet_pair(&instrument).is_some() => {
                ApiFamily::Spot
            }
            AssetClass::Perpetual if UsdmPositionRiskObservation::supports(&instrument) => {
                ApiFamily::Futures
            }
            _ => return Err("unsupported read-only qualification instrument"),
        };
        if instrument.tick_size <= Decimal::ZERO || instrument.lot_size <= Decimal::ZERO {
            return Err("invalid read-only qualification instrument increments");
        }
        let rest = BinanceRestClient::for_context_qualification(
            family,
            &instrument.symbol,
            api_key,
            api_secret,
        )?;
        // No credential-bearing user stream signer. No user stream or
        // underlying gateway access is exposed by this wrapper.
        let inner = BinanceExecutionGateway {
            rest,
            spot_only: family == ApiFamily::Spot,
            spot_ws_api: String::new(),
            signer: std::sync::Arc::new(crate::auth::HmacSigner::new(String::new(), String::new())),
            recv_window_ms: 5000,
            leverage_cache: Mutex::new(HashMap::new()),
        };
        Ok(Self { inner, instrument })
    }

    fn selected(&self, instrument: &Instrument, product: AssetClass) -> bool {
        self.instrument.asset_class == product && &self.instrument == instrument
    }

    fn reject() -> GatewayOutcome {
        GatewayOutcome::Rejected {
            reason: REFUSED.into(),
        }
    }
}

#[async_trait]
impl ExecutionGateway for ContextReadOnlyGateway {
    fn supports_wallet_snapshot(&self, product: AssetClass) -> bool {
        product == self.instrument.asset_class && self.inner.supports_wallet_snapshot(product)
    }

    fn supports_fee_schedule(&self, instrument: &Instrument) -> bool {
        self.selected(instrument, instrument.asset_class)
            && self.inner.supports_fee_schedule(instrument)
    }

    fn supports_usdm_position_risk(&self, instrument: &Instrument) -> bool {
        self.selected(instrument, AssetClass::Perpetual)
            && self.inner.supports_usdm_position_risk(instrument)
    }

    async fn spot_wallet_snapshot(&self) -> Result<SpotWalletSnapshot, String> {
        if !self.supports_wallet_snapshot(AssetClass::Spot) {
            return Err(REFUSED.into());
        }
        self.inner.spot_wallet_snapshot().await
    }

    async fn usdm_wallet_snapshot(&self) -> Result<UsdmWalletSnapshot, String> {
        if !self.supports_wallet_snapshot(AssetClass::Perpetual) {
            return Err(REFUSED.into());
        }
        self.inner.usdm_wallet_snapshot().await
    }

    async fn spot_fee_schedule(&self, instrument: &Instrument) -> Result<SpotFeeSchedule, String> {
        if !self.selected(instrument, AssetClass::Spot) {
            return Err(REFUSED.into());
        }
        self.inner.spot_fee_schedule(instrument).await
    }

    async fn futures_fee_schedule(
        &self,
        instrument: &Instrument,
    ) -> Result<FuturesFeeSchedule, String> {
        if !self.selected(instrument, AssetClass::Perpetual) {
            return Err(REFUSED.into());
        }
        self.inner.futures_fee_schedule(instrument).await
    }

    async fn usdm_position_risk(
        &self,
        instrument: &Instrument,
    ) -> Result<UsdmPositionRiskObservation, String> {
        if !self.supports_usdm_position_risk(instrument) {
            return Err(REFUSED.into());
        }
        self.inner.usdm_position_risk(instrument).await
    }

    async fn submit_order(&self, _order: &Order) -> GatewayOutcome {
        Self::reject()
    }
    async fn submit_bounded_spot_buy(&self, _order: &Order, _cap: Decimal) -> GatewayOutcome {
        Self::reject()
    }
    async fn cancel_order(&self, _order: &Order) -> GatewayOutcome {
        Self::reject()
    }
    async fn amend_order(&self, _order: &Order, _amend: &OrderAmend) -> GatewayOutcome {
        Self::reject()
    }

    async fn query_order_status(&self, _order: &Order) -> Result<Option<OrderStatus>, String> {
        Err(REFUSED.into())
    }
    async fn query_all_open_orders(
        &self,
        _product: AssetClass,
    ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
        Err(REFUSED.into())
    }
    async fn count_foreign_open_orders(&self, _product: AssetClass) -> Result<usize, String> {
        Err(REFUSED.into())
    }
    async fn query_fills_for_order(&self, _order: &Order) -> Result<Vec<ExchangeFill>, String> {
        Err(REFUSED.into())
    }
    // Every other optional trait method uses its fail-closed default.
}

#[cfg(test)]
#[path = "context_readonly_tests.rs"]
mod tests;
