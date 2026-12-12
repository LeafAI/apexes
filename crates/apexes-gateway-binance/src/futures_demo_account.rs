//! Read-only USD-M demo startup admission. Never reads Spot wallets or
//! sends an order. Existing positions and all open orders are refused;
//! recovery of nonflat accounts requires a durable ownership journal and
//! user-stream reconciliation, not a guess based on REST absence.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use apexes_core::{MarginMode, UsdmEnvironment};
use apexes_oms::futures_demo_ownership::{
    FuturesDemoOwner, FuturesDemoOwnershipLease, FuturesDemoOwnershipPhase,
};
use chrono::Utc;
use reqwest::header::{ACCEPT, HeaderValue};
use rust_decimal::Decimal;
use serde::{Deserialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::futures_demo_rules::{DemoRuleError, DemoSymbolRules, ExchangeInfo};
use crate::signing::sign_query_string;

#[path = "futures_demo_reconciliation.rs"]
pub mod reconciliation;

#[cfg(test)]
const HOST: &str = "https://demo-fapi.binance.com";
const MAX_BODY: usize = 2 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_CLOCK_RTT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoAccountError {
    #[error("invalid futures demo credentials")]
    Credentials,
    #[error("invalid startup policy")]
    Policy,
    #[error("demo transport unavailable")]
    Transport,
    #[error("demo exchange refused a read (HTTP {0})")]
    Http(u16),
    #[error("demo symbol rule admission failed: {0}")]
    Rules(DemoRuleError),
    #[error("demo response invalid")]
    Response,
    #[error("demo clock is not qualified")]
    Clock,
    #[error("demo account is not tradable in one-way single-asset mode")]
    AccountMode,
    #[error("demo symbol margin/leverage does not match startup policy")]
    SymbolConfig,
    #[error("existing position, reserved margin, or order requires reconciliation")]
    NonFlat,
    #[error("USDT collateral is insufficient or inconsistent")]
    Collateral,
    #[error("demo inventory changed during startup observation")]
    Changed,
    #[error("demo ownership or lease does not match selected startup")]
    Ownership,
    #[error("demo startup observation timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoStartupPolicy {
    symbol: String,
    leverage: u8,
    margin_mode: MarginMode,
    minimum_available_usdt: Decimal,
}

impl DemoStartupPolicy {
    pub fn new(
        symbol: &str,
        leverage: u8,
        margin_mode: MarginMode,
        minimum_available_usdt: Decimal,
    ) -> Result<Self, DemoAccountError> {
        if !valid_symbol(symbol)
            || !(1..=5).contains(&leverage)
            || minimum_available_usdt <= Decimal::ZERO
        {
            return Err(DemoAccountError::Policy);
        }
        Ok(Self {
            symbol: symbol.to_owned(),
            leverage,
            margin_mode,
            minimum_available_usdt,
        })
    }
}

fn valid_symbol(symbol: &str) -> bool {
    symbol.strip_suffix("USDT").is_some_and(|base| {
        (1..=14).contains(&base.len())
            && base
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    })
}

/// A bounded read-only observation, NOT permission to submit. The
/// caller still needs product-scoped persistence/ownership, account
/// stream continuity, risk checks and an exclusive writer policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoFlatInventory {
    pub symbol: String,
    pub leverage: u8,
    pub margin_mode: MarginMode,
    pub wallet_usdt: Decimal,
    pub available_usdt: Decimal,
    pub exchange_max_notional: Decimal,
    pub credential_fingerprint: String,
    pub symbol_rules: DemoSymbolRules,
}

impl DemoFlatInventory {
    /// Preflight an explicit opening intent using the account's observed
    /// terms and verified demo symbol rules. This is not submission authority.
    pub fn validate_opening_intent(
        &self,
        intent: &apexes_strategy::OrderIntent,
        mark: &apexes_core::MarkPriceUpdate,
        now: chrono::DateTime<Utc>,
        local_notional_cap: Decimal,
    ) -> Result<Decimal, DemoRuleError> {
        if intent.symbol != self.symbol
            || intent.leverage != Some(Decimal::from(self.leverage))
            || intent.margin_mode != Some(self.margin_mode)
        {
            return Err(DemoRuleError::Scope);
        }
        if local_notional_cap <= Decimal::ZERO || local_notional_cap > Decimal::from(1000) {
            return Err(DemoRuleError::MaximumNotional);
        }
        self.symbol_rules.check_opening(
            intent,
            mark,
            now,
            local_notional_cap.min(self.exchange_max_notional),
        )
    }
}

#[derive(Clone, Copy)]
enum Read {
    AccountConfig,
    SymbolConfig,
    Account,
    Positions,
    Orders,
    AlgoOrders,
}

impl Read {
    fn path(self) -> &'static str {
        match self {
            Self::AccountConfig => "/fapi/v1/accountConfig",
            Self::SymbolConfig => "/fapi/v1/symbolConfig",
            Self::Account => "/fapi/v3/account",
            Self::Positions => "/fapi/v3/positionRisk",
            Self::Orders => "/fapi/v1/openOrders",
            Self::AlgoOrders => "/fapi/v1/openAlgoOrders",
        }
    }

    fn query(self, policy: &DemoStartupPolicy, timestamp: i64) -> String {
        let time = format!("timestamp={timestamp}&recvWindow=5000");
        // Global inventories must remain global: another symbol's order
        // or position can consume shared collateral.
        if matches!(self, Self::SymbolConfig) {
            format!("symbol={}&{time}", policy.symbol)
        } else {
            time
        }
    }
}

fn exact(raw: &str) -> Result<Decimal, DemoAccountError> {
    if raw.is_empty()
        || raw.len() > 32
        || !raw
            .strip_prefix('-')
            .unwrap_or(raw)
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.')
    {
        return Err(DemoAccountError::Response);
    }
    Decimal::from_str_exact(raw).map_err(|_| DemoAccountError::Response)
}

fn zero_all(values: &[&str]) -> Result<(), DemoAccountError> {
    for value in values {
        if !exact(value)?.is_zero() {
            return Err(DemoAccountError::NonFlat);
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Clock {
    server_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountConfig {
    can_trade: bool,
    dual_side_position: bool,
    multi_assets_margin: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SymbolConfig {
    symbol: String,
    margin_type: String,
    is_auto_add_margin: bool,
    leverage: u8,
    max_notional_value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Asset {
    asset: String,
    wallet_balance: String,
    margin_balance: String,
    available_balance: String,
    unrealized_profit: String,
    initial_margin: String,
    maint_margin: String,
    position_initial_margin: String,
    open_order_initial_margin: String,
    cross_un_pnl: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountPosition {
    symbol: String,
    position_side: String,
    position_amt: String,
    isolated_margin: String,
    isolated_wallet: String,
    initial_margin: String,
    maint_margin: String,
    notional: String,
    unrealized_profit: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Account {
    total_wallet_balance: String,
    total_margin_balance: String,
    available_balance: String,
    total_initial_margin: String,
    total_maint_margin: String,
    total_position_initial_margin: String,
    total_open_order_initial_margin: String,
    total_unrealized_profit: String,
    total_cross_un_pnl: String,
    assets: Vec<Asset>,
    positions: Vec<AccountPosition>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionRisk {
    symbol: String,
    position_side: String,
    position_amt: String,
    notional: String,
    isolated_wallet: String,
    isolated_margin: String,
    initial_margin: String,
    maint_margin: String,
    position_initial_margin: String,
    open_order_initial_margin: String,
    #[serde(rename = "unRealizedProfit")]
    unrealized_profit: String,
}

fn validate_mode(config: AccountConfig) -> Result<(), DemoAccountError> {
    if !config.can_trade || config.dual_side_position || config.multi_assets_margin {
        return Err(DemoAccountError::AccountMode);
    }
    Ok(())
}

fn validate_symbol(
    config: Vec<SymbolConfig>,
    policy: &DemoStartupPolicy,
) -> Result<Decimal, DemoAccountError> {
    let [row] = config.as_slice() else {
        return Err(DemoAccountError::SymbolConfig);
    };
    let mode = match policy.margin_mode {
        MarginMode::Isolated => "ISOLATED",
        MarginMode::Cross => "CROSSED",
    };
    let max_notional = exact(&row.max_notional_value)?;
    if row.symbol != policy.symbol
        || row.margin_type != mode
        || row.is_auto_add_margin
        || row.leverage != policy.leverage
        || max_notional <= Decimal::ZERO
    {
        return Err(DemoAccountError::SymbolConfig);
    }
    Ok(max_notional)
}

fn position_identity(
    seen: &mut HashSet<String>,
    symbol: String,
    side: &str,
) -> Result<(), DemoAccountError> {
    // Zero-valued rows for non-selected instruments may occur. Refuse
    // duplicate/hedged identities, but never discard nonzero rows.
    if symbol.is_empty() || side != "BOTH" || !seen.insert(symbol) {
        return Err(DemoAccountError::NonFlat);
    }
    Ok(())
}

fn validate_positions(rows: Vec<PositionRisk>) -> Result<(), DemoAccountError> {
    let mut seen = HashSet::new();
    for row in rows {
        position_identity(&mut seen, row.symbol, &row.position_side)?;
        zero_all(&[
            &row.position_amt,
            &row.notional,
            &row.isolated_wallet,
            &row.isolated_margin,
            &row.initial_margin,
            &row.maint_margin,
            &row.position_initial_margin,
            &row.open_order_initial_margin,
            &row.unrealized_profit,
        ])?;
    }
    Ok(())
}

fn validate_account(
    account: Account,
    policy: &DemoStartupPolicy,
) -> Result<(Decimal, Decimal), DemoAccountError> {
    zero_all(&[
        &account.total_initial_margin,
        &account.total_maint_margin,
        &account.total_position_initial_margin,
        &account.total_open_order_initial_margin,
        &account.total_unrealized_profit,
        &account.total_cross_un_pnl,
    ])?;
    let mut seen = HashSet::new();
    for row in account.positions {
        position_identity(&mut seen, row.symbol, &row.position_side)?;
        zero_all(&[
            &row.position_amt,
            &row.isolated_margin,
            &row.isolated_wallet,
            &row.initial_margin,
            &row.maint_margin,
            &row.notional,
            &row.unrealized_profit,
        ])?;
    }
    let mut usdt = None;
    let mut assets = HashSet::new();
    for row in account.assets {
        if row.asset.is_empty() || !assets.insert(row.asset.clone()) {
            return Err(DemoAccountError::Collateral);
        }
        zero_all(&[
            &row.initial_margin,
            &row.maint_margin,
            &row.position_initial_margin,
            &row.open_order_initial_margin,
            &row.unrealized_profit,
            &row.cross_un_pnl,
        ])?;
        let wallet = exact(&row.wallet_balance)?;
        let margin = exact(&row.margin_balance)?;
        let available = exact(&row.available_balance)?;
        if wallet < Decimal::ZERO
            || wallet != margin
            || available < Decimal::ZERO
            || available > wallet
        {
            return Err(DemoAccountError::Collateral);
        }
        if row.asset == "USDT" {
            usdt = Some((wallet, available));
        }
    }
    let (wallet, available) = usdt.ok_or(DemoAccountError::Collateral)?;
    if wallet != exact(&account.total_wallet_balance)?
        || wallet != exact(&account.total_margin_balance)?
        || available != exact(&account.available_balance)?
        || available < policy.minimum_available_usdt
    {
        return Err(DemoAccountError::Collateral);
    }
    Ok((wallet, available))
}

fn empty_orders(rows: Vec<serde_json::Value>) -> Result<(), DemoAccountError> {
    if !rows.is_empty() {
        return Err(DemoAccountError::NonFlat);
    }
    Ok(())
}

fn decode<T: DeserializeOwned>(raw: &[u8]) -> Result<T, DemoAccountError> {
    if raw.is_empty() || raw.len() > MAX_BODY {
        return Err(DemoAccountError::Response);
    }
    serde_json::from_slice(raw).map_err(|_| DemoAccountError::Response)
}

fn check_clock(
    server: i64,
    before: i64,
    after: i64,
    elapsed: Duration,
) -> Result<(), DemoAccountError> {
    if elapsed > MAX_CLOCK_RTT
        || server <= 0
        || before <= 0
        || after < before
        || after.saturating_sub(before) > 1000
        || server < before.saturating_sub(500)
        || server > after.saturating_add(500)
    {
        return Err(DemoAccountError::Clock);
    }
    Ok(())
}

/// Explicit demo-only client. Credentials are never exposed through Debug,
/// URLs (except the signed query), logs, or returned errors. No generic
/// request method is public; all operations are read-only.
pub struct BinanceFuturesDemoAccount {
    environment: UsdmEnvironment,
    client: reqwest::Client,
    api_key: HeaderValue,
    secret: String,
    fingerprint: String,
    #[cfg(test)]
    fixture_host: Option<String>,
}

impl BinanceFuturesDemoAccount {
    pub fn new(api_key: String, api_secret: String) -> Result<Self, DemoAccountError> {
        Self::new_for_environment(UsdmEnvironment::Demo, api_key, api_secret)
    }

    pub fn new_for_environment(
        environment: UsdmEnvironment,
        api_key: String,
        api_secret: String,
    ) -> Result<Self, DemoAccountError> {
        let valid =
            |s: &str| (16..=128).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric());
        if !valid(&api_key) || !valid(&api_secret) {
            return Err(DemoAccountError::Credentials);
        }
        let mut header =
            HeaderValue::from_str(&api_key).map_err(|_| DemoAccountError::Credentials)?;
        header.set_sensitive(true);
        let fingerprint = hex::encode(Sha256::digest(
            environment.credential_digest_input(&api_key).as_bytes(),
        ));
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .connect_timeout(REQUEST_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|_| DemoAccountError::Transport)?;
        Ok(Self {
            environment,
            client,
            api_key: header,
            secret: api_secret,
            fingerprint,
            #[cfg(test)]
            fixture_host: None,
        })
    }

    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }

    // Release builds only supply the fixed endpoint for the selected environment.
    // Only the in-crate offline fixture can install a numeric loopback HTTP origin.
    fn host(&self) -> &str {
        #[cfg(test)]
        if let Some(host) = &self.fixture_host {
            return host;
        }
        self.environment.endpoints().rest_base
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        signed_query: Option<&str>,
    ) -> Result<T, DemoAccountError> {
        let mut url = format!("{}{path}", self.host());
        if let Some(query) = signed_query {
            url.push('?');
            url.push_str(query);
        }
        let mut request = self.client.get(url).header(ACCEPT, "application/json");
        if signed_query.is_some() {
            request = request.header("X-MBX-APIKEY", self.api_key.clone());
        }
        let mut response = request
            .send()
            .await
            .map_err(|_| DemoAccountError::Transport)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(DemoAccountError::Http(response.status().as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|n| n > MAX_BODY as u64)
        {
            return Err(DemoAccountError::Response);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| DemoAccountError::Transport)?
        {
            if chunk.len() > MAX_BODY - body.len() {
                return Err(DemoAccountError::Response);
            }
            body.extend_from_slice(&chunk);
        }
        decode(&body)
    }

    async fn read<T: DeserializeOwned>(
        &self,
        endpoint: Read,
        policy: &DemoStartupPolicy,
    ) -> Result<T, DemoAccountError> {
        self.read_signed_query(endpoint.path(), |timestamp| {
            endpoint.query(policy, timestamp)
        })
        .await
    }

    async fn read_signed_query<T: DeserializeOwned>(
        &self,
        path: &'static str,
        query: impl FnOnce(i64) -> String,
    ) -> Result<T, DemoAccountError> {
        let start = Instant::now();
        let before = Utc::now().timestamp_millis();
        let clock: Clock = self.get("/fapi/v1/time", None).await?;
        let after = Utc::now().timestamp_millis();
        check_clock(clock.server_time, before, after, start.elapsed())?;
        let query = query(after);
        let signature = sign_query_string(&self.secret, &query);
        let signed = format!("{query}&signature={signature}");
        self.get(path, Some(&signed)).await
    }

    async fn sample(
        &self,
        policy: &DemoStartupPolicy,
    ) -> Result<DemoFlatInventory, DemoAccountError> {
        // Public metadata is read from the same fixed demo host with no
        // signed query or API key. Each of the two snapshots must agree.
        let info: ExchangeInfo = self.get("/fapi/v1/exchangeInfo", None).await?;
        let symbol_rules =
            DemoSymbolRules::select(info, &policy.symbol).map_err(DemoAccountError::Rules)?;
        validate_mode(self.read(Read::AccountConfig, policy).await?)?;
        let max_notional = validate_symbol(self.read(Read::SymbolConfig, policy).await?, policy)?;
        let (wallet, available) =
            validate_account(self.read(Read::Account, policy).await?, policy)?;
        validate_positions(self.read(Read::Positions, policy).await?)?;
        empty_orders(self.read(Read::Orders, policy).await?)?;
        empty_orders(self.read(Read::AlgoOrders, policy).await?)?;
        Ok(DemoFlatInventory {
            symbol: policy.symbol.clone(),
            leverage: policy.leverage,
            margin_mode: policy.margin_mode,
            wallet_usdt: wallet,
            available_usdt: available,
            exchange_max_notional: max_notional,
            credential_fingerprint: self.fingerprint.clone(),
            symbol_rules,
        })
    }

    /// Pin the same account credential fingerprint and selected contract
    /// policy as the dedicated ownership journal. The caller must supply
    /// the independently selected digest of its full strategy and risk
    /// configuration, not a digest computed from a recovered destination.
    pub fn ownership_identity(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
    ) -> Result<FuturesDemoOwner, DemoAccountError> {
        FuturesDemoOwner::new_for_environment(
            self.environment,
            &self.fingerprint,
            configuration_sha256,
            &policy.symbol,
            policy.leverage,
            policy.margin_mode,
            policy.minimum_available_usdt,
        )
        .map_err(|_| DemoAccountError::Ownership)
    }

    /// Perform the existing double flat observation under a dedicated
    /// durable read-only lease. No execution permission is conveyed.
    /// A crash, canceled operation, or lease loss does not create a fresh
    /// owner; the persisted observing marker remains for audited recovery.
    pub async fn observe_flat_start_owned(
        &self,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
    ) -> Result<DemoFlatInventory, DemoAccountError> {
        let expected = self.ownership_identity(policy, configuration_sha256)?;
        if lease.owner() != &expected || lease.phase() != FuturesDemoOwnershipPhase::Observing {
            return Err(DemoAccountError::Ownership);
        }
        lease
            .verify()
            .await
            .map_err(|_| DemoAccountError::Ownership)?;
        let inventory = self.observe_flat_start(policy).await?;
        lease
            .verify()
            .await
            .map_err(|_| DemoAccountError::Ownership)?;
        if inventory.credential_fingerprint != self.fingerprint
            || inventory.symbol != policy.symbol
            || inventory.leverage != policy.leverage
            || inventory.margin_mode != policy.margin_mode
        {
            return Err(DemoAccountError::Ownership);
        }
        Ok(inventory)
    }

    /// Check two complete, matching read-only observations. An account
    /// writer can still change state between or after reads: this is not
    /// atomic and does not establish durable ownership or authorize orders.
    pub async fn observe_flat_start(
        &self,
        policy: &DemoStartupPolicy,
    ) -> Result<DemoFlatInventory, DemoAccountError> {
        tokio::time::timeout(STARTUP_TIMEOUT, async {
            let first = self.sample(policy).await?;
            let second = self.sample(policy).await?;
            if first != second {
                return Err(DemoAccountError::Changed);
            }
            Ok(second)
        })
        .await
        .map_err(|_| DemoAccountError::Timeout)?
    }
}

pub mod dispatch;
pub mod recovery_audit;
pub mod recovery_flat;
pub mod recovery_history;
pub mod recovery_income;
pub mod settled;

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    fn policy() -> DemoStartupPolicy {
        DemoStartupPolicy::new("BTCUSDT", 2, MarginMode::Isolated, dec!(100)).unwrap()
    }

    #[test]
    fn dedicated_owner_is_bound_to_credential_policy_and_configuration() {
        let account = BinanceFuturesDemoAccount::new(
            "demoKeyFixture0001".into(),
            "demoSecretFixture0001".into(),
        )
        .unwrap();
        let other = BinanceFuturesDemoAccount::new(
            "demoKeyFixture0002".into(),
            "demoSecretFixture0001".into(),
        )
        .unwrap();
        let config = "a".repeat(64);
        let owner = account.ownership_identity(&policy(), &config).unwrap();
        assert_eq!(
            owner.schema_name(),
            format!("apexes_futures_demo_{}", &account.fingerprint[..40])
        );
        assert_ne!(owner, other.ownership_identity(&policy(), &config).unwrap());
        let changed = account
            .ownership_identity(&policy(), &"b".repeat(64))
            .unwrap();
        assert_ne!(owner, changed);
        assert_eq!(owner.schema_name(), changed.schema_name());
        let changed_policy =
            DemoStartupPolicy::new("BTCUSDT", 3, MarginMode::Isolated, dec!(100)).unwrap();
        assert_ne!(
            owner,
            account
                .ownership_identity(&changed_policy, &config)
                .unwrap()
        );
        assert!(
            account
                .ownership_identity(&policy(), "not-a-digest")
                .is_err()
        );
    }

    fn asset() -> Value {
        json!({"asset":"USDT","walletBalance":"200.12345678","marginBalance":"200.12345678",
            "availableBalance":"200.12345678","unrealizedProfit":"0","initialMargin":"0",
            "maintMargin":"0","positionInitialMargin":"0","openOrderInitialMargin":"0","crossUnPnl":"0"})
    }

    fn account() -> Value {
        json!({"totalWalletBalance":"200.12345678","totalMarginBalance":"200.12345678",
            "availableBalance":"200.12345678","totalInitialMargin":"0","totalMaintMargin":"0",
            "totalPositionInitialMargin":"0","totalOpenOrderInitialMargin":"0",
            "totalUnrealizedProfit":"0","totalCrossUnPnl":"0","assets":[asset()],"positions":[]})
    }

    fn check(value: Value) -> Result<(Decimal, Decimal), DemoAccountError> {
        validate_account(serde_json::from_value(value).unwrap(), &policy())
    }

    fn position() -> Value {
        json!({"symbol":"ETHUSDT","positionSide":"BOTH","positionAmt":"0","notional":"0",
            "isolatedWallet":"0","isolatedMargin":"0","initialMargin":"0","maintMargin":"0",
            "positionInitialMargin":"0","openOrderInitialMargin":"0","unRealizedProfit":"0"})
    }

    fn config() -> Value {
        json!([{"symbol":"BTCUSDT","marginType":"ISOLATED","isAutoAddMargin":false,
            "leverage":2,"maxNotionalValue":"100000"}])
    }

    #[test]
    fn policy_admits_only_bounded_usdt_scope() {
        for symbol in ["BTCUSD", "BTCUSDT?x", "btcusdt", "USDT", "BTC/USDT"] {
            assert!(DemoStartupPolicy::new(symbol, 2, MarginMode::Isolated, dec!(100)).is_err());
        }
        for leverage in [0, 6, 125] {
            assert!(
                DemoStartupPolicy::new("BTCUSDT", leverage, MarginMode::Cross, dec!(100)).is_err()
            );
        }
        assert!(DemoStartupPolicy::new("BTCUSDT", 2, MarginMode::Cross, Decimal::ZERO).is_err());
    }

    #[test]
    fn exact_collateral_and_independent_total() {
        assert_eq!(
            check(account()).unwrap(),
            (dec!(200.12345678), dec!(200.12345678))
        );
        for field in [
            "totalWalletBalance",
            "totalMarginBalance",
            "availableBalance",
        ] {
            let mut a = account();
            a[field] = json!("200.12345679");
            assert_eq!(check(a), Err(DemoAccountError::Collateral));
        }
    }

    #[test]
    fn refuses_duplicate_missing_and_insufficient_assets() {
        let mut a = account();
        a["assets"] = json!([asset(), asset()]);
        assert_eq!(check(a), Err(DemoAccountError::Collateral));
        let mut a = account();
        a["assets"] = json!([]);
        assert_eq!(check(a), Err(DemoAccountError::Collateral));
        let mut a = account();
        a["availableBalance"] = json!("99");
        a["assets"][0]["availableBalance"] = json!("99");
        assert_eq!(check(a), Err(DemoAccountError::Collateral));
    }

    #[test]
    fn any_asset_reservation_blocks_start() {
        for field in [
            "initialMargin",
            "maintMargin",
            "positionInitialMargin",
            "openOrderInitialMargin",
            "unrealizedProfit",
            "crossUnPnl",
        ] {
            let mut a = account();
            let mut other = asset();
            other["asset"] = json!("USDC");
            other[field] = json!("0.01");
            a["assets"].as_array_mut().unwrap().push(other);
            assert_eq!(check(a), Err(DemoAccountError::NonFlat));
        }
    }

    #[test]
    fn account_positions_are_not_ignored() {
        let mut a = account();
        a["positions"] = json!([{"symbol":"ETHUSDT","positionSide":"BOTH","positionAmt":"-0.001",
            "isolatedMargin":"0","isolatedWallet":"0","initialMargin":"0","maintMargin":"0",
            "notional":"0","unrealizedProfit":"0"}]);
        assert_eq!(check(a), Err(DemoAccountError::NonFlat));
    }

    #[test]
    fn global_position_risk_refuses_every_exposure_field() {
        assert!(validate_positions(vec![]).is_ok());
        assert!(validate_positions(serde_json::from_value(json!([position()])).unwrap()).is_ok());
        for field in [
            "positionAmt",
            "notional",
            "isolatedWallet",
            "isolatedMargin",
            "initialMargin",
            "maintMargin",
            "positionInitialMargin",
            "openOrderInitialMargin",
            "unRealizedProfit",
        ] {
            let mut r = position();
            r[field] = json!("0.001");
            assert_eq!(
                validate_positions(serde_json::from_value(json!([r])).unwrap()),
                Err(DemoAccountError::NonFlat)
            );
        }
    }

    #[test]
    fn hedge_and_duplicate_positions_refused_even_if_zero() {
        let mut p = position();
        p["positionSide"] = json!("SHORT");
        assert_eq!(
            validate_positions(serde_json::from_value(json!([p])).unwrap()),
            Err(DemoAccountError::NonFlat)
        );
        assert_eq!(
            validate_positions(serde_json::from_value(json!([position(), position()])).unwrap()),
            Err(DemoAccountError::NonFlat)
        );
    }

    #[test]
    fn account_mode_requires_explicit_tradable_one_way() {
        for (trade, hedge, multi) in [
            (true, false, false),
            (false, false, false),
            (true, true, false),
            (true, false, true),
        ] {
            let result = validate_mode(AccountConfig {
                can_trade: trade,
                dual_side_position: hedge,
                multi_assets_margin: multi,
            });
            assert_eq!(result.is_ok(), trade && !hedge && !multi);
        }
    }

    #[test]
    fn exact_symbol_configuration() {
        assert_eq!(
            validate_symbol(serde_json::from_value(config()).unwrap(), &policy()).unwrap(),
            dec!(100000)
        );
        for (field, value) in [
            ("symbol", json!("ETHUSDT")),
            ("marginType", json!("CROSSED")),
            ("leverage", json!(3)),
            ("isAutoAddMargin", json!(true)),
            ("maxNotionalValue", json!("0")),
        ] {
            let mut c = config();
            c[0][field] = value;
            assert_eq!(
                validate_symbol(serde_json::from_value(c).unwrap(), &policy()),
                Err(DemoAccountError::SymbolConfig)
            );
        }
        assert_eq!(
            validate_symbol(vec![], &policy()),
            Err(DemoAccountError::SymbolConfig)
        );
    }

    #[test]
    fn no_regular_or_conditional_order_is_adopted() {
        assert!(empty_orders(vec![]).is_ok());
        for value in [
            json!({"symbol":"ETHUSDT","orderId":1}),
            json!({"algoId":2}),
            json!(null),
        ] {
            assert_eq!(empty_orders(vec![value]), Err(DemoAccountError::NonFlat));
        }
    }

    #[test]
    fn requests_use_only_fixed_get_paths_and_global_inventory() {
        let p = policy();
        assert_eq!(
            Read::SymbolConfig.query(&p, 123),
            "symbol=BTCUSDT&timestamp=123&recvWindow=5000"
        );
        for endpoint in [
            Read::AccountConfig,
            Read::Account,
            Read::Positions,
            Read::Orders,
            Read::AlgoOrders,
        ] {
            assert_eq!(endpoint.query(&p, 123), "timestamp=123&recvWindow=5000");
            assert!(endpoint.path().starts_with("/fapi/"));
        }
        assert_eq!(HOST, "https://demo-fapi.binance.com");
    }

    #[test]
    fn malformed_and_duplicate_wire_fields_fail_closed() {
        assert!(decode::<AccountConfig>(br#"{"canTrade":true,"canTrade":false,"dualSidePosition":false,"multiAssetsMargin":false}"#).is_err());
        assert!(decode::<AccountConfig>(br#"{"canTrade":true,"dualSidePosition":false}"#).is_err());
        assert!(decode::<Vec<serde_json::Value>>(br#"{"code":-2015}"#).is_err());
        for raw in ["NaN", "1e3", "", "1..2", " 1"] {
            assert!(exact(raw).is_err());
        }
        assert_eq!(exact("-0.001").unwrap(), dec!(-0.001));
    }

    #[test]
    fn clock_skew_and_round_trip_fail_closed() {
        assert!(check_clock(10000, 9999, 10001, Duration::from_millis(2)).is_ok());
        assert!(check_clock(11000, 9999, 10001, Duration::from_millis(2)).is_err());
        assert!(check_clock(10000, 10001, 9999, Duration::from_millis(2)).is_err());
        assert!(check_clock(10000, 9999, 10001, Duration::from_millis(1001)).is_err());
    }

    #[test]
    fn credential_binding_is_demo_specific_and_secrets_are_not_returned() {
        let a = BinanceFuturesDemoAccount::new("A".repeat(64), "B".repeat(64)).unwrap();
        let b = BinanceFuturesDemoAccount::new("C".repeat(64), "B".repeat(64)).unwrap();
        assert_ne!(a.fingerprint, b.fingerprint);
        assert!(!a.fingerprint.contains(&"A".repeat(64)));
        assert!(a.api_key.is_sensitive());
        assert!(BinanceFuturesDemoAccount::new("bad\nkey".into(), "B".repeat(64)).is_err());
    }
}
