//! Test-only REST and real PostgreSQL fixture. No Binance network requests.
use super::*;
use crate::futures_demo_user_stream::fixture::PrivatePeer;
use apexes_core::AssetClass;
use apexes_oms::{
    OrderStore, futures_demo_ownership::provision_futures_demo_owner_with_oms,
    store::ConnectedDatabaseIdentity,
};
use apexes_strategy::OrderRouting;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use std::sync::{Arc, Mutex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::path_regex};

const SECRET: &str = "OfflineDemoSecretFixture1234";
const STRATEGY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const EXCHANGE_ID: i64 = 42;

fn limits() -> DemoDispatchLimits {
    DemoDispatchLimits::new(dec!(150), dec!(250), dec!(0.01)).unwrap()
}
fn policy() -> DemoStartupPolicy {
    DemoStartupPolicy::new("BTCUSDT", 2, MarginMode::Isolated, dec!(10)).unwrap()
}
fn intent() -> OrderIntent {
    OrderIntent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Perpetual,
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: dec!(0.1),
        price: None,
        stop_price: None,
        leverage: Some(dec!(2)),
        margin_mode: Some(MarginMode::Isolated),
        reduce_only: false,
        routing: OrderRouting::Fixed,
        execution_algo: None,
    }
}
fn exchange_info() -> Value {
    json!({"symbols":[{"symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING",
        "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT","orderTypes":["LIMIT","MARKET"],
        "timeInForce":["GTC"],"marketTakeBound":"0.30","filters":[
        {"filterType":"PRICE_FILTER","minPrice":"0.1","maxPrice":"1000000","tickSize":"0.1"},
        {"filterType":"LOT_SIZE","minQty":"0.001","maxQty":"100","stepSize":"0.001"},
        {"filterType":"MARKET_LOT_SIZE","minQty":"0.001","maxQty":"10","stepSize":"0.001"},
        {"filterType":"MIN_NOTIONAL","notional":"5"},{"filterType":"PERCENT_PRICE","multiplierUp":"1.10","multiplierDown":"0.90"},
        {"filterType":"MAX_NUM_ORDERS","limit":100}]}]})
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Flat,
    New,
    Partial,
    Filled,
    Cancelled,
}
struct Exchange {
    phase: Phase,
    client_id: Option<Uuid>,
    created_ms: i64,
    update_ms: i64,
    partial_ms: i64,
    posts: u32,
    deletes: u32,
    ambiguous_post: bool,
    ambiguous_delete: bool,
    wrong_wallet: bool,
    altered_prefix: bool,
    income_reads: u32,
    unsupported_income: bool,
    change_income: bool,
    foreign_history: bool,
    foreign_algo: bool,
    history_reads: u32,
    paths: Vec<String>,
}
impl Default for Exchange {
    fn default() -> Self {
        Self {
            phase: Phase::Flat,
            client_id: None,
            created_ms: 0,
            update_ms: 0,
            partial_ms: 0,
            posts: 0,
            deletes: 0,
            ambiguous_post: false,
            ambiguous_delete: false,
            wrong_wallet: false,
            altered_prefix: false,
            income_reads: 0,
            unsupported_income: false,
            change_income: false,
            foreign_history: false,
            foreign_algo: false,
            history_reads: 0,
            paths: Vec::new(),
        }
    }
}
impl Exchange {
    fn advance(&mut self, phase: Phase) {
        if self.phase == phase {
            return;
        }
        self.phase = phase;
        self.update_ms = Utc::now().timestamp_millis().max(self.update_ms);
        if phase == Phase::Partial {
            self.partial_ms = self.update_ms;
        }
    }
    fn executed(&self) -> &'static str {
        match self.phase {
            Phase::Partial => "0.04",
            Phase::Filled => "0.1",
            _ => "0",
        }
    }
    fn order(&self) -> Value {
        json!({"symbol":"BTCUSDT","orderId":EXCHANGE_ID,"clientOrderId":self.client_id.unwrap(),"side":"BUY",
            "type":"MARKET","origType":"MARKET","positionSide":"BOTH","reduceOnly":false,"closePosition":false,
            "origQty":"0.1","price":"0","stopPrice":"0","executedQty":self.executed(),
            "status":match self.phase { Phase::New=>"NEW", Phase::Partial=>"PARTIALLY_FILLED", Phase::Filled=>"FILLED",Phase::Cancelled=>"CANCELED",Phase::Flat=>panic!("no order") },
            "time":self.created_ms,"updateTime":self.update_ms})
    }
    fn trades(&self) -> Value {
        let mut rows = Vec::new();
        if matches!(self.phase, Phase::Partial | Phase::Filled) {
            rows.push(json!({"id":1,"orderId":EXCHANGE_ID,"symbol":"BTCUSDT","side":"BUY","positionSide":"BOTH",
                "qty":"0.04","price":"1000","commission":if self.altered_prefix {"0.05"}else{"0.04"},"commissionAsset":"USDT","realizedPnl":"0","time":self.partial_ms}));
        }
        if self.phase == Phase::Filled {
            rows.push(json!({"id":2,"orderId":EXCHANGE_ID,"symbol":"BTCUSDT","side":"BUY","positionSide":"BOTH",
                "qty":"0.06","price":"1000","commission":"0.06","commissionAsset":"USDT","realizedPnl":"0","time":self.update_ms}));
        }
        json!(rows)
    }
    fn income(&mut self, query: &str) -> Option<Value> {
        let start: i64 = field(query, "startTime")?.parse().ok()?;
        let end: i64 = field(query, "endTime")?.parse().ok()?;
        if start <= 0
            || end < start
            || field(query, "limit") != Some("1000")
            || field(query, "symbol").is_some()
            || field(query, "incomeType").is_some()
        {
            return None;
        }
        self.income_reads += 1;
        let mut rows = Vec::new();
        for (trade, time, commission) in
            [(1, self.partial_ms, "-0.04"), (2, self.update_ms, "-0.06")]
        {
            if (start..=end).contains(&time) && self.phase == Phase::Filled {
                let id = if self.change_income && self.income_reads.is_multiple_of(2) {
                    trade + 100
                } else {
                    trade
                };
                rows.push(
                    json!({"symbol":"BTCUSDT","incomeType":"COMMISSION","income":commission,
                    "asset":"USDT","time":time,"tranId":id,"tradeId":trade.to_string()}),
                );
            }
        }
        if self.unsupported_income {
            rows.push(
                json!({"symbol":"","incomeType":"TRANSFER","income":"0","asset":"USDT",
                "time":end,"tranId":99,"tradeId":""}),
            );
        }
        Some(json!(rows))
    }
    fn account(&self) -> Value {
        let (wallet, available, initial, maint, positions) = if self.phase == Phase::Filled {
            (
                if self.wrong_wallet { "199.89" } else { "199.9" },
                "149.9",
                "50",
                "1",
                json!([{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"0.1",
                "isolatedMargin":"50","isolatedWallet":"50","initialMargin":"50","maintMargin":"1","notional":"100","unrealizedProfit":"0"}]),
            )
        } else {
            ("200", "200", "0", "0", json!([]))
        };
        json!({"totalWalletBalance":wallet,"totalMarginBalance":wallet,"availableBalance":available,"totalInitialMargin":initial,
            "totalMaintMargin":maint,"totalPositionInitialMargin":initial,"totalOpenOrderInitialMargin":"0","totalUnrealizedProfit":"0","totalCrossUnPnl":"0",
            "assets":[{"asset":"USDT","walletBalance":wallet,"marginBalance":wallet,"availableBalance":available,"unrealizedProfit":"0",
            "initialMargin":initial,"maintMargin":maint,"positionInitialMargin":initial,"openOrderInitialMargin":"0","crossUnPnl":"0"}],"positions":positions})
    }
    fn risk(&self) -> Value {
        if self.phase == Phase::Filled {
            json!([{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"0.1","notional":"100",
            "isolatedWallet":"50","isolatedMargin":"50","initialMargin":"50","maintMargin":"1","positionInitialMargin":"50",
            "openOrderInitialMargin":"0","unRealizedProfit":"0"}])
        } else {
            json!([])
        }
    }
}
#[derive(Clone)]
struct VenueFixture {
    key: String,
    exchange: Arc<Mutex<Exchange>>,
}
fn field<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|entry| entry.split_once('='))
        .find_map(|(k, v)| (k == name).then_some(v))
}
fn history_bounds(query: &str, symbol: Option<&str>) -> Option<(i64, i64)> {
    let start = field(query, "startTime")?.parse::<i64>().ok()?;
    let end = field(query, "endTime")?.parse::<i64>().ok()?;
    (start > 0
        && end >= start
        && field(query, "symbol") == symbol
        && field(query, "limit") == Some("1000")
        && field(query, "orderId").is_none()
        && field(query, "fromId").is_none())
    .then_some((start, end))
}

impl Respond for VenueFixture {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let path = request.url.path();
        let method = request.method.as_str();
        let mut state = self.exchange.lock().unwrap();
        state.paths.push(format!("{method} {path}"));
        let query = if method == "POST" {
            std::str::from_utf8(&request.body).unwrap()
        } else {
            request.url.query().unwrap_or("")
        };
        if !matches!(
            path,
            "/fapi/v1/time" | "/fapi/v1/exchangeInfo" | "/fapi/v1/premiumIndex"
        ) {
            let Some((unsigned, signature)) = query.rsplit_once("&signature=") else {
                return ResponseTemplate::new(401);
            };
            if sign_query_string(SECRET, unsigned) != signature
                || request
                    .headers
                    .get("x-mbx-apikey")
                    .and_then(|v| v.to_str().ok())
                    != Some(self.key.as_str())
                || field(unsigned, "recvWindow") != Some("5000")
            {
                return ResponseTemplate::new(401);
            }
        } else if request.headers.contains_key("x-mbx-apikey") {
            return ResponseTemplate::new(400);
        }
        let response = match (method, path) {
            ("GET", "/fapi/v1/time") => json!({"serverTime":Utc::now().timestamp_millis()}),
            ("GET", "/fapi/v1/exchangeInfo") => exchange_info(),
            ("GET", "/fapi/v1/premiumIndex") => {
                json!({"symbol":"BTCUSDT","markPrice":"1000","time":Utc::now().timestamp_millis()})
            }
            ("GET", "/fapi/v1/accountConfig") => {
                json!({"canTrade":true,"dualSidePosition":false,"multiAssetsMargin":false})
            }
            ("GET", "/fapi/v1/symbolConfig") => {
                json!([{"symbol":"BTCUSDT","marginType":"ISOLATED","isAutoAddMargin":false,"leverage":2,"maxNotionalValue":"1000"}])
            }
            ("GET", "/fapi/v3/account") => state.account(),
            ("GET", "/fapi/v3/positionRisk") => state.risk(),
            ("GET", "/fapi/v1/openOrders" | "/fapi/v1/openAlgoOrders") => json!([]),
            ("POST", "/fapi/v1/order") => {
                state.posts += 1;
                if state.phase != Phase::Flat
                    || field(query, "symbol") != Some("BTCUSDT")
                    || field(query, "side") != Some("BUY")
                    || field(query, "positionSide") != Some("BOTH")
                    || field(query, "quantity") != Some("0.1")
                    || field(query, "reduceOnly") != Some("false")
                    || field(query, "newOrderRespType") != Some("ACK")
                {
                    return ResponseTemplate::new(400);
                }
                state.client_id =
                    field(query, "newClientOrderId").and_then(|s| Uuid::parse_str(s).ok());
                if state.client_id.is_none() {
                    return ResponseTemplate::new(400);
                }
                state.created_ms = Utc::now().timestamp_millis();
                state.update_ms = state.created_ms;
                state.phase = Phase::New;
                if state.ambiguous_post {
                    return ResponseTemplate::new(503);
                }
                state.order()
            }
            ("GET", "/fapi/v1/order") => {
                if field(query, "origClientOrderId")
                    != state.client_id.as_ref().map(|id| id.to_string()).as_deref()
                    || field(query, "symbol") != Some("BTCUSDT")
                {
                    return ResponseTemplate::new(404);
                }
                state.order()
            }
            ("GET", "/fapi/v1/allOrders") => {
                let Some((start, end)) = history_bounds(query, None) else {
                    return ResponseTemplate::new(400);
                };
                state.history_reads += 1;
                let mut rows = Vec::new();
                if (start..=end).contains(&state.created_ms) {
                    rows.push(state.order());
                }
                if state.foreign_history {
                    rows.push(json!({"symbol":"ETHUSDT","orderId":99,"clientOrderId":Uuid::new_v4(),
                        "side":"BUY","type":"LIMIT","origType":"LIMIT","positionSide":"BOTH",
                        "reduceOnly":false,"closePosition":false,"origQty":"0.1","price":"1000",
                        "stopPrice":"0","executedQty":"0","status":"CANCELED","time":start,"updateTime":end}));
                }
                json!(rows)
            }
            ("GET", "/fapi/v1/allAlgoOrders") => {
                if history_bounds(query, Some("BTCUSDT")).is_none() {
                    return ResponseTemplate::new(400);
                }
                if state.foreign_algo {
                    json!([{"algoId":1}])
                } else {
                    json!([])
                }
            }
            ("GET", "/fapi/v1/userTrades") if field(query, "orderId").is_none() => {
                let Some((start, end)) = history_bounds(query, Some("BTCUSDT")) else {
                    return ResponseTemplate::new(400);
                };
                let Value::Array(mut rows) = state.trades() else {
                    panic!("fixture trade page");
                };
                rows.retain(|row| {
                    row["time"]
                        .as_i64()
                        .is_some_and(|t| (start..=end).contains(&t))
                });
                json!(rows)
            }
            ("GET", "/fapi/v1/userTrades") => {
                if field(query, "orderId") != Some("42")
                    || field(query, "symbol") != Some("BTCUSDT")
                {
                    return ResponseTemplate::new(400);
                }
                state.trades()
            }
            ("GET", "/fapi/v1/income") => {
                let Some(rows) = state.income(query) else {
                    return ResponseTemplate::new(400);
                };
                rows
            }
            ("DELETE", "/fapi/v1/order") => {
                state.deletes += 1;
                if state.phase != Phase::New
                    || field(query, "orderId") != Some("42")
                    || field(query, "origClientOrderId")
                        != state.client_id.as_ref().map(|id| id.to_string()).as_deref()
                {
                    return ResponseTemplate::new(400);
                }
                state.advance(Phase::Cancelled);
                if state.ambiguous_delete {
                    return ResponseTemplate::new(503);
                }
                state.order()
            }
            _ => return ResponseTemplate::new(404),
        };
        ResponseTemplate::new(200).set_body_json(response)
    }
}

struct Database {
    admin: PgConnection,
    schema: String,
    role: String,
    runtime_url: String,
    runtime_identity: ConnectedDatabaseIdentity,
    owner: FuturesDemoOwner,
}
impl Database {
    async fn create(owner: FuturesDemoOwner) -> Self {
        let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        let mut admin = PgConnection::connect(&url).await.unwrap();
        let schema = owner.schema_name();
        let role = format!("demo_fixture_{}", Uuid::new_v4().simple());
        let password = Uuid::new_v4().simple().to_string();
        let (_, host) = url.rsplit_once('@').expect("test URL requires userinfo");
        let sep = if url.contains('?') { '&' } else { '?' };
        let migration_url = format!("{url}{sep}options=-csearch_path%3D{schema}");
        let runtime_url =
            format!("postgres://{role}:{password}@{host}{sep}options=-csearch_path%3D{schema}");
        for command in [
            format!("CREATE SCHEMA {schema}"),
            format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
            format!("GRANT USAGE ON SCHEMA {schema} TO {role}"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(command))
                .execute(&mut admin)
                .await
                .unwrap();
        }
        let migration_identity = OrderStore::inspect_connected_database(&migration_url)
            .await
            .unwrap();
        let runtime_identity = OrderStore::inspect_connected_database(&runtime_url)
            .await
            .unwrap();
        provision_futures_demo_owner_with_oms(&migration_url, &migration_identity, &owner)
            .await
            .unwrap();
        let mut db = Self {
            admin,
            schema,
            role,
            runtime_url,
            runtime_identity,
            owner,
        };
        let s = &db.schema;
        let r = &db.role;
        let grants = [
            format!("GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {r}"),
            format!("GRANT UPDATE(epoch,phase,session_id) ON {s}.futures_demo_owner TO {r}"),
            format!(
                "GRANT INSERT(id,symbol,venue,asset_class,side,order_type,quantity,price,leverage,margin_mode,filled_quantity,status,created_at,updated_at,submission_state,reduce_only) ON {s}.orders TO {r}"
            ),
            format!(
                "GRANT UPDATE(exchange_order_id,status,filled_quantity,updated_at,submission_state,terminal_delivery_seq) ON {s}.orders TO {r}"
            ),
            format!(
                "GRANT INSERT(id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,fee,fee_currency,filled_at,futures_realized_pnl_usdt) ON {s}.fills TO {r}"
            ),
            format!(
                "GRANT USAGE ON SEQUENCE {s}.oms_terminal_delivery_seq,{s}.fills_delivery_seq_seq TO {r}"
            ),
            format!(
                "GRANT INSERT(singleton,owner_sha256,epoch,session_id,wallet_usdt,available_usdt,observed_at_ms) ON {s}.futures_demo_startup_baseline TO {r}"
            ),
        ];
        for grant in grants {
            db.exec(grant).await;
        }
        db
    }
    async fn exec(&mut self, sql: String) {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut self.admin)
            .await
            .unwrap();
    }
    async fn claim(&self) -> FuturesDemoOwnershipLease {
        FuturesDemoOwnershipLease::claim_with_oms_baseline_writer(
            &self.runtime_url,
            &self.runtime_identity,
            &self.owner,
        )
        .await
        .unwrap()
    }
    async fn phase(&mut self) -> String {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT phase FROM {}.futures_demo_owner WHERE singleton",
            self.schema
        )))
        .fetch_one(&mut self.admin)
        .await
        .unwrap()
    }
    async fn counts(&mut self) -> (i64, i64, i64) {
        let sql = format!(
            "SELECT (SELECT count(*) FROM {s}.orders),(SELECT count(*) FROM {s}.fills),(SELECT count(*) FROM {s}.futures_demo_startup_baseline)",
            s = self.schema
        );
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut self.admin)
            .await
            .unwrap()
    }
    async fn cleanup(mut self) {
        self.exec(format!("DROP SCHEMA {} CASCADE", self.schema))
            .await;
        self.exec(format!("DROP ROLE {}", self.role)).await;
        self.admin.close().await.unwrap();
    }
}

struct Fixture {
    db: Database,
    session: DemoDispatchSession,
    peer: PrivatePeer,
    last_event_ms: i64,
    exchange: Arc<Mutex<Exchange>>,
    _server: MockServer,
}
impl Fixture {
    async fn start() -> Self {
        let server = MockServer::start().await;
        let key = format!("OfflineDemo{}", Uuid::new_v4().simple());
        let exchange = Arc::new(Mutex::new(Exchange::default()));
        Mock::given(path_regex("^/fapi/"))
            .respond_with(VenueFixture {
                key: key.clone(),
                exchange: exchange.clone(),
            })
            .mount(&server)
            .await;
        let mut account = BinanceFuturesDemoAccount::new(key.clone(), SECRET.into()).unwrap();
        // Test-only client/host; server is a numeric loopback address.
        assert!(server.address().ip().is_loopback());
        account.fixture_host = Some(server.uri());
        account.client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .unwrap();
        let config = limits().configuration_digest(STRATEGY).unwrap();
        let db = Database::create(account.ownership_identity(&policy(), &config).unwrap()).await;
        let mut lease = db.claim().await;
        DemoDispatchSession::validate_start(&account, &policy(), &config, &mut lease)
            .await
            .unwrap();
        let (stream, peer) = PrivatePeer::connect(&key, "BTCUSDT", MarginMode::Isolated).await;
        let pump = PrivatePump::start(stream);
        let session =
            DemoDispatchSession::start_observing(account, policy(), config, limits(), lease, pump)
                .await
                .unwrap();
        Self {
            db,
            session,
            peer,
            last_event_ms: 0,
            exchange,
            _server: server,
        }
    }
    fn mutate(&self, f: impl FnOnce(&mut Exchange)) {
        f(&mut self.exchange.lock().unwrap());
    }
    fn mutations(&self) -> (u32, u32) {
        let state = self.exchange.lock().unwrap();
        (state.posts, state.deletes)
    }
    async fn hint(
        &mut self,
        phase: Phase,
        trade_id: i64,
    ) -> Result<DemoSessionUpdate, DemoDispatchError> {
        let (id, at) = {
            let mut state = self.exchange.lock().unwrap();
            state.advance(phase);
            (state.client_id.unwrap(), state.update_ms)
        };
        // The REST history can legitimately be unchanged on a later
        // notification. Use a strictly increasing stream timestamp while
        // retaining the original authenticated trade timestamps.
        let event_ms = at
            .max(Utc::now().timestamp_millis())
            .max(self.last_event_ms + 1);
        self.last_event_ms = event_ms;
        self.peer
            .send(json!({"e":"TRADE_LITE","E":event_ms,"T":event_ms,
            "s":"BTCUSDT","c":id,"i":EXCHANGE_ID,"t":trade_id}))
            .await;
        tokio::time::timeout(Duration::from_secs(3), self.session.stage_next_update())
            .await
            .unwrap()
            .unwrap();
        self.session.process_staged_update().await
    }
    async fn cleanup(self) {
        drop(self.session);
        assert_eq!(self.peer.key_requests(), ["POST"]);
        drop(self.peer);
        self.db.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn partial_then_terminal_receipt_is_durable_and_replay_does_not_duplicate_fills() {
    let mut f = Fixture::start().await;
    let startup = f
        .session
        .strategy_quiescent_account(Utc::now())
        .unwrap()
        .unwrap();
    assert_eq!(startup.source(), DemoAccountSource::FlatStartup);
    assert_eq!(startup.amounts().wallet_usdt, dec!(200));
    assert_eq!(startup.amounts().position_quantity, Decimal::ZERO);
    assert!(
        f.session
            .strategy_quiescent_account(startup.requested_at() + chrono::TimeDelta::seconds(31))
            .unwrap()
            .is_none()
    );

    assert_eq!(f.db.phase().await, "observing");
    assert_eq!(f.db.counts().await, (0, 0, 0));
    let DemoDispatchOutcome::Acknowledged {
        order_id,
        exchange_id,
    } = f.session.dispatch(&intent()).await.unwrap()
    else {
        panic!("expected verified ACK")
    };
    assert_eq!(exchange_id, EXCHANGE_ID);
    assert_eq!(f.session.pending_order(), Some(order_id));
    assert!(f.session.strategy_quiescent_account(Utc::now()).is_err());
    assert_eq!(f.db.phase().await, "execution_unresolved");
    assert_eq!(f.db.counts().await, (1, 0, 1));
    let DemoSessionUpdate::OrderCommitted {
        order,
        new_fill_count,
    } = f.hint(Phase::Partial, 1).await.unwrap()
    else {
        panic!("partial must not publish terminal receipt")
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.filled_quantity, dec!(0.04));
    assert_eq!(new_fill_count, 1);
    assert_eq!(f.db.counts().await, (1, 1, 1));
    assert_eq!(f.session.position_quantity(), Decimal::ZERO);
    assert!(f.session.strategy_quiescent_account(Utc::now()).is_err());
    assert_eq!(
        f.session.dispatch(&intent()).await,
        Err(DemoDispatchError::Pending)
    );
    let DemoSessionUpdate::Settled {
        order,
        new_fill_count,
        account,
        terminal,
    } = f.hint(Phase::Filled, 2).await.unwrap()
    else {
        panic!("expected sealed terminal receipt")
    };
    assert_eq!(new_fill_count, 1);
    assert_eq!(order.id, order_id);
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(terminal.order(), &order);
    assert_eq!(terminal.binding(), &f.session.strategy_binding());
    assert_eq!(terminal.fills().len(), 2);
    assert_eq!(terminal.fills()[0].exchange_trade_id, 1);
    assert_eq!(terminal.fills()[1].exchange_trade_id, 2);
    assert_eq!(terminal.fills()[0].realized_pnl_usdt, Some(Decimal::ZERO));
    assert_eq!(terminal.account(), &account);
    let observed = f
        .session
        .strategy_quiescent_account(Utc::now())
        .unwrap()
        .unwrap();
    assert_eq!(observed.source(), DemoAccountSource::TerminalReconciliation);
    assert_eq!(
        observed.amounts(),
        DemoAccountAmounts {
            wallet_usdt: account.wallet_usdt,
            available_usdt: account.available_usdt,
            isolated_wallet_usdt: account.isolated_wallet,
            position_quantity: account.position_quantity,
        }
    );
    assert!(observed.received_at() >= startup.received_at());

    assert_eq!(account.wallet_usdt, dec!(199.9));
    assert_eq!(account.position_quantity, dec!(0.1));
    assert_eq!(f.session.position_quantity(), dec!(0.1));
    assert_eq!(f.session.pending_order(), None);
    let evidence = f
        .session
        .lease
        .read_oms_order_evidence(order_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evidence.order, order);
    assert_eq!(evidence.fills.as_slice(), terminal.fills());
    let DemoSessionUpdate::OrderCommitted { new_fill_count, .. } =
        f.hint(Phase::Filled, 2).await.unwrap()
    else {
        panic!("duplicate must not issue terminal receipt")
    };
    assert_eq!(new_fill_count, 0);
    assert_eq!(f.db.counts().await, (1, 2, 1));
    assert_eq!(f.mutations(), (1, 0));
    let paths = f.exchange.lock().unwrap().paths.clone();
    assert!(paths.iter().any(|p| p == "GET /fapi/v1/userTrades"));
    assert!(paths.iter().filter(|p| *p == "GET /fapi/v1/order").count() >= 6);
    assert!(
        paths
            .iter()
            .all(|p| p.starts_with("GET /fapi/") || p == "POST /fapi/v1/order")
    );
    f.session.begin_drain();
    assert!(f.session.drain_quiet().unwrap());
    assert!(f.session.operator_snapshot().durable_unresolved);
    assert_eq!(f.db.phase().await, "execution_unresolved");
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn uncertain_post_and_uncertain_cancel_require_positive_lookup_and_never_retry() {
    let mut f = Fixture::start().await;
    f.mutate(|x| {
        x.ambiguous_post = true;
        x.ambiguous_delete = true;
    });
    let DemoDispatchOutcome::Uncertain { order_id } = f.session.dispatch(&intent()).await.unwrap()
    else {
        panic!("HTTP failure is ambiguous")
    };
    assert_eq!(f.db.counts().await, (1, 0, 1));
    assert_eq!(f.session.operator_snapshot().verified_exchange_id, None);
    f.session.begin_drain();
    assert!(matches!(
        f.session.cancel_pending().await.unwrap(),
        DemoCancelOutcome::Uncertain { .. }
    ));
    assert_eq!(f.mutations(), (1, 1));
    assert_eq!(f.session.pending_order(), Some(order_id));
    assert_eq!(
        f.session.operator_snapshot().verified_exchange_id,
        Some(EXCHANGE_ID)
    );
    assert!(matches!(
        f.session.cancel_pending().await,
        Err(DemoDispatchError::CancelAttempted)
    ));
    let DemoSessionUpdate::Settled {
        order,
        terminal,
        account,
        ..
    } = f.session.reconcile_pending().await.unwrap()
    else {
        panic!("authenticated canceled history must settle")
    };
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(order.id, order_id);
    assert!(terminal.fills().is_empty());
    assert_eq!(account.wallet_usdt, dec!(200));
    assert_eq!(account.position_quantity, Decimal::ZERO);
    assert_eq!(f.db.counts().await, (1, 0, 1));
    assert!(f.session.drain_quiet().unwrap());
    assert_eq!(f.db.phase().await, "execution_unresolved");
    assert_eq!(f.mutations(), (1, 1));
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn rewritten_committed_trade_prefix_refuses_terminal_history() {
    let mut f = Fixture::start().await;
    let DemoDispatchOutcome::Acknowledged { order_id, .. } =
        f.session.dispatch(&intent()).await.unwrap()
    else {
        panic!("ACK")
    };
    assert!(matches!(
        f.hint(Phase::Partial, 1).await.unwrap(),
        DemoSessionUpdate::OrderCommitted {
            new_fill_count: 1,
            ..
        }
    ));
    f.mutate(|x| x.altered_prefix = true);
    assert!(matches!(
        f.hint(Phase::Filled, 2).await,
        Err(DemoDispatchError::Durable)
    ));
    assert_eq!(f.db.counts().await, (1, 1, 1));
    assert_eq!(f.session.pending_order(), Some(order_id));
    assert_eq!(
        f.session.operator_snapshot().state,
        DemoOperatorState::Stopped
    );
    assert_eq!(
        f.session.dispatch(&intent()).await,
        Err(DemoDispatchError::Ended)
    );
    assert_eq!(f.mutations(), (1, 0));
    assert_eq!(f.db.phase().await, "execution_unresolved");
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn wallet_mismatch_keeps_committed_fills_but_refuses_sealed_terminal_receipt() {
    let mut f = Fixture::start().await;
    let DemoDispatchOutcome::Acknowledged { order_id, .. } =
        f.session.dispatch(&intent()).await.unwrap()
    else {
        panic!("ACK")
    };
    f.hint(Phase::Partial, 1).await.unwrap();
    f.mutate(|x| x.wrong_wallet = true);
    assert!(matches!(
        f.hint(Phase::Filled, 2).await,
        Err(DemoDispatchError::Settled(SettledError::Mismatch))
    ));
    assert_eq!(f.db.counts().await, (1, 2, 1));
    assert_eq!(f.session.pending_order(), Some(order_id));
    assert_eq!(
        f.session.operator_snapshot().state,
        DemoOperatorState::Stopped
    );
    assert!(f.session.operator_snapshot().durable_unresolved);
    assert_eq!(f.mutations(), (1, 0));
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn staged_account_event_blocks_submission_until_processed() {
    let mut f = Fixture::start().await;
    let now = Utc::now().timestamp_millis();
    f.peer
        .send(
            json!({"e":"ACCOUNT_UPDATE","E":now,"T":now,"a":{"m":"ORDER",
        "B":[{"a":"USDT","wb":"200","cw":"200","bc":"0"}],"P":[]}}),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(3), f.session.stage_next_update())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        f.session.dispatch(&intent()).await,
        Err(DemoDispatchError::Pending)
    );
    assert_eq!(f.db.counts().await, (0, 0, 0));
    assert_eq!(f.db.phase().await, "observing");
    assert!(matches!(
        f.session.process_staged_update().await.unwrap(),
        DemoSessionUpdate::AccountObserved
    ));
    assert!(matches!(
        f.session.dispatch(&intent()).await.unwrap(),
        DemoDispatchOutcome::Acknowledged { .. }
    ));
    assert_eq!(f.mutations(), (1, 0));
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn expired_or_stopped_decision_cannot_arm_or_send_and_read_only_release_is_real() {
    let mut f = Fixture::start().await;
    let (tx, rx) = watch::channel(false);
    assert_eq!(
        f.session
            .dispatch_before(&intent(), Instant::now(), &rx)
            .await,
        Err(DemoDispatchError::DecisionDeadline)
    );
    tx.send(true).unwrap();
    assert_eq!(
        f.session
            .dispatch_before(&intent(), Instant::now() + Duration::from_secs(5), &rx)
            .await,
        Err(DemoDispatchError::Draining)
    );
    assert_eq!(f.db.phase().await, "observing");
    assert_eq!(f.db.counts().await, (0, 0, 0));
    assert_eq!(f.mutations(), (0, 0));
    f.session.finish_read_only().await.unwrap();
    assert_eq!(f.db.phase().await, "idle");
    let lease = f.db.claim().await;
    assert_eq!(lease.epoch(), 2);
    lease.finish_read_only().await.unwrap();
    f.db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn private_websocket_loss_after_owned_post_blocks_lookup_and_preserves_durable_order() {
    let mut f = Fixture::start().await;
    let DemoDispatchOutcome::Acknowledged { order_id, .. } =
        f.session.dispatch(&intent()).await.unwrap()
    else {
        panic!("ACK")
    };
    f.peer.close().await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), f.session.stage_next_update())
            .await
            .unwrap(),
        Err(DemoDispatchError::Stream)
    ));
    assert_eq!(f.db.counts().await, (1, 0, 1));
    assert_eq!(f.session.pending_order(), Some(order_id));
    assert!(f.session.operator_snapshot().durable_unresolved);
    assert!(f.session.reconcile_pending().await.is_err());
    assert!(f.session.cancel_pending().await.is_err());
    assert!(f.session.dispatch(&intent()).await.is_err());
    assert_eq!(f.mutations(), (1, 0));
    assert_eq!(f.db.phase().await, "execution_unresolved");
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn private_foreign_frame_invalidates_pump_before_any_durable_mutation() {
    let mut f = Fixture::start().await;
    let at = Utc::now().timestamp_millis();
    f.peer
        .send(json!({"e":"TRADE_LITE","E":at,"T":at,"s":"ETHUSDT","c":Uuid::new_v4(),"i":42,"t":1}))
        .await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), f.session.stage_next_update())
            .await
            .unwrap(),
        Err(DemoDispatchError::Stream)
    ));
    assert_eq!(f.db.counts().await, (0, 0, 0));
    assert_eq!(f.db.phase().await, "observing");
    assert!(f.session.dispatch(&intent()).await.is_err());
    assert_eq!(f.mutations(), (0, 0));
    assert!(f.session.finish_read_only().await.is_err());
    // No quiet stream means no positive release; keep the original marker.
    assert_eq!(f.db.phase().await, "observing");
    f.db.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn private_pump_overflow_invalidates_boundary_instead_of_dropping_and_continuing() {
    let mut f = Fixture::start().await;
    let at = Utc::now().timestamp_millis();
    // Hold back the consumer. The real pump must fail on its bounded
    // queue rather than block the private socket or silently drop data.
    for i in 0..=STREAM_CAPACITY {
        let ms = at + i as i64;
        f.peer
            .send(json!({"e":"ACCOUNT_UPDATE","E":ms,"T":ms,"a":{"m":"ORDER",
            "B":[{"a":"USDT","wb":"200","cw":"200","bc":"0"}],"P":[]}}))
            .await;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while !f.session.pump.task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.session.pump.events.len(), STREAM_CAPACITY);
    assert_eq!(
        f.session.dispatch(&intent()).await,
        Err(DemoDispatchError::Stream)
    );
    assert_eq!(f.db.counts().await, (0, 0, 0));
    assert_eq!(f.mutations(), (0, 0));
    assert!(f.session.stage_next_update().await.is_err());
    assert_eq!(f.db.phase().await, "observing");
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL with role creation"]
async fn recovery_income_audits_remote_suffix_and_refuses_changed_or_foreign_flows() {
    use crate::futures_demo_account::recovery_income::RecoveryIncomeError;
    use apexes_oms::futures_demo_ownership::{
        FuturesDemoOwnershipError, recovery::RecoveryAuditLock,
    };
    let mut f = Fixture::start().await;
    assert!(matches!(
        f.session.dispatch(&intent()).await.unwrap(),
        DemoDispatchOutcome::Acknowledged { .. }
    ));
    f.hint(Phase::Partial, 1).await.unwrap();
    f.mutate(|state| state.advance(Phase::Filled));
    assert_eq!(f.db.counts().await, (1, 1, 1));
    let Fixture {
        mut db,
        session,
        peer,
        exchange,
        _server,
        ..
    } = f;
    let DemoDispatchSession {
        account,
        lease,
        pump,
        configuration_sha256,
        ..
    } = session;
    drop(lease);
    drop(pump);
    assert_eq!(peer.key_requests(), ["POST"]);
    drop(peer);
    let mut guard = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match RecoveryAuditLock::acquire(&db.runtime_url, &db.runtime_identity, &db.owner).await
            {
                Ok(guard) => break guard,
                Err(FuturesDemoOwnershipError::Busy) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("original recovery guard refused: {error}"),
            }
        }
    })
    .await
    .unwrap();
    let before = guard.evidence().clone();
    let report = account
        .audit_unresolved_income(&policy(), &configuration_sha256, &mut guard)
        .await
        .unwrap();
    assert_eq!(report.known.projection.missing_fill_count, 1);
    assert_eq!(report.income.commission_usdt, dec!(0.10));
    assert_eq!(report.income.realized_pnl_usdt, Decimal::ZERO);
    assert_eq!(report.income.rows.len(), 2);
    assert!(!report.known.resume_authorized);
    assert_eq!(guard.evidence(), &before);
    {
        let mut state = exchange.lock().unwrap();
        assert_eq!(state.income_reads, 2);
        state.change_income = true;
    }
    assert_eq!(
        account
            .audit_unresolved_income(&policy(), &configuration_sha256, &mut guard)
            .await,
        Err(RecoveryIncomeError::Changed)
    );
    {
        let mut state = exchange.lock().unwrap();
        state.change_income = false;
        state.unsupported_income = true;
    }
    assert_eq!(
        account
            .audit_unresolved_income(&policy(), &configuration_sha256, &mut guard)
            .await,
        Err(RecoveryIncomeError::Flow)
    );
    {
        let mut state = exchange.lock().unwrap();
        assert_eq!(state.income_reads, 5);
        state.unsupported_income = false;
    }
    use crate::futures_demo_account::recovery_history::RecoveryHistoryError;
    let history = account
        .audit_unresolved_history(&policy(), &configuration_sha256, &mut guard)
        .await
        .unwrap();
    assert_eq!(history.orders.len(), 1);
    assert_eq!(history.orders[0].trade_ids, vec![1, 2]);
    assert_eq!(history.orders[0].executed_quantity, dec!(0.1));
    assert!(!history.income.known.resume_authorized);
    {
        let mut state = exchange.lock().unwrap();
        assert_eq!(state.history_reads, 2);
        state.foreign_history = true;
    }
    assert_eq!(
        account
            .audit_unresolved_history(&policy(), &configuration_sha256, &mut guard)
            .await,
        Err(RecoveryHistoryError::History)
    );
    {
        let mut state = exchange.lock().unwrap();
        state.foreign_history = false;
        state.foreign_algo = true;
    }
    assert_eq!(
        account
            .audit_unresolved_history(&policy(), &configuration_sha256, &mut guard)
            .await,
        Err(RecoveryHistoryError::Algo)
    );
    guard.verify_unchanged().await.unwrap();
    assert_eq!(guard.evidence(), &before);
    drop(guard);
    assert_eq!(db.counts().await, (1, 1, 1));
    assert_eq!(db.phase().await, "execution_unresolved");
    {
        let state = exchange.lock().unwrap();
        assert_eq!((state.posts, state.deletes), (1, 0));
        assert_eq!(state.income_reads, 13);
        assert_eq!(state.history_reads, 4);
    }
    db.cleanup().await;
}
