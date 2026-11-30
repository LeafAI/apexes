//! Feature 1.1.2: authenticated, immutable DEX archive replay pages.
//! Separate from Binance /market; optional live following has its own route.
use apexes_core::ChainBlockHeader;
use apexes_market_data_chain::{
    FinalizedV3EventBatch, SwapProtocol, V3TradeConfig, finalized_dex_source_id,
    read_finalized_dex_prefix,
};
use apexes_security::{AuditLog, BearerToken};
use apexes_storage::FinalizedDexStore;
use axum::{
    Router,
    body::Bytes,
    extract::{Path as RoutePath, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::{fs::File, io::Read, path::Path, sync::Arc};

const MAX_CONFIG_BYTES: u64 = 64 * 1024;
// Allows for the repeated source identity and per-page envelope in addition
// to the 8 MiB verified archive payload bound.
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    protocol: SwapProtocol,
    trade: V3TradeConfig,
    initial_anchor: ChainBlockHeader,
    batch_count: u16,
    live_poll_ms: Option<u64>,
}

#[derive(Serialize)]
struct Page<'a> {
    source_id: &'a str,
    batch_index: usize,
    batch_count: usize,
    batch: &'a FinalizedV3EventBatch,
}

/// Only constructible from a fully validated prefix. All response bodies
/// are prepared once; requests do not query storage or serialize events.
pub struct DexHistory {
    pages: Arc<Vec<Bytes>>,
    live: Option<crate::dex_live::DexLive>,
}

impl DexHistory {
    /// Load bounded local configuration and an existing read-only archive.
    /// Endpoint secrets are not included in responses or diagnostics.
    pub async fn load_config(path: &Path, url: &str) -> Result<Self, String> {
        let mut data = Vec::new();
        File::open(path)
            .map_err(|_| "cannot open DEX history config")?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|_| "cannot read DEX history config")?;
        if data.len() as u64 > MAX_CONFIG_BYTES {
            return Err("DEX history config exceeds byte bound".into());
        }
        let config: Config =
            serde_json::from_slice(&data).map_err(|_| "invalid DEX history config")?;
        let endpoint = reqwest::Url::parse(url).map_err(|_| "invalid DEX history endpoint")?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || endpoint.fragment().is_some()
        {
            return Err("invalid DEX history endpoint".into());
        }
        let source =
            finalized_dex_source_id(config.protocol, &config.trade, &config.initial_anchor)?;
        if let Some(poll_ms) = config.live_poll_ms {
            let (live, batches) = crate::dex_live::DexLive::start(
                FinalizedDexStore::open_existing(url),
                source.clone(),
                config.batch_count,
                poll_ms,
            )
            .await?;
            let mut history = Self::encode(&source, &batches)?;
            history.live = Some(live);
            Ok(history)
        } else {
            Self::load(
                &FinalizedDexStore::open_existing(url),
                &source,
                config.batch_count,
            )
            .await
        }
    }

    pub async fn load(
        store: &FinalizedDexStore,
        source_id: &str,
        count: u16,
    ) -> Result<Self, String> {
        let batches = read_finalized_dex_prefix(store, source_id, count).await?;
        Self::encode(source_id, &batches)
    }

    fn encode(source_id: &str, batches: &[FinalizedV3EventBatch]) -> Result<Self, String> {
        let mut pages = Vec::with_capacity(batches.len());
        let mut total = 0usize;
        for (batch_index, batch) in batches.iter().enumerate() {
            let bytes = serde_json::to_vec(&Page {
                source_id,
                batch_index,
                batch_count: batches.len(),
                batch,
            })
            .map_err(|_| "cannot encode DEX history response")?;
            total = total
                .checked_add(bytes.len())
                .ok_or("DEX history size overflow")?;
            if total > MAX_RESPONSE_BYTES {
                return Err("DEX history responses exceed byte bound".into());
            }
            pages.push(Bytes::from(bytes));
        }
        Ok(Self {
            pages: Arc::new(pages),
            live: None,
        })
    }

    /// Opt-in route; authentication and audit are mandatory, with no
    /// anonymous fallback. This router sets no Binance network header.
    pub fn router(self, token: Arc<BearerToken>, audit: Arc<AuditLog>) -> Router {
        let router = Router::new()
            .route("/dex/finalized/{ordinal}", get(page))
            .with_state(self.pages);
        let router = crate::server::access_layer(
            router,
            Some(token.clone()),
            Some(audit.clone()),
            "dex-history",
        );
        match self.live {
            Some(live) => router.merge(live.router(token, audit)),
            None => router,
        }
    }
}

async fn page(
    State(pages): State<Arc<Vec<Bytes>>>,
    RoutePath(ordinal): RoutePath<usize>,
) -> Response {
    match pages.get(ordinal) {
        Some(bytes) => (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
