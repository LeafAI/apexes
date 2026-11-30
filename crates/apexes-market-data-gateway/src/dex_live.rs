//! Shared, bounded finalized archive following. No unfinalized RPC events.
use apexes_market_data_chain::{FinalizedDexTail, FinalizedV3EventBatch};
use apexes_security::{AuditLog, BearerToken};
use apexes_storage::FinalizedDexStore;
use axum::{
    Router,
    extract::{
        Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Semaphore, watch};

const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_CLIENTS: usize = 32;
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
struct Snapshot {
    pages: Vec<Arc<str>>,
    bytes: usize,
    stopped: bool,
}

#[derive(Serialize)]
struct Frame<'a> {
    source_id: &'a str,
    batch_index: usize,
    batch: &'a FinalizedV3EventBatch,
}

impl Snapshot {
    fn append(&mut self, source: &str, batch: &FinalizedV3EventBatch) -> Result<(), String> {
        let json = serde_json::to_string(&Frame {
            source_id: source,
            batch_index: self.pages.len(),
            batch,
        })
        .map_err(|_| "cannot encode DEX stream frame")?;
        let bytes = self
            .bytes
            .checked_add(json.len())
            .ok_or("DEX stream size overflow")?;
        if bytes > MAX_BYTES {
            return Err("DEX stream byte bound exceeded".into());
        }
        self.pages.push(Arc::from(json));
        self.bytes = bytes;
        Ok(())
    }
}

#[derive(Clone)]
pub struct DexLive {
    snapshot: watch::Receiver<Snapshot>,
    clients: Arc<Semaphore>,
}

impl DexLive {
    /// Start one shared reader; initial count must exist at startup.
    /// Zero permits following a new archive before the first batch.
    pub async fn start(
        store: FinalizedDexStore,
        source: String,
        initial_count: u16,
        poll_ms: u64,
    ) -> Result<(Self, Vec<FinalizedV3EventBatch>), String> {
        if initial_count > 1024 || !(100..=60_000).contains(&poll_ms) {
            return Err("invalid DEX stream budget".into());
        }
        let mut tail = FinalizedDexTail::new(source)?;
        let mut snapshot = Snapshot::default();
        let initial = tokio::time::timeout(Duration::from_secs(120), async {
            let mut batches = Vec::with_capacity(usize::from(initial_count));
            for _ in 0..initial_count {
                let batch = tail
                    .poll_next(&store)
                    .await?
                    .ok_or("missing initial DEX stream batch")?;
                snapshot.append(tail.source_id(), &batch)?;
                batches.push(batch);
            }
            Ok::<_, String>(batches)
        })
        .await
        .map_err(|_| "DEX stream initialization timed out")??;
        let (sender, receiver) = watch::channel(snapshot.clone());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sender.closed() => return,
                    _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                }
                let result = tail.poll_next(&store).await.and_then(|batch| {
                    if let Some(batch) = batch {
                        snapshot.append(tail.source_id(), &batch)?;
                        sender.send_replace(snapshot.clone());
                    }
                    Ok(())
                });
                if let Err(reason) = result {
                    tracing::warn!(reason, "DEX archive following stopped");
                    snapshot.stopped = true;
                    sender.send_replace(snapshot);
                    return;
                }
            }
        });
        Ok((
            Self {
                snapshot: receiver,
                clients: Arc::new(Semaphore::new(MAX_CLIENTS)),
            },
            initial,
        ))
    }

    pub fn router(self, token: Arc<BearerToken>, audit: Arc<AuditLog>) -> Router {
        crate::server::access_layer(
            Router::new()
                .route("/dex/live", get(upgrade))
                .with_state(self),
            Some(token),
            Some(audit),
            "dex-live",
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    from: usize,
}

async fn upgrade(
    State(state): State<DexLive>,
    Query(cursor): Query<Cursor>,
    ws: WebSocketUpgrade,
) -> Response {
    if cursor.from > state.snapshot.borrow().pages.len() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if state.snapshot.borrow().stopped {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(permit) = state.clients.try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    ws.max_message_size(1024)
        .max_frame_size(1024)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            stream(socket, state.snapshot, cursor.from).await;
        })
}

async fn send(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        tokio::time::timeout(SEND_TIMEOUT, socket.send(message)).await,
        Ok(Ok(()))
    )
}

async fn stream(mut socket: WebSocket, mut receiver: watch::Receiver<Snapshot>, mut next: usize) {
    loop {
        let (page, stopped) = {
            let current = receiver.borrow_and_update();
            (current.pages.get(next).cloned(), current.stopped)
        };
        if let Some(page) = page {
            if !send(&mut socket, Message::Text(page.to_string().into())).await {
                return;
            }
            next += 1;
            continue;
        }
        if stopped {
            let _ = send(
                &mut socket,
                Message::Close(Some(axum::extract::ws::CloseFrame {
                    code: 1011,
                    reason: "archive following stopped".into(),
                })),
            )
            .await;
            return;
        }
        tokio::select! {
            changed = receiver.changed() => if changed.is_err() { return; },
            frame = socket.recv() => match frame {
                Some(Ok(Message::Ping(_))) => { /* tungstenite queues automatic pong */ }
                Some(Ok(Message::Pong(_))) => {},
                _ => return,
            },
            _ = tokio::time::sleep(Duration::from_secs(15)) => if !send(&mut socket, Message::Ping(Vec::new().into())).await { return; }
        }
    }
}
