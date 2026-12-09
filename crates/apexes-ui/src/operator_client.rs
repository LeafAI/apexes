//! Connection from the operator console to a running engine's
//! `/session/ws`: authenticates with a bearer token, forwards engine
//! messages to the UI, sends the operator's commands, and reconnects with
//! the same backoff the market-data client uses.
//!
//! Safety property: commands are only ever sent over a connection that is
//! currently up. Anything queued while disconnected is DISCARDED on
//! reconnect, so a click made against a dead link can never fire later
//! against a different engine state (a stale "resume trading" is the
//! dangerous case).

use apexes_backtest::SessionCommand;
use apexes_engine::SessionMessage;
use futures::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::client::{BackoffState, ConnectionStatus};

#[derive(Debug, Clone)]
pub struct OperatorClientConfig {
    /// `ws://host:port/session/ws`
    pub url: String,
    /// Bearer token (any role); `None` for an engine running without auth.
    pub token: Option<String>,
}

fn build_request(
    config: &OperatorClientConfig,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, String> {
    let mut request = config
        .url
        .as_str()
        .into_client_request()
        .map_err(|_| "invalid engine URL".to_string())?;
    if let Some(token) = &config.token {
        request.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(token)
                .parse()
                .map_err(|_| "token contains characters not allowed in a header".to_string())?,
        );
    }
    Ok(request)
}

/// Encodes a command exactly as the engine expects it.
pub fn command_frame(command: SessionCommand) -> String {
    serde_json::to_string(&SessionMessage::Command(command))
        .expect("SessionMessage serialization cannot fail")
}

/// A local transport generation. Zero means that no socket is admitted.
pub const EVENT_CAPACITY: usize = 32;
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
pub const COMMAND_CAPACITY: usize = 32;
const COMMAND_MAX_AGE: Duration = Duration::from_secs(2);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct LinkEvent {
    pub epoch: u64,
    pub message: SessionMessage,
}

pub struct LinkCommand {
    epoch: u64,
    queued_at: Instant,
    command: SessionCommand,
}

impl LinkCommand {
    /// Bind the command to the generation actually rendered, never to a
    /// fresh lookup of the currently connected socket at send time.
    pub fn new(epoch: u64, command: SessionCommand) -> Self {
        Self {
            epoch,
            command,
            queued_at: Instant::now(),
        }
    }

    fn admitted(&self, epoch: u64, now: Instant) -> bool {
        epoch != 0
            && self.epoch == epoch
            && now
                .checked_duration_since(self.queued_at)
                .is_some_and(|age| age <= COMMAND_MAX_AGE)
    }
}

/// Consume a bounded batch of observations from exactly the current
/// transport. A watch receiver can miss an entire disconnect/reconnect
/// cycle; the generation comparison still invalidates the old console.
pub fn pump_current(
    state: &mut crate::operator::OperatorState,
    events: &mut mpsc::Receiver<LinkEvent>,
    status: &watch::Receiver<ConnectionStatus>,
    epoch: &watch::Receiver<u64>,
    rendered_epoch: &mut u64,
) {
    let current = || {
        if epoch.has_changed().is_err() || status.has_changed().is_err() {
            (0, ConnectionStatus::Disconnected)
        } else {
            let generation = *epoch.borrow();
            let connection = if generation != 0 {
                ConnectionStatus::Connected
            } else if *status.borrow() == ConnectionStatus::Connected {
                ConnectionStatus::Reconnecting
            } else {
                *status.borrow()
            };
            (generation, connection)
        }
    };
    let sync = |state: &mut crate::operator::OperatorState, rendered: &mut u64| {
        let (generation, connection) = current();
        if *rendered != generation {
            state.reset_transport();
            *rendered = generation;
        }
        state.set_connection(connection);
        generation
    };
    sync(state, rendered_epoch);
    for _ in 0..EVENT_CAPACITY {
        let Ok(event) = events.try_recv() else { break };
        // Refresh after receiving: a new epoch may have published its first
        // identity message since the start of the frame. Do not lose it.
        let generation = sync(state, rendered_epoch);
        if generation != 0 && event.epoch == generation {
            state.apply(event.message);
        }
    }
    sync(state, rendered_epoch);
}

/// Runs until the console is dropped. No command is retried on another
/// transport. A timed-out send is ambiguous, not an execution receipt.
pub async fn run(
    config: OperatorClientConfig,
    events: mpsc::Sender<LinkEvent>,
    status: watch::Sender<ConnectionStatus>,
    mut commands: mpsc::Receiver<LinkCommand>,
    epoch: watch::Sender<u64>,
) {
    let mut backoff = BackoffState::new();
    let mut generation = 0u64;
    epoch.send_replace(0);
    loop {
        for _ in 0..COMMAND_CAPACITY {
            if commands.try_recv().is_err() {
                break;
            }
        }
        if events.is_closed() || commands.is_closed() {
            return;
        }
        let request = match build_request(&config) {
            Ok(request) => request,
            Err(reason) => {
                tracing::error!(reason, "operator client: cannot build request");
                status.send_replace(ConnectionStatus::Disconnected);
                return;
            }
        };
        let socket_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let connection = tokio::select! {
            _ = events.closed() => return,
            result = tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async_with_config(request, Some(socket_config), false)) => result,
        };
        if let Ok(Ok((socket, _))) = connection {
            let Some(next) = generation.checked_add(1) else {
                status.send_replace(ConnectionStatus::Disconnected);
                return;
            };
            generation = next;
            tracing::info!("operator client: connected");
            backoff.reset();
            // Discard anything queued before the handshake completed,
            // then publish the new generation. Even a racing producer
            // with an old generation is refused by the send gate below.
            for _ in 0..COMMAND_CAPACITY {
                if commands.try_recv().is_err() {
                    break;
                }
            }
            epoch.send_replace(generation);
            status.send_replace(ConnectionStatus::Connected);
            let (mut write, mut read) = socket.split();
            loop {
                tokio::select! {
                    _ = events.closed() => return,
                    frame = read.next() => match frame {
                        Some(Ok(Message::Text(text))) => {
                            match serde_json::from_str::<SessionMessage>(&text) {
                                Ok(SessionMessage::Command(_)) => {
                                    tracing::warn!("operator client: unexpected server command; resetting transport");
                                    break;
                                }
                                Ok(message) => {
                                    if events.try_send(LinkEvent { epoch: generation, message }).is_err() {
                                        tracing::warn!("operator observation queue unavailable; resetting transport");
                                        break;
                                    }
                                }
                                Err(_) => {
                                    tracing::warn!("operator client: invalid engine message; resetting transport");
                                    break;
                                }
                            }
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                        Some(Ok(_)) => {}
                    },
                    command = commands.recv() => match command {
                        Some(command) if command.admitted(generation, Instant::now()) => {
                            let result = tokio::time::timeout(WRITE_TIMEOUT,
                                write.send(Message::Text(command_frame(command.command).into()))).await;
                            if !matches!(result, Ok(Ok(()))) {
                                tracing::warn!("operator command send outcome unknown; no replay");
                                break;
                            }
                        }
                        Some(command) if command.epoch == generation => {
                            tracing::warn!("operator command expired before send; resetting transport without replay");
                            break;
                        }
                        Some(_) => tracing::warn!("operator command belonged to a different transport; discarded"),
                        None => return,
                    },
                }
            }
        } else {
            tracing::warn!("operator client: connection failed or timed out");
        }
        epoch.send_replace(0);
        status.send_replace(ConnectionStatus::Reconnecting);
        tokio::select! {
            _ = events.closed() => return,
            _ = tokio::time::sleep(backoff.next_delay()) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_carries_the_bearer_token() {
        let request = build_request(&OperatorClientConfig {
            url: "ws://127.0.0.1:9100/session/ws".into(),
            token: Some("tok-tok-tok-tok-tok".into()),
        })
        .unwrap();
        assert_eq!(
            request.headers().get("Authorization").unwrap(),
            "Bearer tok-tok-tok-tok-tok"
        );
        let none = build_request(&OperatorClientConfig {
            url: "ws://127.0.0.1:9100/session/ws".into(),
            token: None,
        })
        .unwrap();
        assert!(none.headers().get("Authorization").is_none());
    }

    #[test]
    fn bad_urls_and_tokens_are_rejected_up_front() {
        assert!(
            build_request(&OperatorClientConfig {
                url: "not a url".into(),
                token: None
            })
            .is_err()
        );
        assert!(
            build_request(&OperatorClientConfig {
                url: "ws://x/session/ws".into(),
                token: Some("bad\ntoken".into())
            })
            .is_err()
        );
    }

    #[tokio::test]
    async fn commands_queued_during_reconnect_are_discarded_not_replayed() {
        use futures::StreamExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (first_stream, _) = listener.accept().await.unwrap();
            let mut first = accept_async(first_stream).await.unwrap();
            first.close(None).await.unwrap();
            drop(first);

            let (second_stream, _) =
                tokio::time::timeout(Duration::from_secs(3), listener.accept())
                    .await
                    .expect("client should retry the engine connection")
                    .unwrap();
            let mut second = accept_async(second_stream).await.unwrap();
            // A command queued while disconnected must not appear on this
            // new connection. Ignore protocol pings; only command text is
            // actionable at the engine boundary.
            tokio::time::timeout(Duration::from_millis(250), async {
                while let Some(frame) = second.next().await {
                    match frame.unwrap() {
                        Message::Text(text) => return Some(text.to_string()),
                        Message::Close(_) => return None,
                        _ => {}
                    }
                }
                None
            })
            .await
            .is_err()
        });

        let (events_tx, events_rx) = mpsc::channel(EVENT_CAPACITY);
        let (status_tx, mut status_rx) = watch::channel(ConnectionStatus::default());
        let (commands_tx, commands_rx) = mpsc::channel(COMMAND_CAPACITY);
        let (epoch_tx, _epoch_rx) = watch::channel(0);
        let client = tokio::spawn(run(
            OperatorClientConfig {
                url: format!("ws://{address}/session/ws"),
                token: None,
            },
            events_tx,
            status_tx,
            commands_rx,
            epoch_tx,
        ));

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if *status_rx.borrow() == ConnectionStatus::Reconnecting {
                    break;
                }
                status_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("the first closed socket should enter reconnect backoff");
        // Every risk-sensitive command queued while disconnected is stale,
        // not only ResumeTrading. None may cross the reconnect boundary.
        for command in [
            SessionCommand::SetParam {
                name: "quantity".into(),
                value: rust_decimal::Decimal::new(2, 2),
            },
            SessionCommand::Halt {
                reason: "stale halt".into(),
                flatten: false,
            },
            SessionCommand::ResumeTrading,
            SessionCommand::ManualOrder {
                symbol: "BTCUSDT".into(),
                side: apexes_core::Side::Buy,
                order_type: apexes_core::OrderType::Market,
                quantity: rust_decimal::Decimal::new(1, 3),
                price: None,
            },
            SessionCommand::CancelOrder {
                order_id: "stale-order-id".into(),
            },
            SessionCommand::Stop,
            SessionCommand::StopAndCancel,
            SessionCommand::UnwindSpot { symbol: None },
        ] {
            commands_tx
                .try_send(LinkCommand::new(0, command))
                .expect("client command channel is open");
        }

        assert!(server.await.unwrap(), "no stale control command may replay");
        client.abort();
        drop(events_rx);
    }

    #[test]
    fn command_frames_match_the_engine_wire_format() {
        let json = command_frame(SessionCommand::Halt {
            reason: "r".into(),
            flatten: true,
        });
        assert_eq!(
            json,
            r#"{"type":"Command","Halt":{"reason":"r","flatten":true}}"#
        );
        assert_eq!(
            command_frame(SessionCommand::ResumeTrading),
            r#"{"type":"Command","ResumeTrading":null}"#
        );
    }
}

#[cfg(test)]
#[path = "operator_client/link_tests.rs"]
mod link_tests;
