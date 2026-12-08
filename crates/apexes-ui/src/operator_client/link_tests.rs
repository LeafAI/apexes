use super::*;
use crate::operator::{OperatorAction, OperatorState};
use apexes_engine::EngineStatus;
use tokio::{net::TcpListener, sync::oneshot};
use tokio_tungstenite::accept_async;

fn identity(actor: &str, role: &str) -> SessionMessage {
    SessionMessage::Status(EngineStatus {
        actor: actor.into(),
        role: role.into(),
        ..Default::default()
    })
}

fn event(epoch: u64, actor: &str, role: &str) -> LinkEvent {
    LinkEvent {
        epoch,
        message: identity(actor, role),
    }
}

#[test]
fn command_admission_checks_generation_and_monotonic_age() {
    let command = LinkCommand::new(2, SessionCommand::ResumeTrading);
    let now = command.queued_at;
    assert!(command.admitted(2, now));
    assert!(command.admitted(2, now + COMMAND_MAX_AGE));
    assert!(!command.admitted(2, now + COMMAND_MAX_AGE + Duration::from_nanos(1)));
    assert!(!command.admitted(2, now - Duration::from_nanos(1)));
    assert!(!command.admitted(0, now));
    assert!(!command.admitted(1, now));
    assert!(!command.admitted(3, now));
    assert!(!LinkCommand::new(0, SessionCommand::ResumeTrading).admitted(0, Instant::now()));
}

#[test]
fn missed_disconnect_clears_confirmations_and_ignores_old_messages() {
    let (tx, mut rx) = mpsc::channel(EVENT_CAPACITY);
    let (status_tx, status) = watch::channel(ConnectionStatus::Connected);
    let (epoch_tx, epoch) = watch::channel(1);
    let mut state = OperatorState::default();
    let mut rendered = 0;
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert!(state.can_command());
    assert_eq!(rendered, 1);
    state.pending = Some(OperatorAction::ResumeTrading);
    state.param_edits.insert("x".into(), "9".into());
    state.manual_order_symbol = "BTCUSDT".into();
    state
        .risk_limit_edits
        .insert("max_order_quantity".into(), "1".into());
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    // Watch coalesces this entire transition between two UI frames.
    epoch_tx.send_replace(0);
    status_tx.send_replace(ConnectionStatus::Reconnecting);
    epoch_tx.send_replace(2);
    status_tx.send_replace(ConnectionStatus::Connected);
    tx.try_send(event(2, "new", "viewer")).ok().unwrap();
    tx.try_send(event(1, "stale", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert_eq!(rendered, 2);
    assert_eq!(state.status.as_ref().unwrap().actor, "new");
    assert!(!state.can_command());
    assert!(state.pending.is_none());
    assert!(state.param_edits.is_empty());
    assert!(state.manual_order_symbol.is_empty());
    assert!(state.risk_limit_edits.is_empty());
}

#[test]
fn disconnected_or_closed_watch_refuses_queued_identity() {
    let (tx, mut rx) = mpsc::channel(EVENT_CAPACITY);
    let (status_tx, status) = watch::channel(ConnectionStatus::Connected);
    let (epoch_tx, epoch) = watch::channel(1);
    let mut state = OperatorState::default();
    let mut rendered = 0;
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert!(state.can_command());
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    epoch_tx.send_replace(0);
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert_eq!(rendered, 0);
    assert!(state.status.is_none());
    assert!(!state.connected());
    epoch_tx.send_replace(2);
    tx.try_send(event(2, "new", "operator")).ok().unwrap();
    drop(epoch_tx);
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert_eq!(rendered, 0);
    assert!(!state.can_command());
    assert!(state.status.is_none());
    drop(status_tx);
}

#[test]
fn reconnect_without_current_identity_cannot_command() {
    let (tx, mut rx) = mpsc::channel(EVENT_CAPACITY);
    let (_status_tx, status) = watch::channel(ConnectionStatus::Connected);
    let (epoch_tx, epoch) = watch::channel(1);
    let mut state = OperatorState::default();
    let mut rendered = 0;
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert!(state.can_command());
    epoch_tx.send_replace(2);
    tx.try_send(event(1, "old", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert_eq!(rendered, 2);
    assert!(state.connected());
    assert!(!state.can_command());
    assert!(state.status.is_none());
    tx.try_send(event(2, "fresh", "operator")).ok().unwrap();
    pump_current(&mut state, &mut rx, &status, &epoch, &mut rendered);
    assert!(state.can_command());
}

#[tokio::test]
async fn delayed_handshake_and_stale_render_cannot_send_on_replacement_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = oneshot::channel();
    let (allow_tx, allow_rx) = oneshot::channel();
    let (close_tx, close_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        let mut first = accept_async(first).await.unwrap();
        close_rx.await.unwrap();
        first.close(None).await.unwrap();
        drop(first);
        let (second, _) = listener.accept().await.unwrap();
        accepted_tx.send(()).unwrap();
        allow_rx.await.unwrap();
        let mut second = accept_async(second).await.unwrap();
        second
            .send(Message::Text(
                serde_json::to_string(&identity("new", "operator"))
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
        let received = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(frame) = second.next().await {
                if let Message::Text(text) = frame.unwrap() {
                    return text.to_string();
                }
            }
            panic!("replacement socket ended before fresh command");
        })
        .await
        .unwrap();
        assert_eq!(received, command_frame(SessionCommand::Pause));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), second.next())
                .await
                .is_err()
        );
    });
    let (event_tx, mut events) = mpsc::channel(EVENT_CAPACITY);
    let (status_tx, status) = watch::channel(ConnectionStatus::default());
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (epoch_tx, mut epoch) = watch::channel(0);
    let client = tokio::spawn(run(
        OperatorClientConfig {
            url: format!("ws://{address}/session/ws"),
            token: None,
        },
        event_tx,
        status_tx,
        command_rx,
        epoch_tx,
    ));
    let first = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let value = *epoch.borrow_and_update();
            if value != 0 {
                break value;
            }
            epoch.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    close_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), accepted_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*epoch.borrow(), 0);
    // Explicitly queue after TCP accept but before the WS handshake.
    commands
        .try_send(LinkCommand::new(0, SessionCommand::ResumeTrading))
        .ok()
        .unwrap();
    commands
        .try_send(LinkCommand::new(first, SessionCommand::ResumeTrading))
        .ok()
        .unwrap();
    allow_tx.send(()).unwrap();
    let fresh = tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(fresh.epoch > first);
    // Stale frame can even enqueue after the new handshake; still rejected.
    commands
        .try_send(LinkCommand::new(first, SessionCommand::ResumeTrading))
        .ok()
        .unwrap();
    let mut state = OperatorState::default();
    let mut rendered = 0;
    // This test consumed the first frame directly, so prove its tag before applying.
    pump_current(&mut state, &mut events, &status, &epoch, &mut rendered);
    assert_eq!(rendered, fresh.epoch);
    state.apply(fresh.message);
    assert!(state.can_command());
    commands
        .try_send(LinkCommand::new(rendered, SessionCommand::Pause))
        .ok()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    client.abort();
}

#[tokio::test]
async fn observation_backpressure_resets_generation_instead_of_skipping() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (send_tx, send_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        send_rx.await.unwrap();
        let text = serde_json::to_string(&identity("a", "operator")).unwrap();
        for _ in 0..=EVENT_CAPACITY {
            if socket
                .send(Message::Text(text.clone().into()))
                .await
                .is_err()
            {
                break;
            }
        }
        // Keep the listener alive during verification of reset.
        tokio::time::sleep(Duration::from_secs(3)).await;
    });
    let (event_tx, mut events) = mpsc::channel(EVENT_CAPACITY);
    let (status_tx, status) = watch::channel(ConnectionStatus::default());
    let (_commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (epoch_tx, mut epoch) = watch::channel(0);
    let client = tokio::spawn(run(
        OperatorClientConfig {
            url: format!("ws://{address}/session/ws"),
            token: None,
        },
        event_tx,
        status_tx,
        command_rx,
        epoch_tx,
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while *epoch.borrow_and_update() == 0 {
            epoch.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    send_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while *epoch.borrow_and_update() != 0 {
            epoch.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(events.len(), EVENT_CAPACITY);
    let mut state = OperatorState::default();
    let mut rendered = 0;
    pump_current(&mut state, &mut events, &status, &epoch, &mut rendered);
    assert!(!state.can_command());
    assert!(state.status.is_none());
    assert!(events.is_empty());
    server.abort();
    client.abort();
}
