//! Real HTTP polling across local transport-generation changes.
use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};

struct Server {
    listener: TcpListener,
}

impl Server {
    async fn new() -> Self {
        Self {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        }
    }

    fn url(&self) -> String {
        format!("ws://{}/session/ws", self.listener.local_addr().unwrap())
    }

    async fn accept(&self) -> TcpStream {
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), self.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let mut byte = [0; 1];
            assert_eq!(socket.read(&mut byte).await.unwrap(), 1);
            bytes.push(byte[0]);
            assert!(bytes.len() < 16384);
        }
        assert!(bytes.starts_with(b"GET /metrics HTTP/1.1"));
        socket
    }

    async fn no_request(&self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), self.listener.accept())
                .await
                .is_err()
        );
    }
}

fn counters(total: u64) -> String {
    format!(
        "apexes_orders_submitted_total{} {total}\napexes_fills_total {total}\n",
        r#"{result="accepted"}"#
    )
}

async fn respond(mut socket: TcpStream, status: &str, body: &str) {
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

async fn wait_for(
    rx: &mut watch::Receiver<EpochMetrics>,
    predicate: impl Fn(&EpochMetrics) -> bool,
) -> EpochMetrics {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = rx.borrow_and_update().clone();
            if predicate(&value) {
                return value;
            }
            rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

fn start(
    server: &Server,
    initial: u64,
) -> (
    watch::Sender<u64>,
    watch::Receiver<EpochMetrics>,
    tokio::task::JoinHandle<()>,
) {
    let (epoch, selected) = watch::channel(initial);
    let (sender, receiver) = watch::channel(EpochMetrics::default());
    let task = tokio::spawn(run_epoch_metrics_poller(
        server.url(),
        None,
        selected,
        sender,
    ));
    (epoch, receiver, task)
}

#[tokio::test]
async fn zero_epoch_never_scrapes_and_first_connected_sample_has_no_rate() {
    let server = Server::new().await;
    let (epoch, mut rx, task) = start(&server, 0);
    server.no_request().await;
    epoch.send_replace(1);
    respond(server.accept().await, "200 OK", &counters(100)).await;
    let value = wait_for(&mut rx, |v| v.epoch == 1 && v.state.last_success.is_some()).await;
    assert_eq!(value.state.last_success.unwrap().orders_per_second, None);
    drop(rx);
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn reconnect_discards_baseline_even_when_new_counters_are_higher() {
    let server = Server::new().await;
    let (epoch, mut rx, task) = start(&server, 1);
    respond(server.accept().await, "200 OK", &counters(100)).await;
    wait_for(&mut rx, |v| v.state.last_success.is_some()).await;
    respond(server.accept().await, "200 OK", &counters(104)).await;
    let old = wait_for(&mut rx, |v| {
        v.state
            .last_success
            .as_ref()
            .is_some_and(|s| s.orders_per_second.is_some())
    })
    .await;
    epoch.send_replace(2);
    assert!(old.for_epoch(2).last_success.is_none());
    respond(server.accept().await, "200 OK", &counters(10000)).await;
    let fresh = wait_for(&mut rx, |v| v.epoch == 2 && v.state.last_success.is_some()).await;
    assert_eq!(fresh.state.last_success.unwrap().orders_per_second, None);
    respond(server.accept().await, "200 OK", &counters(10001)).await;
    let next = wait_for(&mut rx, |v| {
        v.epoch == 2
            && v.state
                .last_success
                .as_ref()
                .is_some_and(|s| s.orders_per_second.is_some())
    })
    .await;
    assert!(next.state.last_success.unwrap().orders_per_second.unwrap() < 10.0);
    drop(rx);
    task.await.unwrap();
}

#[tokio::test]
async fn disconnect_cancels_in_flight_scrape_and_drops_retained_sample() {
    let server = Server::new().await;
    let (epoch, mut rx, task) = start(&server, 5);
    respond(server.accept().await, "200 OK", &counters(50)).await;
    let retained = wait_for(&mut rx, |v| v.state.last_success.is_some()).await;
    let mut pending = server.accept().await;
    epoch.send_replace(0);
    let reset = wait_for(&mut rx, |v| v.epoch == 0).await;
    assert!(reset.state.last_success.is_none());
    assert!(retained.for_epoch(0).last_success.is_none());
    let mut byte = [0; 1];
    let eof = tokio::time::timeout(Duration::from_secs(2), pending.read(&mut byte))
        .await
        .unwrap();
    assert!(matches!(eof, Ok(0) | Err(_)));
    server.no_request().await;
    drop(rx);
    task.await.unwrap();
}

#[tokio::test]
async fn direct_generation_change_cancels_partial_body_before_new_sample() {
    let server = Server::new().await;
    let (epoch, mut rx, task) = start(&server, 7);
    let mut pending = server.accept().await;
    pending
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\napexes_fills_total 9")
        .await
        .unwrap();
    epoch.send_replace(8);
    respond(server.accept().await, "200 OK", &counters(80)).await;
    let value = wait_for(&mut rx, |v| v.epoch == 8 && v.state.last_success.is_some()).await;
    assert!(value.state.last_error.is_none());
    assert_eq!(value.state.last_success.unwrap().fills_per_second, None);
    drop(pending);
    drop(rx);
    task.await.unwrap();
}

#[tokio::test]
async fn old_authorization_failure_is_not_carried_into_new_generation() {
    let server = Server::new().await;
    let (epoch, mut rx, task) = start(&server, 3);
    respond(server.accept().await, "401 Unauthorized", "").await;
    let old = wait_for(&mut rx, |v| {
        v.state.last_error == Some(MetricsError::Unauthorized)
    })
    .await;
    epoch.send_replace(4);
    assert!(old.for_epoch(4).last_error.is_none());
    respond(server.accept().await, "200 OK", &counters(20)).await;
    let value = wait_for(&mut rx, |v| v.epoch == 4 && v.state.last_success.is_some()).await;
    assert!(value.state.last_error.is_none());
    assert_eq!(value.state.last_success.unwrap().orders_per_second, None);
    drop(rx);
    task.await.unwrap();
}

#[tokio::test]
async fn epoch_sender_closure_terminates_worker_even_during_read() {
    let server = Server::new().await;
    let (epoch, _rx, task) = start(&server, 1);
    let _pending = server.accept().await;
    drop(epoch);
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn consumer_closure_terminates_worker_while_disconnected() {
    let server = Server::new().await;
    let (_epoch, rx, task) = start(&server, 0);
    server.no_request().await;
    drop(rx);
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn exact_display_epoch_admission_refuses_old_success_and_error() {
    let now = Instant::now();
    let sample = snapshot(parse_prometheus(&counters(20)).unwrap(), None, now);
    let retained = EpochMetrics {
        epoch: 4,
        state: MetricsState {
            last_success: Some(sample),
            last_error: Some(MetricsError::Unauthorized),
        },
    };
    for epoch in [0, 3, 5] {
        let state = retained.for_epoch(epoch);
        assert!(state.last_success.is_none());
        assert!(state.last_error.is_none());
        assert_eq!(state.freshness(now), MetricsFreshness::Waiting);
    }
    let same = retained.for_epoch(4);
    assert!(same.last_success.is_some());
    assert_eq!(same.last_error, Some(MetricsError::Unauthorized));
}
