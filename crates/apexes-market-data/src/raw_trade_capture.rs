//! Explicit, bounded individual Spot trade capture. No trading provider
//! mutation, credentials, reconnect, or claim of exchange completeness.
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::time::Duration;

pub mod set;

const MAX_FRAME_BYTES: usize = 4096;
const MAX_ROWS: usize = 8194;
const MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    #[serde(rename = "e")]
    kind: String,
    #[serde(rename = "E")]
    event: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "t")]
    id: u64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "m")]
    _buyer_maker: bool,
    #[serde(rename = "M", default)]
    _ignore: Option<bool>,
    #[serde(rename = "b", default)]
    _buyer: Option<u64>,
    #[serde(rename = "a", default)]
    _seller: Option<u64>,
}

fn positive(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && Decimal::from_str_exact(s).is_ok_and(|d| d > Decimal::ZERO)
}

/// One contiguous attempt for one explicitly selected interval. Retain the
/// last trade at/before the start and first trade strictly after the end.
/// Any gap, duplicate, invalid payload or limit violation poisons the attempt.
struct Interval {
    symbol: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    previous: Option<(u64, i64)>,
    last_received: Option<DateTime<Utc>>,
    rows: Vec<String>,
    bytes: usize,
    seen: usize,
    complete: bool,
}

impl Interval {
    fn new(symbol: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Self, String> {
        if symbol.is_empty()
            || symbol.len() > 32
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || end <= start
            || end - start > chrono::TimeDelta::minutes(5)
        {
            return Err("invalid raw trade capture scope".into());
        }
        Ok(Self {
            symbol: symbol.into(),
            start,
            end,
            previous: None,
            last_received: None,
            rows: vec![],
            bytes: 2,
            seen: 0,
            complete: false,
        })
    }

    fn push(&mut self, raw: &str, received: DateTime<Utc>) -> Result<bool, String> {
        if self.complete || raw.len() > MAX_FRAME_BYTES || self.seen >= MAX_ROWS {
            return Err("raw trade capture limit or terminal state".into());
        }
        if self.last_received.is_some_and(|last| received < last) {
            return Err("raw trade receipt clock regressed".into());
        }
        self.seen += 1;
        let h: Header =
            serde_json::from_str(raw).map_err(|_| "invalid individual Spot trade frame")?;
        let at = DateTime::<Utc>::from_timestamp_millis(h.time).ok_or("invalid trade timestamp")?;
        let event =
            DateTime::<Utc>::from_timestamp_millis(h.event).ok_or("invalid event timestamp")?;
        if h.kind != "trade" || h.symbol != self.symbol {
            return Err("raw trade identity mismatch".into());
        }
        if h.time < 0 || !positive(&h.price) || !positive(&h.quantity) {
            return Err("raw trade value invalid".into());
        }
        if event < at {
            return Err(format!(
                "raw trade event before trade: event={event} trade={at}"
            ));
        }
        if event > received {
            return Err(format!(
                "raw trade event after receipt: event={event} received={received}"
            ));
        }
        if let Some((id, time)) = self.previous
            && (id.checked_add(1) != Some(h.id) || h.time < time)
        {
            return Err("noncontiguous raw trade IDs or timestamps".into());
        }
        self.previous = Some((h.id, h.time));
        self.last_received = Some(received);
        if at <= self.start {
            self.rows.clear();
            self.bytes = 2;
        } else if self.rows.is_empty() {
            return Err("missing opening trade bracket".into());
        }
        self.bytes = self
            .bytes
            .checked_add(raw.len() + usize::from(!self.rows.is_empty()))
            .ok_or("raw byte overflow")?;
        if self.bytes > MAX_BYTES || self.rows.len() >= MAX_ROWS {
            return Err("raw trade artifact exceeds bounds".into());
        }
        self.rows.push(raw.to_owned());
        self.complete = at > self.end;
        Ok(self.complete)
    }

    fn finish(self) -> Result<Vec<u8>, String> {
        if !self.complete || self.rows.len() < 2 {
            return Err("missing closing trade bracket".into());
        }
        Ok(format!("[{}]", self.rows.join(",")).into_bytes())
    }
}

/// Connect to the selected public Spot stream once. No reconnect is allowed:
/// interrupted attempts cannot produce a qualified interval artifact.
/// Start and end are selected before capture; the start must be in the future.
pub async fn capture_interval(
    network: apexes_core::binance_network::BinanceNetwork,
    symbol: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    max_wait: Duration,
) -> Result<Vec<u8>, String> {
    let interval = Interval::new(symbol, start, end)?;
    let now = Utc::now();
    if start <= now
        || max_wait.is_zero()
        || max_wait > Duration::from_secs(600)
        || (end - now).to_std().map_err(|_| "invalid interval time")? >= max_wait
    {
        return Err("capture must start before selected interval with bounded closing wait".into());
    }
    let url = format!(
        "{}/{}@trade",
        network.spot_public_capture_ws(),
        symbol.to_ascii_lowercase()
    );
    capture_connection(interval, &url, max_wait).await
}

// Endpoint injection stays private; production callers can only choose the
// centralized exchange network. Tests use a controlled loopback server.
async fn capture_connection(
    mut interval: Interval,
    url: &str,
    max_wait: Duration,
) -> Result<Vec<u8>, String> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        connect_async_with_config,
        tungstenite::{Message, protocol::WebSocketConfig},
    };
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    tokio::time::timeout(max_wait, async {
        let (mut socket, _) = connect_async_with_config(url, Some(config), false)
            .await
            .map_err(|_| "raw trade connection failed")?;
        if Utc::now() >= interval.start {
            return Err("connection established after opening boundary".into());
        }
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(raw))) => {
                    if interval.push(&raw, Utc::now())? {
                        return interval.finish();
                    }
                }
                Some(Ok(Message::Ping(payload))) => socket
                    .send(Message::Pong(payload))
                    .await
                    .map_err(|_| "raw trade pong failed")?,
                Some(Ok(Message::Pong(_))) => (),
                _ => return Err("raw trade connection interrupted".into()),
            }
        }
    })
    .await
    .map_err(|_| "raw trade interval timed out".to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(ms).unwrap()
    }
    fn frame(id: u64, ms: i64) -> String {
        format!(
            r#"{{"e":"trade","E":{ms},"s":"BTCUSDT","t":{id},"p":"1.123456789","q":"0.01","T":{ms},"m":false}}"#
        )
    }
    #[test]
    fn retains_exact_adjacent_frames_including_both_boundaries() {
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        for (id, ms) in [(8, 80), (9, 100), (10, 101), (11, 200)] {
            assert!(!capture.push(&frame(id, ms), at(300)).unwrap());
        }
        assert!(capture.push(&frame(12, 201), at(300)).unwrap());
        let expected = format!(
            "[{},{},{},{}]",
            frame(9, 100),
            frame(10, 101),
            frame(11, 200),
            frame(12, 201)
        );
        assert_eq!(capture.finish().unwrap(), expected.into_bytes());
    }
    #[test]
    fn quiet_interval_requires_two_adjacent_brackets() {
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        assert!(!capture.push(&frame(9, 99), at(300)).unwrap());
        assert!(capture.push(&frame(10, 201), at(300)).unwrap());
        assert_eq!(
            capture.finish().unwrap(),
            format!("[{},{}]", frame(9, 99), frame(10, 201)).into_bytes()
        );
    }
    #[test]
    fn gaps_missing_brackets_and_future_messages_refuse() {
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        assert!(capture.push(&frame(10, 101), at(300)).is_err());
        for (id, ms) in [(11, 101), (9, 101), (10, 98), (10, 301)] {
            let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
            capture.push(&frame(9, 99), at(300)).unwrap();
            assert!(capture.push(&frame(id, ms), at(300)).is_err());
        }
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        capture.push(&frame(9, 99), at(300)).unwrap();
        assert!(capture.finish().is_err());
        assert!(Interval::new("BTCUSDT/other", at(100), at(200)).is_err());
    }

    #[tokio::test]
    async fn loopback_retains_exact_frames_and_answers_ping() {
        use futures::{SinkExt, StreamExt};
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let start = Utc::now() + chrono::TimeDelta::milliseconds(500);
        let end = start + chrono::TimeDelta::milliseconds(20);
        let before = frame(1, Utc::now().timestamp_millis());
        let after = frame(2, end.timestamp_millis() + 1);
        let expected = format!("[{before},{after}]").into_bytes();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            ws.send(Message::Text(before.into())).await.unwrap();
            ws.send(Message::Ping(vec![7, 8].into())).await.unwrap();
            let pong = tokio::time::timeout(Duration::from_secs(1), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(pong, Message::Pong(vec![7, 8].into()));
            while Utc::now().timestamp_millis() <= end.timestamp_millis() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            ws.send(Message::Text(after.into())).await.unwrap();
        });
        let captured = capture_connection(
            Interval::new("BTCUSDT", start, end).unwrap(),
            &url,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(captured, expected);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn loopback_disconnect_refuses_partial_capture() {
        use futures::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let start = Utc::now() + chrono::TimeDelta::seconds(1);
        let end = start + chrono::TimeDelta::milliseconds(100);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            ws.send(Message::Text(
                frame(1, Utc::now().timestamp_millis()).into(),
            ))
            .await
            .unwrap();
            ws.close(None).await.unwrap();
        });
        let result = capture_connection(
            Interval::new("BTCUSDT", start, end).unwrap(),
            &url,
            Duration::from_secs(3),
        )
        .await;
        assert!(result.is_err());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn loopback_timeout_and_unexpected_binary_refuse() {
        use futures::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};
        for binary in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let start = Utc::now() + chrono::TimeDelta::seconds(2);
            let end = start + chrono::TimeDelta::milliseconds(20);
            let server = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(tcp).await.unwrap();
                ws.send(Message::Text(
                    frame(1, Utc::now().timestamp_millis()).into(),
                ))
                .await
                .unwrap();
                if binary {
                    ws.send(Message::Binary(vec![1, 2].into())).await.unwrap();
                } else {
                    std::future::pending::<()>().await;
                }
            });
            let result = capture_connection(
                Interval::new("BTCUSDT", start, end).unwrap(),
                &url,
                Duration::from_millis(500),
            )
            .await;
            assert_eq!(
                result.unwrap_err(),
                if binary {
                    "raw trade connection interrupted"
                } else {
                    "raw trade interval timed out"
                }
            );
            server.abort();
            let _ = server.await;
        }
    }

    #[test]
    fn refuses_regressing_receipt_clock_and_oversized_frames() {
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        capture.push(&frame(1, 100), at(150)).unwrap();
        assert_eq!(
            capture.push(&frame(2, 101), at(149)).unwrap_err(),
            "raw trade receipt clock regressed"
        );
        let mut capture = Interval::new("BTCUSDT", at(100), at(200)).unwrap();
        assert!(
            capture
                .push(&" ".repeat(MAX_FRAME_BYTES + 1), at(150))
                .is_err()
        );
    }
}
