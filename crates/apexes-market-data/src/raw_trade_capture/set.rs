//! Concurrent bounded capture for one explicitly selected symbol set.
use super::{Interval, MAX_BYTES, MAX_ROWS, capture_interval};
use apexes_core::binance_network::BinanceNetwork;
use chrono::{DateTime, Utc};
use futures::future::try_join_all;
use std::{collections::BTreeSet, future::Future, sync::Mutex, time::Duration};

/// Limit simultaneous connections and worst-case in-memory data.
pub const MAX_SYMBOLS: usize = 8;

#[derive(Debug)]
pub struct SymbolCapture {
    pub symbol: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub wire: Vec<u8>,
}

fn validate_scope(
    symbols: &[String],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<(), String> {
    if symbols.is_empty() || symbols.len() > MAX_SYMBOLS {
        return Err("raw trade symbol set exceeds bounds".into());
    }
    let mut seen = BTreeSet::new();
    for symbol in symbols {
        Interval::new(symbol, start, end)?;
        if !seen.insert(symbol) {
            return Err("duplicate raw trade symbol".into());
        }
    }
    Ok(())
}

async fn acquire<F, Fut>(
    symbols: &[String],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    wait: Duration,
    capture: F,
) -> Result<Vec<SymbolCapture>, String>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, String>>,
{
    validate_scope(symbols, start, end)?;
    let now = Utc::now();
    if start <= now
        || wait.is_zero()
        || wait > Duration::from_secs(600)
        || (end - now).to_std().map_err(|_| "invalid interval")? >= wait
    {
        return Err("invalid common acquisition deadline".into());
    }
    let capacity = Mutex::new((0usize, 0usize));
    let tasks = symbols.iter().map(|symbol| async {
        let started_at = Utc::now();
        let wire = capture(symbol.clone()).await?;
        let finished_at = Utc::now();
        if !valid_capture_clock(started_at, start, end, finished_at)
            || wire.is_empty()
            || wire.len() > MAX_BYTES
        {
            return Err("invalid symbol capture result".to_string());
        }
        {
            let mut total = capacity.lock().map_err(|_| "capture capacity poisoned")?;
            *total = extend_capacity(*total, &wire)?;
        }
        Ok(SymbolCapture {
            symbol: symbol.clone(),
            started_at,
            finished_at,
            wire,
        })
    });
    // Futures are owned by the set, not spawned: failure or cancellation
    // drops all unfinished connection attempts. No partial success result.
    let results = tokio::time::timeout(wait, try_join_all(tasks))
        .await
        .map_err(|_| "raw trade set timed out".to_string())??;
    Ok(results)
}

// Match the completion receipt's wall-clock bounds independently of the
// monotonic transport timeout. A wall-clock jump must not publish a set
// which the recovery reader would refuse.
fn valid_capture_clock(
    started_at: DateTime<Utc>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    finished_at: DateTime<Utc>,
) -> bool {
    started_at < start
        && start < end
        && end < finished_at
        && finished_at - started_at <= chrono::TimeDelta::seconds(600)
}

// The normalized recovery source supports at most 8192 interior trades;
// both exact sequence brackets are additional for each selected symbol.
fn extend_capacity(
    (bytes, interior): (usize, usize),
    wire: &[u8],
) -> Result<(usize, usize), String> {
    let bytes = bytes
        .checked_add(wire.len())
        .ok_or("raw trade set byte overflow")?;
    if bytes > MAX_BYTES {
        return Err("aggregate raw trade bytes exceed limit".into());
    }
    let remaining = (MAX_ROWS - 2)
        .checked_sub(interior)
        .ok_or("aggregate interior raw trades exceed limit")?;
    let count = count_bounded_rows(wire, remaining + 2)?
        .checked_sub(2)
        .ok_or("missing captured brackets")?;
    let interior = interior
        .checked_add(count)
        .ok_or("raw trade set row overflow")?;
    Ok((bytes, interior))
}

// Count array entries without materializing an intermediate collection or
// scanning a potentially huge suffix once the remaining capacity is exceeded.
fn count_bounded_rows(wire: &[u8], limit: usize) -> Result<usize, String> {
    use serde::de::{Deserializer, Error, IgnoredAny, SeqAccess, Visitor};
    struct Count<'a> {
        limit: usize,
        exceeded: &'a mut bool,
    }
    impl<'de> Visitor<'de> for Count<'_> {
        type Value = usize;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a bounded captured trade array")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<usize, A::Error> {
            let mut count = 0;
            while seq.next_element::<IgnoredAny>()?.is_some() {
                if count == self.limit {
                    *self.exceeded = true;
                    return Err(A::Error::custom("captured trade row budget exceeded"));
                }
                count += 1;
            }
            Ok(count)
        }
    }
    let mut exceeded = false;
    let mut decoder = serde_json::Deserializer::from_slice(wire);
    let count = decoder
        .deserialize_seq(Count {
            limit,
            exceeded: &mut exceeded,
        })
        .map_err(|_| {
            if exceeded {
                "aggregate interior raw trades exceed limit"
            } else {
                "invalid captured trade array"
            }
        })?;
    decoder.end().map_err(|_| "invalid captured trade array")?;
    Ok(count)
}

/// Start independent connections concurrently with a common future interval
/// and deadline. Every symbol must qualify before any result is returned.
/// Up to eight individual 8 MiB buffers. Completed captures reserve aggregate
/// capacity immediately; overflow cancels unfinished captures.
pub async fn capture_set(
    network: BinanceNetwork,
    symbols: &[String],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    wait: Duration,
) -> Result<Vec<SymbolCapture>, String> {
    acquire(symbols, start, end, wait, |symbol| async move {
        capture_interval(network, &symbol, start, end, wait).await
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn validate_returned_capacity(results: &[SymbolCapture]) -> Result<(usize, usize), String> {
        results.iter().try_fold((0, 0), |capacity, result| {
            extend_capacity(capacity, &result.wire)
        })
    }
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn capture_clock_matches_completion_receipt_bounds() {
        let at = |s| DateTime::<Utc>::from_timestamp(s, 0).unwrap();
        assert!(valid_capture_clock(at(0), at(1), at(2), at(600)));
        assert!(!valid_capture_clock(at(0), at(1), at(2), at(601)));
        assert!(!valid_capture_clock(at(1), at(1), at(2), at(3)));
        assert!(!valid_capture_clock(at(0), at(1), at(2), at(2)));
    }

    #[test]
    fn aggregate_interior_capacity_excludes_each_pair_of_brackets() {
        let now = Utc::now();
        let make = |interior: usize| SymbolCapture {
            symbol: "BTCUSDT".into(),
            started_at: now,
            finished_at: now,
            wire: format!("[{}null]", "null,".repeat(interior + 1)).into_bytes(),
        };
        assert!(validate_returned_capacity(&[make(4096), make(4096)]).is_ok());
        assert!(validate_returned_capacity(&[make(4096), make(4097)]).is_err());
        assert!(validate_returned_capacity(&[make(0), make(8192)]).is_ok());
        let mut broken = make(0);
        broken.wire = b"[]".to_vec();
        assert!(validate_returned_capacity(&[broken]).is_err());
    }

    #[test]
    fn bounded_row_counter_refuses_overflow_without_parsing_suffix() {
        assert_eq!(count_bounded_rows(b"[null,null]", 2).unwrap(), 2);
        assert_eq!(
            count_bounded_rows(b"[null,null,null, invalid suffix", 2).unwrap_err(),
            "aggregate interior raw trades exceed limit"
        );
        assert_eq!(
            count_bounded_rows(b"[null,null] trailing", 2).unwrap_err(),
            "invalid captured trade array"
        );
        assert!(count_bounded_rows(b"{}", 2).is_err());
        assert!(count_bounded_rows(b"[null,", 2).is_err());
    }

    #[tokio::test]
    async fn starts_every_symbol_before_waiting_for_completion() {
        let start = Utc::now() + chrono::TimeDelta::milliseconds(100);
        let end = start + chrono::TimeDelta::milliseconds(20);
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let result = acquire(&symbols, start, end, Duration::from_secs(2), |_| {
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                while Utc::now() <= end {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Ok(b"[{},{}]".to_vec())
            }
        })
        .await
        .unwrap();
        assert_eq!(
            result.iter().map(|r| r.symbol.clone()).collect::<Vec<_>>(),
            symbols
        );
    }

    #[tokio::test]
    async fn rejects_bad_scope_before_acquisition_and_cancels_on_failure() {
        let start = Utc::now() + chrono::TimeDelta::seconds(1);
        let end = start + chrono::TimeDelta::seconds(1);
        let calls = AtomicUsize::new(0);
        for symbols in [
            vec![],
            vec!["BTCUSDT".into(); 2],
            vec!["BTC/USDT".into()],
            vec!["BTCUSDT".into(); MAX_SYMBOLS + 1],
        ] {
            assert!(
                acquire(&symbols, start, end, Duration::from_secs(3), |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async { Ok(vec![]) }
                })
                .await
                .is_err()
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        struct DropMarker(Arc<AtomicUsize>);
        impl Drop for DropMarker {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicUsize::new(0));
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
        let result = acquire(&symbols, start, end, Duration::from_secs(3), |symbol| {
            let marker = DropMarker(dropped.clone());
            async move {
                let _marker = marker;
                if symbol == "BTCUSDT" {
                    std::future::pending::<()>().await;
                }
                Err("simulated failure".into())
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(dropped.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn aggregate_overflow_cancels_stalled_symbol_before_deadline() {
        struct DropMarker(Arc<AtomicUsize>);
        impl Drop for DropMarker {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let start = Utc::now() + chrono::TimeDelta::milliseconds(100);
        let end = start + chrono::TimeDelta::milliseconds(20);
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into(), "SOLUSDT".into()];
        let dropped = Arc::new(AtomicUsize::new(0));
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            acquire(&symbols, start, end, Duration::from_secs(10), |symbol| {
                let marker = DropMarker(dropped.clone());
                async move {
                    let _marker = marker;
                    if symbol == "SOLUSDT" {
                        std::future::pending::<()>().await;
                    }
                    while Utc::now() <= end {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let interior = if symbol == "BTCUSDT" { 4096 } else { 4097 };
                    Ok(format!("[{}null]", "null,".repeat(interior + 1)).into_bytes())
                }
            }),
        )
        .await
        .expect("capacity refusal must precede stalled connection deadline");
        assert_eq!(
            result.unwrap_err(),
            "aggregate interior raw trades exceed limit"
        );
        assert_eq!(dropped.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn completed_byte_capacity_accepts_exact_limit_and_refuses_one_more() {
        let mut wire = b"[null,null]".to_vec();
        wire.resize(MAX_BYTES / 2, b' ');
        let first = extend_capacity((0, 0), &wire).unwrap();
        assert_eq!(extend_capacity(first, &wire).unwrap(), (MAX_BYTES, 0));
        wire.push(b' ');
        assert_eq!(
            extend_capacity(first, &wire).unwrap_err(),
            "aggregate raw trade bytes exceed limit"
        );
    }

    #[tokio::test]
    async fn completed_byte_overflow_cancels_pending_capture() {
        let start = Utc::now() + chrono::TimeDelta::milliseconds(100);
        let end = start + chrono::TimeDelta::milliseconds(20);
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into(), "SOLUSDT".into()];
        let cancelled = Arc::new(AtomicUsize::new(0));
        struct PendingMarker(Arc<AtomicUsize>);
        impl Drop for PendingMarker {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            acquire(&symbols, start, end, Duration::from_secs(10), |symbol| {
                let cancelled = cancelled.clone();
                async move {
                    if symbol == "SOLUSDT" {
                        let _marker = PendingMarker(cancelled);
                        std::future::pending::<()>().await;
                    }
                    while Utc::now() <= end {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let mut wire = b"[null,null]".to_vec();
                    wire.resize(MAX_BYTES / 2 + 1, b' ');
                    Ok(wire)
                }
            }),
        )
        .await
        .expect("byte refusal must precede stalled deadline");
        assert_eq!(
            result.unwrap_err(),
            "aggregate raw trade bytes exceed limit"
        );
        assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn completion_order_preserves_selected_symbol_order_at_exact_row_capacity() {
        let start = Utc::now() + chrono::TimeDelta::milliseconds(100);
        let end = start + chrono::TimeDelta::milliseconds(20);
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
        let completed = Arc::new(tokio::sync::Notify::new());
        let results = acquire(&symbols, start, end, Duration::from_secs(3), |symbol| {
            let completed = completed.clone();
            async move {
                while Utc::now() <= end {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                if symbol == "BTCUSDT" {
                    completed.notified().await;
                } else {
                    completed.notify_one();
                }
                Ok(format!("[{}null]", "null,".repeat(4097)).into_bytes())
            }
        })
        .await
        .unwrap();
        assert_eq!(
            results.iter().map(|r| &r.symbol).collect::<Vec<_>>(),
            symbols.iter().collect::<Vec<_>>()
        );
        assert_eq!(
            validate_returned_capacity(&results).unwrap().1,
            MAX_ROWS - 2
        );
    }

    #[test]
    fn public_set_capture_future_remains_send() {
        fn require_send<T: Send>(_: T) {}
        let start = Utc::now() + chrono::TimeDelta::seconds(1);
        let symbols = vec!["BTCUSDT".into()];
        require_send(capture_set(
            BinanceNetwork::Testnet,
            &symbols,
            start,
            start + chrono::TimeDelta::seconds(1),
            Duration::from_secs(5),
        ));
    }

    #[tokio::test]
    #[ignore = "requires public Binance Spot testnet WebSocket connectivity; no account access"]
    async fn public_testnet_retains_complete_two_symbol_interval() {
        use sha2::{Digest, Sha256};
        let symbols = vec!["BTCUSDT".into(), "ETHUSDT".into()];
        let start = Utc::now() + chrono::TimeDelta::seconds(8);
        let end = start + chrono::TimeDelta::seconds(2);
        let results = capture_set(
            BinanceNetwork::Testnet,
            &symbols,
            start,
            end,
            Duration::from_secs(25),
        )
        .await
        .expect("public testnet capture must complete without reconnect or missing brackets");
        assert_eq!(results.len(), symbols.len());
        for (result, symbol) in results.iter().zip(&symbols) {
            assert_eq!(&result.symbol, symbol);
            assert!(result.started_at < start && result.finished_at > end);
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&result.wire).unwrap();
            assert!(rows.len() >= 2);
            assert!(
                rows.iter()
                    .all(|row| row["s"].as_str() == Some(symbol.as_str()))
            );
            assert!(rows[0]["T"].as_i64().unwrap() <= start.timestamp_millis());
            assert!(rows.last().unwrap()["T"].as_i64().unwrap() > end.timestamp_millis());
            assert!(
                rows.windows(2)
                    .all(|w| w[0]["t"].as_u64().unwrap().checked_add(1) == w[1]["t"].as_u64())
            );
            eprintln!(
                "testnet {symbol} start={start} end={end} rows={} bytes={} sha256={:x}",
                rows.len(),
                result.wire.len(),
                Sha256::digest(&result.wire)
            );
        }
    }
}
