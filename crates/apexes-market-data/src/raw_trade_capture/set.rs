//! Concurrent bounded capture for one explicitly selected symbol set.
use super::{Interval, MAX_BYTES, capture_interval};
use apexes_core::binance_network::BinanceNetwork;
use chrono::{DateTime, Utc};
use futures::future::try_join_all;
use std::{collections::BTreeSet, future::Future, time::Duration};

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
    let tasks = symbols.iter().map(|symbol| async {
        let started_at = Utc::now();
        let wire = capture(symbol.clone()).await?;
        let finished_at = Utc::now();
        if started_at >= start || finished_at <= end || wire.is_empty() || wire.len() > MAX_BYTES {
            return Err("invalid symbol capture result".to_string());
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
    let total = results
        .iter()
        .try_fold(0usize, |n, r| n.checked_add(r.wire.len()))
        .ok_or("raw trade set byte overflow")?;
    if total > MAX_BYTES {
        return Err("aggregate raw trade bytes exceed limit".into());
    }
    Ok(results)
}

/// Start independent connections concurrently with a common future interval
/// and deadline. Every symbol must qualify before any result is returned.
/// Up to eight individual 8 MiB buffers, with an 8 MiB returned set limit.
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
