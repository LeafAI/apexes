//! Feature 1.1.2: bounded, exclusively owned Unix-local batch journal.
//! Acknowledgment commits events and their recovery anchor together.
use crate::{
    FinalizedV3EventBatch, V3TradeConfig,
    finalized_trades::{SwapProtocol, validate_trade_config},
};
use apexes_core::{ChainBlockHeader, MarketEvent, Venue};
use apexes_storage::FinalizedDexBatchRecord;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub(crate) const MAX_BYTES: u64 = 8 * 1024 * 1024;
pub(crate) const MAX_BATCHES: usize = 1024;
const COMMITTED: &str = "journal.json";
const STAGING: &str = ".journal.tmp";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    protocol: SwapProtocol,
    config: V3TradeConfig,
    initial: ChainBlockHeader,
    batches: Vec<FinalizedV3EventBatch>,
}

/// Exact archive identity: protocol, pool/token configuration, and initial anchor.
/// The v1 key format is shared by the writer and reader and must not change.
pub fn finalized_dex_source_id(
    protocol: SwapProtocol,
    config: &V3TradeConfig,
    initial: &ChainBlockHeader,
) -> Result<String, String> {
    validate_trade_config(config, protocol)?;
    encode_source_id(protocol, config, initial)
}

fn encode_source_id(
    protocol: SwapProtocol,
    config: &V3TradeConfig,
    initial: &ChainBlockHeader,
) -> Result<String, String> {
    serde_json::to_string(&("apexes-finalized-dex-v1", protocol, config, initial))
        .map_err(|_| "encode DEX archive identity".into())
}

pub(crate) fn decode_archive_prefix(
    source_id: &str,
    records: Vec<FinalizedDexBatchRecord>,
) -> Result<Vec<FinalizedV3EventBatch>, String> {
    let (version, protocol, config, initial): (
        String,
        SwapProtocol,
        V3TradeConfig,
        ChainBlockHeader,
    ) = serde_json::from_str(source_id).map_err(|_| "invalid DEX archive source")?;
    if version != "apexes-finalized-dex-v1"
        || finalized_dex_source_id(protocol, &config, &initial)? != source_id
    {
        return Err("invalid DEX archive source identity".into());
    }
    if records.len() > MAX_BATCHES {
        return Err("DEX archive prefix exceeds batch bound".into());
    }
    let mut bytes = 0usize;
    let mut batches = Vec::with_capacity(records.len());
    for (index, record) in records.into_iter().enumerate() {
        bytes = bytes
            .checked_add(record.batch_json.len())
            .ok_or("DEX archive size overflow")?;
        if record.source_id != source_id
            || record.batch_index != index as u64
            || bytes as u64 > MAX_BYTES
        {
            return Err("invalid DEX archive prefix identity or size".into());
        }
        let batch: FinalizedV3EventBatch = serde_json::from_str(&record.batch_json)
            .map_err(|_| "invalid DEX archive batch JSON")?;
        if serde_json::to_string(&batch).map_err(|_| "encode DEX archive batch")?
            != record.batch_json
        {
            return Err("noncanonical DEX archive payload".into());
        }
        batches.push(batch);
    }
    let snapshot = Snapshot {
        version: 1,
        protocol,
        config,
        initial,
        batches,
    };
    snapshot.validate()?;
    Ok(snapshot.batches)
}

impl Snapshot {
    fn anchor(&self) -> &ChainBlockHeader {
        self.batches
            .last()
            .map_or(&self.initial, FinalizedV3EventBatch::next_anchor)
    }

    fn validate(&self) -> Result<(), String> {
        if self.version != 1 || self.batches.len() > MAX_BATCHES {
            return Err("unsupported journal version or capacity exceeded".into());
        }
        let mut previous = &self.initial;
        let mut ids = HashSet::new();
        for batch in &self.batches {
            if &batch.anchor != previous
                || batch.headers.is_empty()
                || batch.headers.len() > 8
                || batch.events.len() > 4096
            {
                return Err("invalid journal batch range".into());
            }
            for header in &batch.headers {
                if previous.block_number.checked_add(1) != Some(header.block_number)
                    || header.parent_hash != previous.block_hash
                {
                    return Err("journal header discontinuity".into());
                }
                previous = header;
            }
            if batch.finalized_tip.block_number < previous.block_number
                || (batch.finalized_tip.block_number == previous.block_number
                    && &batch.finalized_tip != previous)
            {
                return Err("journal range exceeds finalized tip".into());
            }
            for event in &batch.events {
                let MarketEvent::Trade(trade) = event else {
                    return Err("non-trade journal event".into());
                };
                let id = trade
                    .trade_id
                    .as_deref()
                    .ok_or("missing journal trade ID")?;
                if !valid_id(id)
                    || !ids.insert(id)
                    || trade.symbol != self.config.symbol
                    || trade.venue != Venue::EthereumMainnet
                    || trade.side.is_none()
                    || trade.price <= rust_decimal::Decimal::ZERO
                    || trade.quantity <= rust_decimal::Decimal::ZERO
                    || !batch
                        .headers
                        .iter()
                        .any(|header| header.timestamp == trade.timestamp)
                {
                    return Err("invalid or duplicate journal trade".into());
                }
            }
        }
        Ok(())
    }
}

fn valid_id(id: &str) -> bool {
    let Some((hash, index)) = id
        .strip_prefix("eth:1:0x")
        .and_then(|tail| tail.split_once(':'))
    else {
        return false;
    };
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && index.parse::<u64>().is_ok_and(|n| n.to_string() == index)
}

fn load(directory: &Path) -> Result<Option<Snapshot>, String> {
    let file = match File::open(directory.join(COMMITTED)) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("open journal: {e}")),
    };
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("read journal: {e}"))?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("journal capacity exceeded".into());
    }
    let snapshot: Snapshot =
        serde_json::from_slice(&bytes).map_err(|e| format!("decode journal: {e}"))?;
    snapshot.validate()?;
    Ok(Some(snapshot))
}

fn sync_directory(directory: &Path) -> Result<(), String> {
    File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("sync journal directory: {e}"))
}

fn discard_staging(directory: &Path) -> Result<(), String> {
    match fs::remove_file(directory.join(STAGING)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("remove uncommitted staging file: {e}")),
    }
}

fn persist(directory: &Path, snapshot: &Snapshot) -> Result<(), String> {
    snapshot.validate()?;
    let bytes = serde_json::to_vec(snapshot).map_err(|e| format!("encode journal: {e}"))?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err("journal capacity exceeded".into());
    }
    let staging = directory.join(STAGING);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&staging)
        .map_err(|e| format!("create journal staging file: {e}"))?;
    let result = file.write_all(&bytes).and_then(|()| file.sync_all());
    drop(file);
    result.map_err(|e| format!("write journal staging file: {e}"))?;
    fs::rename(staging, directory.join(COMMITTED)).map_err(|e| format!("publish journal: {e}"))?;
    sync_directory(directory)
}

/// Local filesystem journal for a single poller identity. The caller must
/// exclusively own its directory for the entire lifetime of the handle.
/// No downstream exactly-once side effects or multiwriter safety are implied.
pub struct FinalizedTradeJournal {
    directory: PathBuf,
    snapshot: Snapshot,
}

impl FinalizedTradeJournal {
    pub(crate) fn open(
        directory: &Path,
        protocol: SwapProtocol,
        config: &V3TradeConfig,
        initial: ChainBlockHeader,
    ) -> Result<Self, String> {
        if !cfg!(unix) || !directory.is_dir() {
            return Err("journal requires an existing exclusive Unix directory".into());
        }
        let directory =
            fs::canonicalize(directory).map_err(|e| format!("resolve journal directory: {e}"))?;
        let existing = load(&directory)?;
        let needs_init = existing.is_none();
        let snapshot = existing.unwrap_or_else(|| Snapshot {
            version: 1,
            protocol,
            config: config.clone(),
            initial: initial.clone(),
            batches: Vec::new(),
        });
        if snapshot.protocol != protocol
            || &snapshot.config != config
            || snapshot.initial != initial
        {
            return Err("journal source or initial anchor mismatch".into());
        }
        discard_staging(&directory)?;
        if needs_init {
            persist(&directory, &snapshot)?;
        }
        sync_directory(&directory)?;
        Ok(Self {
            directory,
            snapshot,
        })
    }

    pub fn anchor(&self) -> &ChainBlockHeader {
        self.snapshot.anchor()
    }

    pub fn batches(&self) -> &[FinalizedV3EventBatch] {
        &self.snapshot.batches
    }

    /// Prepare exact records from the verified committed snapshot, at most
    /// 16 per call. The offset is a caller-owned export hint, not a receipt.
    pub fn archive_records(
        &mut self,
        start: usize,
        max_batches: u8,
    ) -> Result<Vec<FinalizedDexBatchRecord>, String> {
        if !(1..=16).contains(&max_batches) {
            return Err("invalid DEX archive batch budget".into());
        }
        self.recover()?;
        if start > self.snapshot.batches.len() {
            return Err("DEX archive offset exceeds committed journal".into());
        }
        // Include the initial anchor and exact source configuration, not a
        // caller-chosen run name, so reopening preserves archive identity.
        let source_id = encode_source_id(
            self.snapshot.protocol,
            &self.snapshot.config,
            &self.snapshot.initial,
        )?;
        self.snapshot
            .batches
            .iter()
            .enumerate()
            .skip(start)
            .take(usize::from(max_batches))
            .map(|(index, batch)| {
                Ok(FinalizedDexBatchRecord {
                    source_id: source_id.clone(),
                    batch_index: u64::try_from(index).map_err(|_| "DEX archive index overflow")?,
                    batch_json: serde_json::to_string(batch)
                        .map_err(|_| "encode DEX archive batch")?,
                })
            })
            .collect()
    }

    pub(crate) fn check_source(
        &self,
        protocol: SwapProtocol,
        config: &V3TradeConfig,
    ) -> Result<(), String> {
        if self.snapshot.protocol != protocol || &self.snapshot.config != config {
            return Err("journal source mismatch".into());
        }
        Ok(())
    }

    fn read_current(&self) -> Result<Snapshot, String> {
        let current = load(&self.directory)?.ok_or("committed journal missing")?;
        if current.protocol != self.snapshot.protocol
            || current.config != self.snapshot.config
            || current.initial != self.snapshot.initial
            || !current.batches.starts_with(&self.snapshot.batches)
        {
            return Err("committed journal changed unexpectedly".into());
        }
        Ok(current)
    }

    pub(crate) fn recover(&mut self) -> Result<(), String> {
        let current = self.read_current()?;
        sync_directory(&self.directory)?;
        self.snapshot = current;
        Ok(())
    }

    pub(crate) fn accept(&mut self, batch: &FinalizedV3EventBatch) -> Result<(), String> {
        let mut current = self.read_current()?;
        if let Some(old) = current
            .batches
            .iter()
            .find(|old| old.anchor == batch.anchor)
        {
            if old.headers != batch.headers || old.events != batch.events {
                return Err("conflicting journal replay".into());
            }
            sync_directory(&self.directory)?;
        } else {
            if &batch.anchor != current.anchor() {
                return Err("journal anchor mismatch".into());
            }
            current.batches.push(batch.clone());
            discard_staging(&self.directory)?;
            persist(&self.directory, &current)?;
        }
        self.snapshot = current;
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{V3BaseToken, V3Token};
    use apexes_core::{Side, TradeEvent};
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestDirectory(PathBuf);
    impl TestDirectory {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "apexes-dex-journal-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn config() -> V3TradeConfig {
        let token = |n: u8| V3Token {
            address: format!("0x{n:040x}"),
            decimals: 18,
        };
        V3TradeConfig {
            symbol: "BASE-QUOTE".into(),
            pool_address: format!("0x{:040x}", 3),
            base: token(1),
            quote: token(2),
            base_token: V3BaseToken::Token0,
        }
    }

    fn header(n: u64) -> ChainBlockHeader {
        ChainBlockHeader {
            block_number: n,
            block_hash: format!("0x{n:064x}"),
            parent_hash: format!("0x{:064x}", n - 1),
            timestamp: DateTime::<Utc>::from_timestamp(i64::try_from(n).unwrap(), 0).unwrap(),
        }
    }

    fn batch(n: u64) -> FinalizedV3EventBatch {
        FinalizedV3EventBatch {
            anchor: header(n),
            finalized_tip: header(n + 1),
            headers: vec![header(n + 1)],
            events: vec![],
        }
    }

    fn trade(n: u64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: config().symbol,
            venue: Venue::EthereumMainnet,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: Some(Side::Buy),
            trade_id: Some(format!("eth:1:0x{:064x}:0", 42)),
            timestamp: header(n).timestamp,
        })
    }

    fn open(dir: &TestDirectory) -> FinalizedTradeJournal {
        FinalizedTradeJournal::open(&dir.0, SwapProtocol::V2, &config(), header(1)).unwrap()
    }

    #[test]
    fn archive_records_bind_source_and_preserve_exact_payload_on_restart() {
        let dir = TestDirectory::new();
        let mut journal = open(&dir);
        let mut first = batch(1);
        let mut exact = trade(2);
        if let MarketEvent::Trade(event) = &mut exact {
            event.quantity = Decimal::new(123456789012345678, 18);
        }
        first.events.push(exact);
        journal.accept(&first).unwrap();
        journal.accept(&batch(2)).unwrap();
        let records = journal.archive_records(0, 16).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].source_id, records[1].source_id);
        assert_eq!(records[0].batch_index, 0);
        assert_eq!(records[1].batch_index, 1);
        assert_eq!(
            serde_json::from_str::<FinalizedV3EventBatch>(&records[0].batch_json).unwrap(),
            first
        );
        assert_eq!(
            serde_json::from_str::<FinalizedV3EventBatch>(&records[1].batch_json).unwrap(),
            batch(2)
        );
        assert!(journal.archive_records(0, 0).is_err());
        assert!(journal.archive_records(3, 1).is_err());
        assert!(journal.archive_records(2, 1).unwrap().is_empty());
        drop(journal);
        let mut reopened = open(&dir);
        assert_eq!(reopened.archive_records(0, 16).unwrap(), records);
        assert_eq!(reopened.archive_records(1, 1).unwrap(), records[1..]);
        let other = TestDirectory::new();
        let mut v3 =
            FinalizedTradeJournal::open(&other.0, SwapProtocol::V3, &config(), header(1)).unwrap();
        v3.accept(&first).unwrap();
        assert_ne!(
            v3.archive_records(0, 1).unwrap()[0].source_id,
            records[0].source_id
        );
    }

    #[test]
    fn archived_prefix_rejects_gaps_conflicts_and_duplicate_ids() {
        let dir = TestDirectory::new();
        let mut journal = open(&dir);
        let mut first = batch(1);
        first.events.push(trade(2));
        journal.accept(&first).unwrap();
        let second = batch(2);
        journal.accept(&second).unwrap();
        let records = journal.archive_records(0, 16).unwrap();
        let source = finalized_dex_source_id(SwapProtocol::V2, &config(), &header(1)).unwrap();
        assert_eq!(source, records[0].source_id);
        assert_ne!(
            source,
            finalized_dex_source_id(SwapProtocol::V3, &config(), &header(1)).unwrap()
        );
        assert_eq!(
            decode_archive_prefix(&source, records.clone()).unwrap(),
            vec![first, second.clone()]
        );
        assert!(decode_archive_prefix(&source, records[1..].to_vec()).is_err());
        let mut changed = records.clone();
        changed[1].source_id = "other".into();
        assert!(decode_archive_prefix(&source, changed).is_err());
        let mut changed = records.clone();
        changed[1].batch_json = serde_json::to_string(&batch(3)).unwrap();
        assert!(decode_archive_prefix(&source, changed).is_err());
        let mut changed = records.clone();
        let mut duplicate = second;
        duplicate.events.push(trade(3));
        changed[1].batch_json = serde_json::to_string(&duplicate).unwrap();
        assert!(decode_archive_prefix(&source, changed).is_err());
        let mut changed = records.clone();
        changed[0].batch_json.push(' ');
        assert!(decode_archive_prefix(&source, changed).is_err());
        assert!(decode_archive_prefix("invalid", records.clone()).is_err());
        assert!(decode_archive_prefix(&format!("{source} "), records).is_err());
    }

    #[test]
    fn restart_and_replay_preserve_single_batch_and_empty_block_anchor() {
        let dir = TestDirectory::new();
        let mut journal = open(&dir);
        let mut first = batch(1);
        first.events.push(trade(2));
        journal.accept(&first).unwrap();
        drop(journal);
        fs::write(dir.0.join(STAGING), b"interrupted write").unwrap();
        let mut journal = open(&dir);
        assert!(!dir.0.join(STAGING).exists());
        assert_eq!(journal.anchor(), &header(2));
        let mut replay = first.clone();
        replay.finalized_tip = header(10);
        journal.accept(&replay).unwrap();
        assert_eq!(journal.batches(), std::slice::from_ref(&first));
        replay.events.clear();
        assert!(journal.accept(&replay).is_err());
        journal.accept(&batch(2)).unwrap();
        drop(journal);
        let journal = open(&dir);
        assert_eq!(journal.anchor(), &header(3));
        assert_eq!(journal.batches(), &[first, batch(2)]);
        assert!(
            FinalizedTradeJournal::open(&dir.0, SwapProtocol::V3, &config(), header(1)).is_err()
        );
        assert!(
            FinalizedTradeJournal::open(&dir.0, SwapProtocol::V2, &config(), header(2)).is_err()
        );
    }

    #[test]
    fn invalid_duplicate_and_failed_write_do_not_acknowledge() {
        let dir = TestDirectory::new();
        let mut journal = open(&dir);
        let mut first = batch(1);
        first.events.push(trade(2));
        journal.accept(&first).unwrap();
        let committed = fs::read(dir.0.join(COMMITTED)).unwrap();
        let mut duplicate = batch(2);
        duplicate.events.push(trade(3));
        assert!(journal.accept(&duplicate).is_err());
        let mut invalid = batch(2);
        invalid.headers[0].parent_hash = header(1).block_hash;
        assert!(journal.accept(&invalid).is_err());
        fs::create_dir(dir.0.join(STAGING)).unwrap();
        assert!(journal.accept(&batch(2)).is_err());
        assert_eq!(journal.anchor(), &header(2));
        assert_eq!(fs::read(dir.0.join(COMMITTED)).unwrap(), committed);
        fs::remove_dir(dir.0.join(STAGING)).unwrap();
        journal.accept(&batch(2)).unwrap();
        assert_eq!(journal.anchor(), &header(3));
        drop(journal);
        fs::write(dir.0.join(COMMITTED), b"invalid JSON").unwrap();
        assert!(
            FinalizedTradeJournal::open(&dir.0, SwapProtocol::V2, &config(), header(1)).is_err()
        );
        assert_eq!(fs::read(dir.0.join(COMMITTED)).unwrap(), b"invalid JSON");
    }

    #[test]
    fn capacity_refuses_without_replacing_committed_history() {
        let dir = TestDirectory::new();
        let mut journal = open(&dir);
        let mut snapshot = journal.snapshot.clone();
        snapshot.batches = (1..=MAX_BATCHES as u64).map(batch).collect();
        persist(&dir.0, &snapshot).unwrap();
        journal.recover().unwrap();
        let committed = fs::read(dir.0.join(COMMITTED)).unwrap();
        assert!(journal.accept(&batch(MAX_BATCHES as u64 + 1)).is_err());
        assert_eq!(journal.anchor(), &header(MAX_BATCHES as u64 + 1));
        assert_eq!(fs::read(dir.0.join(COMMITTED)).unwrap(), committed);
    }
}
