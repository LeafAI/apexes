//! Native V7 runtime scheduling. Only the sealed owned run consumes the
//! resulting intent; all network submission and reconciliation remain in
//! the existing dispatcher. No credentials or fallback route here.
use std::path::{Path, PathBuf};

use apexes_core::MarketEvent;
use apexes_core::UsdmEnvironment;
use apexes_gateway_binance::futures_demo_account::dispatch::DemoDispatchSession;
use apexes_market_data::futures_demo_history::{BAR_MS, DemoMarkHistory, DemoMarkHistoryReader};
use apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence;
use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
use chrono::Utc;

use crate::{
    futures_demo_lifecycle::{DemoLifecycleError, DemoStrategyLifecycle},
    futures_demo_market::DemoMarketObservation,
    futures_demo_momentum::{PricePoint, PublicPriceFrame},
    futures_demo_v7_checkpoint::SelectedCheckpoint,
};

pub(crate) struct NativeV7;
impl Strategy for NativeV7 {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext<'_>) -> Vec<OrderIntent> {
        Vec::new()
    }
}

#[derive(Default)]
pub(crate) struct FrameCollector {
    trade: Option<PricePoint>,
    mark: Option<PricePoint>,
    bid: Option<PricePoint>,
    ask: Option<PricePoint>,
}
impl FrameCollector {
    fn accept(&mut self, observation: &DemoMarketObservation) {
        if !observation.is_fresh() {
            return;
        }
        let observed_ms = observation.observed_ms();
        let point = |price, event_ms| PricePoint {
            price,
            event_ms,
            observed_ms,
        };
        match observation.event() {
            MarketEvent::Trade(t) => {
                self.trade = Some(point(t.price, t.timestamp.timestamp_millis()))
            }
            MarketEvent::MarkPrice(m) => {
                self.mark = Some(point(m.mark_price, m.timestamp.timestamp_millis()))
            }
            MarketEvent::Tick(t) => {
                self.bid = Some(point(t.bid_price, t.timestamp.timestamp_millis()));
                self.ask = Some(point(t.ask_price, t.timestamp.timestamp_millis()));
            }
            _ => {}
        }
    }
    fn frame(&self, now: i64, boundary: i64, observed: i64) -> Option<PublicPriceFrame> {
        let frame = PublicPriceFrame {
            trade: self.trade?,
            mark: self.mark?,
            bid: self.bid?,
            ask: self.ask?,
            decision_ms: now,
        };
        frame.valid_at(boundary, observed).then_some(frame)
    }
}

const WINDOW_MS: i64 = 30_000;
const GRACE_MS: i64 = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Schedule {
    Wait,
    Prepare(i64),
    Evaluate(i64),
    Missed,
}

fn schedule(now: i64, prior: Option<i64>, prepared: Option<i64>) -> Schedule {
    let boundary = now / BAR_MS * BAR_MS;
    if now <= 0 || prior.is_some_and(|p| p > boundary) {
        return Schedule::Missed;
    }
    if prior == Some(boundary) {
        return Schedule::Wait;
    }
    if prior.is_some_and(|p| p.checked_add(BAR_MS) != Some(boundary)) {
        return Schedule::Missed;
    }
    let elapsed = now - boundary;
    if elapsed < GRACE_MS {
        return Schedule::Wait;
    }
    if elapsed > WINDOW_MS {
        return if prior.is_none() {
            Schedule::Wait
        } else {
            Schedule::Missed
        };
    }
    if prepared == Some(boundary) {
        Schedule::Evaluate(boundary)
    } else {
        Schedule::Prepare(boundary)
    }
}

/// The directory is explicit, empty, private and not a symlink. The
/// original owner marker prevents two runtime instances from sharing it.
pub fn admit_checkpoint_directory(dir: &Path) -> Result<(), DemoLifecycleError> {
    let meta = std::fs::symlink_metadata(dir).map_err(|_| DemoLifecycleError::Evidence)?;
    if !meta.is_dir()
        || std::fs::read_dir(dir)
            .map_err(|_| DemoLifecycleError::Evidence)?
            .next()
            .is_some()
    {
        return Err(DemoLifecycleError::Evidence);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(DemoLifecycleError::Evidence);
        }
    }
    #[cfg(not(unix))]
    return Err(DemoLifecycleError::Evidence);
    #[cfg(unix)]
    Ok(())
}

pub(crate) struct V7Runtime {
    directory: PathBuf,
    reader: DemoMarkHistoryReader,
    history: DemoMarkHistory,
    collector: FrameCollector,
    previous: Option<SelectedCheckpoint>,
    prepared: Option<(i64, RecoveryEvidence)>,
}

impl V7Runtime {
    pub(crate) async fn new(
        environment: UsdmEnvironment,
        symbol: &str,
        directory: PathBuf,
    ) -> Result<Self, DemoLifecycleError> {
        admit_checkpoint_directory(&directory)?;
        let reader = DemoMarkHistoryReader::new_for_environment_and_symbol(environment, symbol)
            .map_err(|_| DemoLifecycleError::Market)?;
        let history = reader
            .bootstrap()
            .await
            .map_err(|_| DemoLifecycleError::Market)?;
        if !history.has_momentum_warmup() {
            return Err(DemoLifecycleError::Market);
        }
        Ok(Self {
            directory,
            reader,
            history,
            collector: FrameCollector::default(),
            previous: None,
            prepared: None,
        })
    }

    pub(crate) async fn resume(
        environment: UsdmEnvironment,
        symbol: &str,
        directory: PathBuf,
        previous: SelectedCheckpoint,
        evidence: &RecoveryEvidence,
    ) -> Result<Self, DemoLifecycleError> {
        previous
            .record()
            .verify_reconciled_resume(evidence, Utc::now().timestamp_millis())
            .map_err(|_| DemoLifecycleError::Evidence)?;
        let reader = DemoMarkHistoryReader::new_for_environment_and_symbol(environment, symbol)
            .map_err(|_| DemoLifecycleError::Market)?;
        let history = reader
            .bootstrap()
            .await
            .map_err(|_| DemoLifecycleError::Market)?;
        let boundary = previous.record().boundary_ms();
        if !history.has_momentum_warmup()
            || history.end_exclusive_ms() < boundary
            || history.end_exclusive_ms() > boundary.saturating_add(BAR_MS)
        {
            return Err(DemoLifecycleError::Market);
        }
        previous
            .record()
            .verify_reconciled_resume(evidence, Utc::now().timestamp_millis())
            .map_err(|_| DemoLifecycleError::Evidence)?;
        Ok(Self {
            directory,
            reader,
            history,
            collector: FrameCollector::default(),
            previous: Some(previous),
            prepared: None,
        })
    }

    pub(crate) fn accept(&mut self, observation: &DemoMarketObservation) {
        self.collector.accept(observation);
    }
    pub(crate) fn invalidate_account(&mut self) {
        self.prepared = None;
        self.collector = FrameCollector::default();
    }

    pub(crate) async fn step<S: Strategy + 'static>(
        &mut self,
        session: &mut DemoDispatchSession,
        lifecycle: &mut DemoStrategyLifecycle<S>,
    ) -> Result<Option<OrderIntent>, DemoLifecycleError> {
        let now = Utc::now().timestamp_millis();
        let prior = self.previous.as_ref().map(|p| p.record().boundary_ms());
        let prepared = self.prepared.as_ref().map(|p| p.0);
        let action = schedule(now, prior, prepared);
        match action {
            Schedule::Wait => Ok(None),
            Schedule::Missed => Err(DemoLifecycleError::Market),
            Schedule::Prepare(boundary) => {
                if self.history.end_exclusive_ms() < boundary {
                    self.reader
                        .advance(&mut self.history)
                        .await
                        .map_err(|_| DemoLifecycleError::Market)?;
                }
                if self.history.end_exclusive_ms() != boundary {
                    return Err(DemoLifecycleError::Market);
                }
                session
                    .refresh_v7_quiescent_account()
                    .await
                    .map_err(|_| DemoLifecycleError::Account)?;
                let evidence = session
                    .v7_runtime_evidence()
                    .await
                    .map_err(|_| DemoLifecycleError::Account)?;
                if Utc::now().timestamp_millis().saturating_sub(boundary) > WINDOW_MS {
                    return Err(DemoLifecycleError::Market);
                }
                self.prepared = Some((boundary, evidence));
                self.collector = FrameCollector::default();
                Ok(None)
            }
            Schedule::Evaluate(boundary) => {
                let Some(frame) =
                    self.collector
                        .frame(now, boundary, self.history.observed_at_ms())
                else {
                    return Ok(None);
                };
                let evidence = &self
                    .prepared
                    .as_ref()
                    .ok_or(DemoLifecycleError::Evidence)?
                    .1;
                let selected = lifecycle
                    .checkpoint_v7_runtime(
                        session,
                        &self.history,
                        frame,
                        &self.directory,
                        self.previous.as_ref(),
                        evidence,
                    )
                    .map_err(|_| DemoLifecycleError::Evidence)?;
                let intent = selected
                    .record()
                    .runtime_intent(session.position_quantity())
                    .map_err(|_| DemoLifecycleError::Decision)?;
                // A durable checkpoint precedes every intent, and no
                // later event can reissue a proposal for this boundary.
                self.previous = Some(selected);
                self.prepared = None;
                if let Some(intent) = &intent {
                    lifecycle.begin_attempt(intent.clone())?;
                }
                Ok(intent)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const B: i64 = 1_800_000_000_000 / BAR_MS * BAR_MS;
    #[test]
    fn one_boundary_only_and_no_retroactive_decisions() {
        assert_eq!(schedule(B + 1999, None, None), Schedule::Wait);
        assert_eq!(schedule(B + 2000, None, None), Schedule::Prepare(B));
        assert_eq!(schedule(B + 5000, None, Some(B)), Schedule::Evaluate(B));
        assert_eq!(schedule(B + 5000, Some(B), None), Schedule::Wait);
        assert_eq!(
            schedule(B + BAR_MS + 30001, Some(B), None),
            Schedule::Missed
        );
        assert_eq!(
            schedule(B + 2 * BAR_MS + 3000, Some(B), None),
            Schedule::Missed
        );
        assert_eq!(schedule(B + 30001, None, None), Schedule::Wait);
        assert_eq!(schedule(B - 1, Some(B), None), Schedule::Missed);
    }
    #[tokio::test]
    #[ignore = "requires public Binance USD-M Demo REST access"]
    async fn public_v7_history_qualification() {
        let reader = DemoMarkHistoryReader::new().unwrap();
        let history = reader
            .bootstrap()
            .await
            .expect("public demo completed mark history");
        println!(
            "public V7 history: boundary={}, observed={}, contiguous={}, missing={}, warmup={}",
            history.end_exclusive_ms(),
            history.observed_at_ms(),
            history.contiguous_tail_bars(),
            history.missing_bars(),
            history.has_momentum_warmup()
        );
        assert!(
            history.has_momentum_warmup(),
            "native V7 requires a complete contiguous mark history warmup"
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_empty_private_checkpoint_directory_is_admitted() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(admit_checkpoint_directory(dir.path()).is_ok());
        std::fs::write(dir.path().join("previous"), b"evidence").unwrap();
        assert!(admit_checkpoint_directory(dir.path()).is_err());
    }
}
