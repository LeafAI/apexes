//! Keep the exact startup promotion lease alive and detect lost authority
//! independently of market activity. A monitor fault never reacquires,
//! resumes or initiates liquidation.
use apexes_oms::KillSwitch;
use apexes_strategy_registry::promotion::PromotionLease;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

const PROBE_INTERVAL: Duration = Duration::from_secs(1);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const AUTHORITY_TTL: Duration = Duration::from_secs(3);

#[async_trait::async_trait]
trait LeaseProbe: Send + 'static {
    async fn held(&mut self) -> bool;
}

#[async_trait::async_trait]
impl LeaseProbe for PromotionLease {
    async fn held(&mut self) -> bool {
        self.verify_held().await.is_ok()
    }
}

async fn check(lease: &mut impl LeaseProbe) -> Option<Instant> {
    // The deadline is anchored to probe start, never extended by a slow
    // response or scheduler delay. A timeout cancels the exact connection
    // probe; the lease object's loss latch prevents reuse.
    let started = Instant::now();
    match tokio::time::timeout(PROBE_TIMEOUT, lease.held()).await {
        Ok(true) if started.elapsed() < AUTHORITY_TTL => Some(started + AUTHORITY_TTL),
        _ => None,
    }
}

pub(crate) struct PromotionMonitor {
    task: JoinHandle<()>,
    gate: Arc<KillSwitch>,
}

impl PromotionMonitor {
    pub(crate) async fn start(
        lease: PromotionLease,
        gate: Arc<KillSwitch>,
    ) -> Result<Self, &'static str> {
        Self::start_probe(lease, gate).await
    }

    async fn start_probe(
        mut lease: impl LeaseProbe,
        gate: Arc<KillSwitch>,
    ) -> Result<Self, &'static str> {
        let Some(deadline) = check(&mut lease).await else {
            gate.lose_promotion_authority();
            return Err("startup promotion lease verification failed");
        };
        if !gate.require_promotion_authority(deadline) {
            gate.lose_promotion_authority();
            return Err("startup promotion authority unavailable");
        }
        let task_gate = gate.clone();
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(PROBE_INTERVAL).await;
                if !task_gate.promotion_authority_valid() {
                    break;
                }
                match check(&mut lease).await {
                    Some(deadline) if task_gate.refresh_promotion_authority(deadline) => {}
                    _ => break,
                }
            }
            task_gate.lose_promotion_authority();
            // Keep the original connection, even if its state is unknown,
            // until the session returns. Do not deliberately unlock a still
            // held lock while an old engine is handling cancellation.
            std::future::pending::<()>().await;
            drop(lease);
        });
        Ok(Self { task, gate })
    }
}

impl Drop for PromotionMonitor {
    fn drop(&mut self) {
        // The deadline also independently protects dispatch if a monitor
        // stops polling. Do not leave a fresh token behind on task teardown.
        self.gate.retire_promotion_authority();
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    enum Reply {
        Held,
        Lost,
        Stalled,
    }

    struct Fixture {
        answers: VecDeque<Reply>,
        calls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl LeaseProbe for Fixture {
        async fn held(&mut self) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match self.answers.pop_front().unwrap_or(Reply::Lost) {
                Reply::Held => true,
                Reply::Lost => false,
                Reply::Stalled => std::future::pending().await,
            }
        }
    }

    fn fixture(
        answers: impl IntoIterator<Item = Reply>,
    ) -> (Fixture, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        (
            Fixture {
                answers: answers.into_iter().collect(),
                calls: calls.clone(),
                drops: drops.clone(),
            },
            calls,
            drops,
        )
    }

    #[tokio::test]
    async fn startup_requires_positive_lease_probe() {
        let gate = Arc::new(KillSwitch::managed());
        let (lease, calls, drops) = fixture([Reply::Lost]);
        assert!(
            PromotionMonitor::start_probe(lease, gate.clone())
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        gate.begin_reconciliation();
        gate.startup_ready();
        assert!(gate.blocks_submissions());
        assert!(!gate.promotion_authority_valid());
    }

    #[tokio::test]
    async fn loss_while_idle_latches_halt_and_retains_lease_until_teardown() {
        let gate = Arc::new(KillSwitch::managed());
        let (lease, calls, drops) = fixture([Reply::Held, Reply::Lost, Reply::Held]);
        let monitor = PromotionMonitor::start_probe(lease, gate.clone())
            .await
            .unwrap();
        gate.begin_reconciliation();
        gate.startup_ready();
        assert!(!gate.blocks_submissions());
        tokio::time::timeout(Duration::from_secs(4), gate.wait_engaged())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(gate.blocks_submissions());
        assert!(!gate.promotion_authority_valid());
        assert!(!gate.flatten_requested());
        assert!(!gate.request_flatten());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(monitor);
        tokio::time::timeout(Duration::from_secs(2), async {
            while drops.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn stalled_probe_is_loss_not_a_fresh_observation() {
        let gate = Arc::new(KillSwitch::managed());
        let (lease, calls, _) = fixture([Reply::Held, Reply::Stalled]);
        let monitor = PromotionMonitor::start_probe(lease, gate.clone())
            .await
            .unwrap();
        gate.begin_reconciliation();
        gate.startup_ready();
        tokio::time::timeout(Duration::from_secs(4), gate.wait_engaged())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(gate.blocks_submissions());
        drop(monitor);
    }

    #[tokio::test]
    async fn successful_probe_renews_without_releasing_or_reacquiring() {
        let gate = Arc::new(KillSwitch::managed());
        let (lease, calls, drops) = fixture([Reply::Held, Reply::Held, Reply::Held, Reply::Held]);
        let monitor = PromotionMonitor::start_probe(lease, gate.clone())
            .await
            .unwrap();
        gate.begin_reconciliation();
        gate.startup_ready();
        tokio::time::timeout(Duration::from_secs(3), async {
            while calls.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!gate.blocks_submissions());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(monitor);
        assert!(gate.blocks_submissions());
    }
}
