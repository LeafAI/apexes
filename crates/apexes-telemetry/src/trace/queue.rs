//! Queue admission is distinct from attempted collector delivery.
//! Each admitted record carries its abandonment accounting until dequeue.
use super::Record;
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use tokio::sync::mpsc;

#[derive(Debug, Default)]
pub(super) struct QueueMetrics {
    admitted: AtomicU64,
    full: AtomicU64,
    closed: AtomicU64,
    abandoned: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct QueueCounts {
    pub admitted: u64,
    pub full: u64,
    pub closed: u64,
    pub abandoned: u64,
}

impl QueueMetrics {
    pub(super) fn counts(&self) -> QueueCounts {
        QueueCounts {
            admitted: self.admitted.load(Relaxed),
            full: self.full.load(Relaxed),
            closed: self.closed.load(Relaxed),
            abandoned: self.abandoned.load(Relaxed),
        }
    }
}

impl QueueCounts {
    /// Legacy dropped counter counts enqueue failures, not abandonment.
    pub(super) fn dropped(self) -> u64 {
        self.full.wrapping_add(self.closed)
    }
}

#[derive(Clone)]
pub(super) struct TraceSender {
    channel: mpsc::Sender<QueuedRecord>,
    metrics: Arc<QueueMetrics>,
    close_gate: Arc<RwLock<()>>,
}

pub(super) fn channel(capacity: usize) -> (TraceSender, TraceReceiver) {
    let (channel, receiver) = mpsc::channel(capacity);
    let close_gate = Arc::new(RwLock::new(()));
    let sender = TraceSender {
        channel,
        metrics: Arc::new(QueueMetrics::default()),
        close_gate: Arc::clone(&close_gate),
    };
    (
        sender,
        TraceReceiver {
            channel: Some(receiver),
            close_gate,
        },
    )
}

impl TraceSender {
    pub(super) fn counts(&self) -> QueueCounts {
        self.metrics.counts()
    }

    pub(super) fn queued(&self) -> usize {
        if self.channel.is_closed() {
            0
        } else {
            self.channel.max_capacity() - self.channel.capacity()
        }
    }

    #[cfg(test)]
    pub(super) fn is_closed(&self) -> bool {
        self.channel.is_closed()
    }

    pub(super) fn send(&self, record: Record) {
        // Shared, nonblocking admission guard. The sole writer is receiver
        // destruction. No producer waits for teardown or another producer.
        // Hold it through permit.send so receiver drop cannot drain before
        // a reserved message is published.
        let Ok(_admission) = self.close_gate.try_read() else {
            self.metrics.closed.fetch_add(1, Relaxed);
            return;
        };
        match self.channel.try_reserve() {
            Ok(permit) => {
                self.metrics.admitted.fetch_add(1, Relaxed);
                permit.send(QueuedRecord {
                    record: Some(record),
                    metrics: Arc::clone(&self.metrics),
                });
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.full.fetch_add(1, Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.closed.fetch_add(1, Relaxed);
            }
        }
    }
}

pub(super) struct TraceReceiver {
    channel: Option<mpsc::Receiver<QueuedRecord>>,
    close_gate: Arc<RwLock<()>>,
}

impl TraceReceiver {
    pub(super) async fn recv(&mut self) -> Option<QueuedRecord> {
        self.channel.as_mut().expect("live receiver").recv().await
    }

    pub(super) fn try_recv(&mut self) -> Result<QueuedRecord, mpsc::error::TryRecvError> {
        self.channel.as_mut().expect("live receiver").try_recv()
    }
}

impl Drop for TraceReceiver {
    fn drop(&mut self) {
        // Wait only for synchronous reservations already being published.
        // New producers never block on this write guard.
        let _close = self.close_gate.write().unwrap_or_else(|e| e.into_inner());
        drop(self.channel.take());
    }
}

pub(super) struct QueuedRecord {
    record: Option<Record>,
    metrics: Arc<QueueMetrics>,
}

impl QueuedRecord {
    /// Called by the worker before handing ownership to the batch guard.
    /// No await is allowed between this transfer and batch accounting.
    pub(super) fn into_record(mut self) -> Record {
        self.record
            .take()
            .expect("queued record consumed exactly once")
    }
}

impl Drop for QueuedRecord {
    fn drop(&mut self) {
        if self.record.is_some() {
            self.metrics.abandoned.fetch_add(1, Relaxed);
        }
    }
}
