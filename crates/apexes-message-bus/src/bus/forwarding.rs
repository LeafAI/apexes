//! Record how the local forwarding task terminated before closing its ring.
//! The upstream trait is infallible; a provider that reports None after a
//! remote fault cannot be distinguished from actual source exhaustion.
use apexes_core::MarketEvent;
use futures::{StreamExt, stream::BoxStream};
use tokio::sync::{broadcast, watch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Termination {
    Running,
    CleanEof,
    Interrupted,
}

/// Sole strong ring sender. This guard must exist before spawning the
/// forwarding future, including before that future is ever polled.
/// Drop publishes Interrupted before the ring sender is dropped.
pub(super) struct Forwarding {
    sender: broadcast::Sender<MarketEvent>,
    termination: watch::Sender<Termination>,
}

impl Forwarding {
    pub(super) fn new(
        sender: broadcast::Sender<MarketEvent>,
    ) -> (Self, watch::Receiver<Termination>) {
        let (termination, receiver) = watch::channel(Termination::Running);
        (
            Self {
                sender,
                termination,
            },
            receiver,
        )
    }

    pub(super) async fn run(self, mut stream: BoxStream<'static, MarketEvent>) {
        while let Some(event) = stream.next().await {
            // Keep the existing behavior if all subscribers temporarily leave.
            let _ = self.sender.send(event);
        }
        // A provider destructor can also fail. Do not publish clean EOF
        // until the exhausted stream has actually been destroyed.
        drop(stream);
        self.termination.send_replace(Termination::CleanEof);
        tracing::info!("MarketEventBus: upstream provider stream ended, forwarding task exiting");
    }
}

impl Drop for Forwarding {
    fn drop(&mut self) {
        let running = *self.termination.borrow() == Termination::Running;
        if running {
            self.termination.send_replace(Termination::Interrupted);
        }
        // Rust drops sender after this destructor, so observing ring EOF
        // cannot race ahead of the local terminal outcome.
    }
}
