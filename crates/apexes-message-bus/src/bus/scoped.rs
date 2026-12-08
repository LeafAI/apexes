//! Explicit scope and terminal gap reporting for evidence-bearing local consumers.
use super::forwarding::Termination;
use apexes_core::{ApexesError, Instrument, MarketEvent, Venue};
use futures::StreamExt;
use std::collections::{HashMap, HashSet};
use tokio::sync::{broadcast, watch};

const MAX_INSTRUMENTS: usize = 4096;
const MAX_SYMBOL_BYTES: usize = 128;

pub(super) fn connection_fault(reason: impl Into<String>) -> ApexesError {
    ApexesError::ConnectionFailed {
        reason: reason.into(),
        source_detail: None,
    }
}

/// The event wire shape carries venue and symbol, not asset class.
/// Refuse two instruments whose identity cannot be distinguished on it.
pub struct MarketEventScope {
    symbols: HashMap<Venue, HashSet<String>>,
}

impl MarketEventScope {
    pub fn new(instruments: &[Instrument]) -> Result<Self, ApexesError> {
        if instruments.is_empty() || instruments.len() > MAX_INSTRUMENTS {
            return Err(connection_fault(
                "strict market subscription scope outside bounds",
            ));
        }
        let mut symbols = HashMap::<Venue, HashSet<String>>::new();
        for instrument in instruments {
            let symbol = &instrument.symbol;
            if symbol.trim().is_empty()
                || symbol.len() > MAX_SYMBOL_BYTES
                || instrument.venue.market_type() != instrument.market_type
                || !symbols
                    .entry(instrument.venue)
                    .or_default()
                    .insert(symbol.clone())
            {
                return Err(connection_fault(
                    "invalid or ambiguous strict market subscription scope",
                ));
            }
        }
        Ok(Self { symbols })
    }

    pub fn admits(&self, event: &MarketEvent) -> bool {
        self.symbols
            .get(&event.venue())
            .is_some_and(|s| s.contains(event.symbol()))
    }
}

/// A receiver with an exact scope and sticky terminal fault. On the first
/// lag or foreign observation it drops the raw receiver and refuses all
/// future reads. Clean upstream EOF remains distinct from a known gap.
/// This is local admission, not durable replay or a source-completeness proof.
pub struct ScopedReceiver {
    receiver: Option<broadcast::Receiver<MarketEvent>>,
    scope: MarketEventScope,
    fault: Option<String>,
    termination: watch::Receiver<Termination>,
}

impl ScopedReceiver {
    #[cfg(test)]
    pub(super) fn new(receiver: broadcast::Receiver<MarketEvent>, scope: MarketEventScope) -> Self {
        // Raw-channel test fixtures explicitly designate sender closure
        // as clean. Production construction always receives the task outcome.
        Self::with_termination(receiver, scope, watch::channel(Termination::CleanEof).1)
    }

    pub(super) fn with_termination(
        receiver: broadcast::Receiver<MarketEvent>,
        scope: MarketEventScope,
        termination: watch::Receiver<Termination>,
    ) -> Self {
        Self {
            receiver: Some(receiver),
            scope,
            fault: None,
            termination,
        }
    }

    /// Pull-driven adapter: emit at most one terminal error, then EOF.
    /// No detached forwarding task or secondary queue is created.
    pub fn into_stream(self) -> impl futures::Stream<Item = Result<MarketEvent, ApexesError>> {
        futures::stream::unfold(Some(self), |receiver| async move {
            let mut receiver = receiver?;
            match receiver.recv().await {
                Ok(Some(event)) => Some((Ok(event), Some(receiver))),
                Ok(None) => None,
                Err(error) => Some((Err(error), None)),
            }
        })
        .fuse()
    }

    fn fail(&mut self, reason: String) -> ApexesError {
        self.receiver = None;
        self.fault = Some(reason.clone());
        connection_fault(reason)
    }

    /// Cancellation-safe while waiting for a raw event (e.g. in select!).
    pub async fn recv(&mut self) -> Result<Option<MarketEvent>, ApexesError> {
        if let Some(reason) = &self.fault {
            return Err(connection_fault(reason.clone()));
        }
        let Some(receiver) = &mut self.receiver else {
            return Ok(None);
        };
        match receiver.recv().await {
            Ok(event) if self.scope.admits(&event) => Ok(Some(event)),
            Ok(_) => Err(self.fail(
                "market subscription received an out-of-scope observation; reconciliation required"
                    .into(),
            )),
            Err(broadcast::error::RecvError::Lagged(skipped)) => Err(self.fail(format!(
                "market subscription lagged by {skipped} observations; reconciliation required"
            ))),
            Err(broadcast::error::RecvError::Closed) => {
                let outcome = *self.termination.borrow();
                if outcome == Termination::CleanEof {
                    self.receiver = None;
                    Ok(None)
                } else {
                    Err(self.fail(
                        "market subscription forwarding task interrupted; reconciliation required"
                            .into(),
                    ))
                }
            }
        }
    }
}
