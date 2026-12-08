//! Apexes in-process market event bus. Covers `docs/FEATURES.md` row
//! `1.7`'s in-process-broadcast-and-downsampling scope (genuine
//! inter-process/multi-machine engine integration remains deferred
//! (separate opt-in JetStream publisher and pull consumer are available) -- see
//! `docs/superpowers/specs/2026-08-03-apexes-message-bus-design.md`
//! §1 for the full scope rationale).
//!
//! [`MarketEventBus`] deliberately does NOT implement
//! `apexes_core::MarketDataProvider` -- it is a distinct type with its
//! own `subscribe`/`subscribe_downsampled` methods returning real
//! `tokio::sync::broadcast::Receiver<MarketEvent>` values directly
//! (not `BoxStream`), so callers must explicitly construct and use a
//! `MarketEventBus` to opt into multi-subscriber broadcast semantics
//! rather than accidentally getting them through the existing trait.

pub mod bus;
pub mod connection;
pub mod durable;
#[cfg(unix)]
pub mod inbox;
pub mod jetstream;
pub mod jetstream_consumer;
mod jetstream_policy;
#[cfg(unix)]
mod journal_files;
#[cfg(unix)]
pub mod outbox;
pub mod test_support;

pub use bus::{MarketEventBus, MarketEventScope, ScopedReceiver, receiver_into_stream};
