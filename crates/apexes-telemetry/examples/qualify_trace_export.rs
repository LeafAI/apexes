//! Synthetic caller of the actual opt-in exporter; never calls a trading service.
use apexes_telemetry::trace::{self, Operation, Service};
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    trace::start_local_export(Service::Engine, runtime.handle());
    runtime.block_on(async {
        trace::observe(Operation::EmsDispatch, async {
            let root = trace::current().expect("synthetic root context");
            trace::observe(Operation::OmsSubmit, async {
                let child = trace::current().expect("synthetic child context");
                assert_ne!(root, child);
                trace::observe(Operation::ExchangeSubmit, async {
                    assert_ne!(trace::current().unwrap(), child);
                    tokio::task::yield_now().await;
                })
                .await;
                assert_eq!(trace::current(), Some(child));
            })
            .await;
            assert_eq!(trace::current(), Some(root));
        })
        .await;
        assert!(trace::current().is_none());
        let timed_out = tokio::time::timeout(
            Duration::from_millis(20),
            trace::observe(Operation::EngineCommand, std::future::pending::<()>()),
        )
        .await;
        assert!(timed_out.is_err());
        assert!(trace::current().is_none());
        // Wait for selected spans, not an assumed shutdown flush.
        let end = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            let metrics = trace::render_export_metrics();
            let metric = |suffix: &str| {
                let key = format!("apexes_trace_export_{suffix} ");
                metrics
                    .lines()
                    .find_map(|line| line.strip_prefix(&key))
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0)
            };
            let total = metric("confirmed_spans_total")
                + metric("rejected_spans_total")
                + metric("unconfirmed_spans_total");
            if total == 4 && metric("queued_spans") == 0 && metric("inflight_spans") == 0 {
                print!("{metrics}");
                return Ok::<(), Box<dyn std::error::Error>>(());
            }
            if tokio::time::Instant::now() >= end {
                return Err("synthetic trace export did not settle".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}
