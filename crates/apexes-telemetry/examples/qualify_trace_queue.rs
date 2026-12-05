//! Synthetic process: no collector is contacted; the export runtime is never polled.
use apexes_telemetry::trace::{self, Operation, Service};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Separate current-thread runtimes ensure the exporter cannot dequeue
    // while the observation runtime runs. Neither starts worker threads.
    let exporter = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let producer = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    trace::start_local_export(Service::Engine, exporter.handle());
    producer.block_on(async {
        for i in 0..1027 {
            assert_eq!(
                trace::observe(Operation::EngineCommand, async { i }).await,
                i
            );
        }
    });
    assert_eq!(trace::dropped_spans(), 3);
    drop(exporter);
    producer.block_on(async {
        for _ in 0..2 {
            trace::observe(Operation::EngineCommand, async {}).await;
        }
    });
    assert_eq!(trace::dropped_spans(), 5);
    assert_eq!(trace::failed_export_spans(), 0);
    print!("{}", trace::render_export_metrics());
    Ok(())
}
