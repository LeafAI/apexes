//! Synthetic explicit handoff across two isolated processes.
use apexes_telemetry::trace::{self, Context, Operation, Service};
use std::{
    io::{self, Read},
    time::Duration,
};

async fn settle(expected: u64) -> Result<String, Box<dyn std::error::Error>> {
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
        if total == expected && metric("queued_spans") == 0 && metric("inflight_spans") == 0 {
            return Ok(metrics);
        }
        if tokio::time::Instant::now() >= end {
            return Err("synthetic exporter did not settle".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (service, parent) = match args.as_slice() {
        [mode] if mode == "producer" => (Service::Engine, None),
        [mode] if mode == "consumer" => {
            let mut input = String::new();
            io::stdin().take(57).read_to_string(&mut input)?;
            let parent = Context::parse_sampled(&input).ok_or("invalid selected parent")?;
            (Service::MarketGateway, Some(parent))
        }
        _ => return Err("expected producer or consumer".into()),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    trace::start_local_export(service, runtime.handle());
    runtime.block_on(async {
        let (handoff, count) = if let Some(parent) = parent {
            let child = trace::observe_from(parent, Operation::GatewayStream, async {
                let child = trace::current().expect("explicit child");
                assert_ne!(child, parent);
                trace::observe(Operation::GatewayStream, async {
                    assert_ne!(trace::current(), Some(child));
                    tokio::task::yield_now().await;
                })
                .await;
                assert_eq!(trace::current(), Some(child));
                child
            })
            .await;
            let refused = tokio::time::timeout(
                Duration::from_millis(20),
                trace::observe_from(
                    parent,
                    Operation::GatewayStream,
                    std::future::pending::<()>(),
                ),
            )
            .await;
            assert!(refused.is_err());
            (child, 3)
        } else {
            let root = trace::observe(Operation::EngineCommand, async {
                let root = trace::current().expect("synthetic root");
                tokio::task::yield_now().await;
                root
            })
            .await;
            (root, 1)
        };
        assert!(trace::current().is_none());
        let metrics = settle(count).await?;
        // The fixture pipes only this synthetic W3C context to its peer.
        println!("{}", handoff.traceparent());
        print!("{metrics}");
        Ok::<(), Box<dyn std::error::Error>>(())
    })
}
