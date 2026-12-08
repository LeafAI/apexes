use super::*;

fn view(old: &str, new: &str) -> MetricsSnapshot {
    let now = Instant::now();
    snapshot(
        parse_prometheus(new).unwrap(),
        Some((
            now - Duration::from_secs(2),
            parse_prometheus(old).unwrap().counters,
        )),
        now,
    )
}

fn counters(accepted: u64, rejected: u64, fills: u64, ok: u64, bad: u64) -> String {
    format!(
        "apexes_orders_submitted_total{{result=\"accepted\"}} {accepted}\n\
             apexes_orders_submitted_total{{result=\"rejected\"}} {rejected}\n\
             apexes_fills_total {fills}\n\
             apexes_rest_requests_total{{class=\"2xx\"}} {ok}\n\
             apexes_rest_requests_total{{class=\"5xx\"}} {bad}\n"
    )
}

fn histogram(fast: u64, slow: u64, total: u64) -> String {
    format!(
        "apexes_order_submit_latency_seconds_bucket{{le=\"0.01\"}} {fast}\n\
             apexes_order_submit_latency_seconds_bucket{{le=\"0.1\"}} {slow}\n\
             apexes_order_submit_latency_seconds_bucket{{le=\"+Inf\"}} {total}\n\
             apexes_order_submit_latency_seconds_count {total}\n"
    )
}

#[test]
fn counter_growth_cannot_mask_an_individual_series_reset() {
    let v = view(
        &counters(100, 10, 10, 100, 10),
        &counters(1000, 1, 12, 1000, 1),
    );
    assert_eq!(v.orders_per_second, None);
    assert_eq!(v.order_error_rate_percent, None);
    assert_eq!(v.rest_error_rate_percent, None);
    assert_eq!(v.fills_per_second, Some(1.0));
}

#[test]
fn interval_error_rates_do_not_use_lifetime_denominators() {
    let v = view(
        &counters(10_000, 5000, 10, 10_000, 5000),
        &counters(10_009, 5001, 14, 10_003, 5001),
    );
    assert_eq!(v.orders_per_second, Some(5.0));
    assert_eq!(v.order_error_rate_percent, Some(10.0));
    assert_eq!(v.rest_error_rate_percent, Some(25.0));
    assert_eq!(v.fills_per_second, Some(2.0));
}

#[test]
fn zero_delta_is_zero_throughput_not_zero_error_rate() {
    let a = counters(1, 1, 1, 1, 1);
    let v = view(&a, &a);
    assert_eq!(v.orders_per_second, Some(0.0));
    assert_eq!(v.fills_per_second, Some(0.0));
    assert_eq!(v.order_error_rate_percent, None);
    assert_eq!(v.rest_error_rate_percent, None);
}

#[test]
fn membership_changes_invalidate_only_the_affected_family() {
    let a = counters(10, 1, 1, 5, 1);
    let b = counters(12, 2, 3, 6, 1) + "apexes_orders_submitted_total{result=\"halted\"} 1\n";
    let v = view(&a, &b);
    assert_eq!(v.orders_per_second, None);
    assert_eq!(v.order_error_rate_percent, None);
    assert_eq!(v.rest_error_rate_percent, Some(0.0));
    assert_eq!(v.fills_per_second, Some(1.0));
    let next = counters(14, 2, 5, 7, 1) + "apexes_orders_submitted_total{result=\"halted\"} 2\n";
    let v = view(&b, &next);
    assert_eq!(v.orders_per_second, Some(1.5));
    assert!((v.order_error_rate_percent.unwrap() - 100.0 / 3.0).abs() < 1e-9);
    assert_eq!(view(&next, &a).orders_per_second, None);
}

#[test]
fn missing_series_and_help_are_never_synthetic_zero_baselines() {
    let raw = parse_prometheus(
        "# HELP apexes_orders_submitted_total description\napexes_fills_total 0\n",
    )
    .unwrap();
    let v = snapshot(raw, None, Instant::now());
    assert_eq!(v.orders_per_second, None);
    assert_eq!(v.order_error_rate_percent, None);
    assert_eq!(v.fills_per_second, None);
    assert!(parse_prometheus("# HELP apexes_orders_submitted_total description\n").is_err());
}

#[test]
fn interval_p95_uses_histogram_deltas_not_lifetime_counts() {
    assert_eq!(
        view(&histogram(999, 1000, 1000), &histogram(999, 1020, 1020)).p95_submit_latency_ms,
        Some(100.0)
    );
    assert_eq!(
        view(&histogram(999, 1000, 1000), &histogram(999, 1000, 1020)).p95_submit_latency_ms,
        None
    );
    let a = histogram(999, 1000, 1000);
    assert_eq!(view(&a, &a).p95_submit_latency_ms, None);
}

#[test]
fn inconsistent_histogram_deltas_and_changed_bucket_layout_are_unavailable() {
    let a = histogram(20, 90, 100);
    assert_eq!(
        view(&a, &histogram(40, 95, 110)).p95_submit_latency_ms,
        None
    );
    assert_eq!(view(&a, &histogram(1, 95, 110)).p95_submit_latency_ms, None);
    assert_eq!(
        view(&a, &histogram(25, 100, 110).replace("0.01", "0.02")).p95_submit_latency_ms,
        None
    );
}

#[test]
fn first_zero_future_and_overlong_intervals_do_not_compute_rates() {
    let old = counters(1, 1, 1, 1, 1) + &histogram(1, 1, 1);
    let new = counters(2, 2, 2, 2, 2) + &histogram(2, 2, 2);
    let now = Instant::now();
    for at in [
        None,
        Some(now),
        Some(now + Duration::from_secs(1)),
        Some(now - Duration::from_secs(7)),
    ] {
        let prior = at.map(|at| (at, parse_prometheus(&old).unwrap().counters));
        let v = snapshot(parse_prometheus(&new).unwrap(), prior, now);
        assert_eq!(v.orders_per_second, None);
        assert_eq!(v.fills_per_second, None);
        assert_eq!(v.order_error_rate_percent, None);
        assert_eq!(v.rest_error_rate_percent, None);
        assert_eq!(v.p95_submit_latency_ms, None);
    }
}

#[test]
fn malformed_selected_series_cannot_poison_a_successful_scrape() {
    for text in [
        "apexes_fills_total 1\napexes_fills_total 2",
        "apexes_orders_submitted_total{result=\"accepted\"} 1\napexes_orders_submitted_total{result=\"accepted\"} 2",
        "apexes_orders_submitted_total{result=\"accepted\",result=\"rejected\"} 1",
        "apexes_orders_submitted_total{result=\"accepted\",} 1",
        "apexes_orders_submitted_total{result=\"unknown\"} 1",
        "apexes_orders_submitted_total 1",
        "apexes_fills_total{scope=\"foreign\"} 1",
        "apexes_fills_total 1 1234",
        "apexes_fills_total NaN",
        "apexes_fills_total -1",
        "apexes_fills_total 0.1",
        "apexes_fills_total 9007199254740992",
        "apexes_open_orders -1",
        "apexes_open_positions 1.5",
        "apexes_kill_switch_engaged 2",
        "apexes_stream_connected{family=\"spot\"} 0.5",
        "apexes_stream_connected{family=\"spot\"} 1\napexes_stream_connected{family=\"spot\"} 0",
        "apexes_stream_connected{family=\"sp\\qot\"} 1",
        "apexes_rest_requests_total{class=\"6xx\"} 1",
    ] {
        assert!(
            parse_prometheus(&format!("apexes_market_data_idle_seconds 0\n{text}")).is_err(),
            "{text}"
        );
    }
}

#[test]
fn malformed_histograms_are_rejected_independently_of_series_order() {
    for text in [
        histogram(5, 4, 10),
        histogram(5, 11, 10),
        histogram(5, 9, 10).replace("count 10", "count 11"),
        histogram(5, 9, 10).replace("+Inf", "1.0"),
        histogram(5, 9, 10).replace("0.01", "NaN"),
        histogram(5, 9, 10).replace("0.01", "-1.0"),
        histogram(5, 9, 10).replace("0.01", "0.1"),
        histogram(5, 9, 10) + "apexes_order_submit_latency_seconds_bucket{le=\"0.010\"} 5",
        "apexes_order_submit_latency_seconds_count 10".into(),
        "apexes_order_submit_latency_seconds_bucket{le=\"+Inf\"} 10".into(),
    ] {
        assert!(parse_prometheus(&text).is_err(), "{text}");
    }
    let a = histogram(1, 2, 3);
    let b = histogram(2, 3, 4)
        .lines()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(view(&a, &b).p95_submit_latency_ms, Some(10.0));
}

#[test]
fn unselected_signed_gauges_do_not_poison_the_wall() {
    let raw =
        parse_prometheus("apexes_equity -1\napexes_realized_pnl -123.45\napexes_fills_total 0")
            .unwrap();
    assert_eq!(raw.counters.fills, Some(0.0));
    assert!(parse_prometheus("apexes_equity -1").is_err());
}

#[test]
fn future_sample_does_not_appear_fresh_or_zero_age() {
    let now = Instant::now();
    let raw = parse_prometheus("apexes_fills_total 0").unwrap();
    let state = MetricsState {
        last_success: Some(snapshot(raw, None, now + Duration::from_secs(1))),
        last_error: None,
    };
    assert_eq!(state.freshness(now), MetricsFreshness::Degraded);
    assert_eq!(state.sample_age(now), None);
}

#[test]
fn metric_url_refuses_embedded_credentials() {
    for url in [
        "ws://name:secret@127.0.0.1/session/ws",
        "wss://name@example.com/session/ws",
    ] {
        assert!(metrics_url(url).is_err());
    }
}

#[tokio::test]
async fn actual_http_failure_invalidates_previous_counter_baseline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/session/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for (status, body) in [
            ("200 OK", counters(1, 0, 1, 1, 0)),
            ("503 Unavailable", String::new()),
            ("200 OK", counters(3, 1, 3, 3, 1)),
            ("200 OK", counters(4, 1, 4, 4, 1)),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let (tx, mut rx) = watch::channel(MetricsState::default());
    let task = tokio::spawn(run_metrics_poller(url, None, tx));
    tokio::time::timeout(Duration::from_secs(12), async {
        rx.changed().await.unwrap();
        assert!(rx.borrow().last_success.is_some());
        assert_eq!(
            rx.borrow().last_success.as_ref().unwrap().orders_per_second,
            None
        );
        rx.changed().await.unwrap();
        assert_eq!(rx.borrow().last_error, Some(MetricsError::HttpStatus(503)));
        rx.changed().await.unwrap();
        assert!(rx.borrow().last_error.is_none());
        assert_eq!(
            rx.borrow().last_success.as_ref().unwrap().orders_per_second,
            None
        );
        rx.changed().await.unwrap();
        assert!(
            rx.borrow()
                .last_success
                .as_ref()
                .unwrap()
                .orders_per_second
                .is_some()
        );
    })
    .await
    .unwrap();
    drop(rx);
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    server.await.unwrap();
}
