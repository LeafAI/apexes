//! Authenticated, bounded Prometheus scraping for the operator monitoring wall.
//! Missing or stale samples remain unavailable; they are never rendered as zero.

use std::time::{Duration, Instant};

use tokio::sync::watch;
#[path = "metrics_monitor/series.rs"]
mod series;
use series::{Histogram, Series};

const SCRAPE_INTERVAL: Duration = Duration::from_secs(2);
const SCRAPE_TIMEOUT: Duration = Duration::from_secs(3);
const STALE_AFTER: Duration = Duration::from_secs(6);
const MAX_METRICS_BODY: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub enum MetricsError {
    Unauthorized,
    HttpStatus(u16),
    Transport(String),
    Invalid(String),
}

impl MetricsError {
    pub fn message(&self) -> String {
        match self {
            Self::Unauthorized => "Metrics endpoint rejected the session token".into(),
            Self::HttpStatus(status) => format!("Metrics endpoint returned HTTP {status}"),
            Self::Transport(reason) => format!("Metrics scrape unavailable: {reason}"),
            Self::Invalid(reason) => format!("Metrics payload invalid: {reason}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserStreamStatus {
    Connected,
    Partial,
    Disconnected,
}

#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub scraped_at: Instant,
    pub orders_per_second: Option<f64>,
    pub fills_per_second: Option<f64>,
    pub order_error_rate_percent: Option<f64>,
    pub rest_error_rate_percent: Option<f64>,
    pub p95_submit_latency_ms: Option<f64>,
    pub market_data_idle_seconds: Option<f64>,
    pub user_stream_status: Option<UserStreamStatus>,
    pub user_stream_reconnects: Option<f64>,
    pub rest_rate_limited: Option<f64>,
    pub open_orders: Option<f64>,
    pub open_positions: Option<f64>,
    pub kill_switch_engaged: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct MetricsState {
    pub last_success: Option<MetricsSnapshot>,
    pub last_error: Option<MetricsError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricsFreshness {
    Waiting,
    Fresh,
    Degraded,
    Stale,
    Unauthorized,
    Unavailable,
}

impl MetricsState {
    pub fn freshness(&self, now: Instant) -> MetricsFreshness {
        let Some(sample) = &self.last_success else {
            return match &self.last_error {
                Some(MetricsError::Unauthorized) => MetricsFreshness::Unauthorized,
                Some(_) => MetricsFreshness::Unavailable,
                None => MetricsFreshness::Waiting,
            };
        };
        if sample.scraped_at > now {
            MetricsFreshness::Degraded
        } else if now.saturating_duration_since(sample.scraped_at) > STALE_AFTER {
            MetricsFreshness::Stale
        } else if self.last_error.is_some() {
            MetricsFreshness::Degraded
        } else {
            MetricsFreshness::Fresh
        }
    }

    pub fn sample_age(&self, now: Instant) -> Option<Duration> {
        self.last_success
            .as_ref()
            .and_then(|sample| now.checked_duration_since(sample.scraped_at))
    }
}

#[derive(Debug, Clone, Default)]
struct Counters {
    orders: Series,
    rest: Series,
    fills: Option<f64>,
    rest_rate_limited: Option<f64>,
    histogram: Histogram,
}

#[derive(Debug, Clone, Default)]
struct RawMetrics {
    counters: Counters,
    market_data_idle_seconds: Option<f64>,
    stream_values: Series,
    stream_reconnects: Series,
    open_orders: Option<f64>,
    open_positions: Option<f64>,
    kill_switch_engaged: Option<bool>,
}

fn metrics_url(websocket_url: &str) -> Result<reqwest::Url, String> {
    let mut url =
        reqwest::Url::parse(websocket_url).map_err(|_| "invalid engine URL".to_string())?;
    if !url.username().is_empty() || url.password().is_some() || url.host_str().is_none() {
        return Err("engine URL must not contain credentials".into());
    }
    let scheme = match url.scheme() {
        "ws" => "http",
        "wss" => "https",
        other => return Err(format!("unsupported engine URL scheme {other}")),
    };
    url.set_scheme(scheme)
        .map_err(|_| "cannot convert engine URL scheme".to_string())?;
    url.set_path("/metrics");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

fn parse_labels(input: &str) -> Option<Vec<(String, String)>> {
    let mut labels = Vec::new();
    let mut chars = input.chars().peekable();
    while chars.peek().is_some() {
        let mut key = String::new();
        for ch in chars.by_ref() {
            if ch == '=' {
                break;
            }
            if ch == ',' || ch.is_whitespace() {
                return None;
            }
            key.push(ch);
        }
        if key.is_empty() || chars.next()? != '"' {
            return None;
        }
        let mut value = String::new();
        let mut escaped = false;
        let mut closed = false;
        for ch in chars.by_ref() {
            if escaped {
                value.push(match ch {
                    'n' => '\n',
                    '\\' | '"' => ch,
                    _ => return None,
                });
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                closed = true;
                break;
            } else {
                value.push(ch);
            }
        }
        if !closed || labels.iter().any(|(name, _)| name == &key) {
            return None;
        }
        labels.push((key, value));
        match chars.next() {
            None => break,
            Some(',') if chars.peek().is_some() => {}
            Some(',') => return None,
            _ => return None,
        }
    }
    Some(labels)
}

type MetricLabels = Vec<(String, String)>;
type MetricSample = (String, MetricLabels, f64);

fn sample(line: &str) -> Option<MetricSample> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let split = line.rfind(char::is_whitespace)?;
    let value = line[split..].trim().parse::<f64>().ok()?;
    let name_and_labels = line[..split].trim();
    if let Some(open) = name_and_labels.find('{') {
        if !name_and_labels.ends_with('}') {
            return None;
        }
        let name = name_and_labels[..open].to_owned();
        let labels = parse_labels(&name_and_labels[open + 1..name_and_labels.len() - 1])?;
        Some((name, labels, value))
    } else {
        Some((name_and_labels.to_owned(), Vec::new(), value))
    }
}

fn parse_prometheus(text: &str) -> Result<RawMetrics, String> {
    if !series::body_valid(text) {
        return Err("metrics response exceeds 2 MiB".into());
    }
    let mut raw = RawMetrics::default();
    let mut recognized = false;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // The process registry includes signed equity/P&L gauges and other
        // unselected families; their values cannot poison this projection.
        let name = line
            .split(|c: char| c == '{' || c.is_whitespace())
            .next()
            .unwrap_or_default();
        if !series::recognized(name) {
            continue;
        }
        let (name, labels, value) = sample(line).ok_or("malformed selected Prometheus sample")?;
        if !series::recognized(&name) {
            return Err("malformed selected Prometheus sample".into());
        }
        series::ingest(&mut raw, &name, &labels, value)?;
        recognized = true;
    }
    if !recognized {
        return Err("response contains no recognised Apexes metrics".into());
    }
    series::finish(&mut raw)?;
    Ok(raw)
}

fn snapshot(
    raw: RawMetrics,
    previous: Option<(Instant, Counters)>,
    now: Instant,
) -> MetricsSnapshot {
    let interval = series::interval(&raw, previous, now);
    MetricsSnapshot {
        scraped_at: now,
        orders_per_second: interval.orders_rate,
        fills_per_second: interval.fills_rate,
        order_error_rate_percent: interval.order_errors,
        rest_error_rate_percent: interval.rest_errors,
        p95_submit_latency_ms: interval.submit_p95,
        market_data_idle_seconds: raw.market_data_idle_seconds,
        user_stream_status: series::stream_status(&raw.stream_values),
        user_stream_reconnects: raw.stream_reconnects.total(),
        rest_rate_limited: raw.counters.rest_rate_limited,
        open_orders: raw.open_orders,
        open_positions: raw.open_positions,
        kill_switch_engaged: raw.kill_switch_engaged,
    }
}

async fn bounded_response_text(response: reqwest::Response) -> Result<String, MetricsError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_METRICS_BODY as u64)
    {
        return Err(MetricsError::Invalid(
            "metrics response exceeds 2 MiB".into(),
        ));
    }
    use futures::StreamExt;
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| MetricsError::Transport("HTTP transport failure".into()))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_METRICS_BODY {
            return Err(MetricsError::Invalid(
                "metrics response exceeds 2 MiB".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes)
        .map_err(|_| MetricsError::Invalid("metrics response is not UTF-8".into()))
}

/// A local transport-generation fence, not proof of HTTP server identity.
#[derive(Debug, Clone, Default)]
pub struct EpochMetrics {
    pub epoch: u64,
    pub state: MetricsState,
}

impl EpochMetrics {
    /// Never admit a retained scrape for a disconnected or different socket.
    pub fn for_epoch(&self, epoch: u64) -> MetricsState {
        if epoch != 0 && self.epoch == epoch {
            self.state.clone()
        } else {
            MetricsState::default()
        }
    }
}

struct ScrapeSeries {
    state: MetricsState,
    previous: Option<(Instant, Counters)>,
}

impl ScrapeSeries {
    fn new() -> Self {
        Self {
            state: MetricsState::default(),
            previous: None,
        }
    }

    fn observe(&mut self, result: Result<RawMetrics, MetricsError>, now: Instant) {
        match result {
            Ok(raw) => {
                self.state.last_success = Some(snapshot(raw.clone(), self.previous.take(), now));
                self.previous = Some((now, raw.counters));
                self.state.last_error = None;
            }
            Err(error) => {
                self.state.last_error = Some(error);
                self.previous = None;
            }
        }
    }
}

fn client() -> Result<reqwest::Client, MetricsError> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(SCRAPE_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| MetricsError::Transport("HTTP transport failure".into()))
}

async fn scrape(
    client: &reqwest::Client,
    url: &reqwest::Url,
    token: Option<&str>,
) -> Result<RawMetrics, MetricsError> {
    let mut request = client.get(url.clone());
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request
        .send()
        .await
        .map_err(|_| MetricsError::Transport("HTTP transport failure".into()))?;
    if matches!(
        response.status(),
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        return Err(MetricsError::Unauthorized);
    }
    if !response.status().is_success() {
        return Err(MetricsError::HttpStatus(response.status().as_u16()));
    }
    parse_prometheus(&bounded_response_text(response).await?).map_err(MetricsError::Invalid)
}

/// Unscoped standalone scrape API. The launcher uses the scoped variant.
pub async fn run_metrics_poller(
    websocket_url: String,
    token: Option<String>,
    sender: watch::Sender<MetricsState>,
) {
    let setup = metrics_url(&websocket_url)
        .map_err(MetricsError::Invalid)
        .and_then(|url| Ok((url, client()?)));
    let (url, client) = match setup {
        Ok(value) => value,
        Err(error) => {
            let _ = sender.send(MetricsState {
                last_success: None,
                last_error: Some(error),
            });
            return;
        }
    };
    let mut series = ScrapeSeries::new();
    loop {
        series.observe(
            scrape(&client, &url, token.as_deref()).await,
            Instant::now(),
        );
        if sender.send(series.state.clone()).is_err() {
            return;
        }
        tokio::select! {
            _ = sender.closed() => return,
            _ = tokio::time::sleep(SCRAPE_INTERVAL) => {}
        }
    }
}

/// The HTTP baseline belongs to exactly one nonzero socket generation.
/// A transition cancels a pending read, discards old observations, and
/// creates a fresh HTTP client (including its connection pool).
pub async fn run_epoch_metrics_poller(
    websocket_url: String,
    token: Option<String>,
    mut epoch: watch::Receiver<u64>,
    sender: watch::Sender<EpochMetrics>,
) {
    loop {
        if sender.is_closed() || epoch.has_changed().is_err() {
            return;
        }
        let selected = *epoch.borrow_and_update();
        if sender
            .send(EpochMetrics {
                epoch: selected,
                state: MetricsState::default(),
            })
            .is_err()
        {
            return;
        }
        if selected == 0 {
            tokio::select! {
                _ = sender.closed() => return,
                changed = epoch.changed() => if changed.is_err() { return; },
            }
            continue;
        }
        let setup = metrics_url(&websocket_url)
            .map_err(MetricsError::Invalid)
            .and_then(|url| Ok((url, client()?)));
        let (url, client) = match setup {
            Ok(value) => value,
            Err(error) => {
                let _ = sender.send(EpochMetrics {
                    epoch: selected,
                    state: MetricsState {
                        last_success: None,
                        last_error: Some(error),
                    },
                });
                tokio::select! {
                    _ = sender.closed() => return,
                    changed = epoch.changed() => if changed.is_err() { return; },
                }
                continue;
            }
        };
        let mut series = ScrapeSeries::new();
        loop {
            let result = tokio::select! {
                biased;
                _ = sender.closed() => return,
                changed = epoch.changed() => {
                    if changed.is_err() { return; }
                    break;
                },
                result = scrape(&client, &url, token.as_deref()) => result,
            };
            // Even a result that raced a transition cannot be relabelled
            // with the next epoch. The consumer independently fences it.
            if epoch.has_changed().is_err() {
                return;
            }
            if *epoch.borrow() != selected {
                break;
            }
            series.observe(result, Instant::now());
            if sender
                .send(EpochMetrics {
                    epoch: selected,
                    state: series.state.clone(),
                })
                .is_err()
            {
                return;
            }
            tokio::select! {
                biased;
                _ = sender.closed() => return,
                changed = epoch.changed() => {
                    if changed.is_err() { return; }
                    break;
                },
                _ = tokio::time::sleep(SCRAPE_INTERVAL) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
# HELP apexes_orders_submitted_total Order submissions by outcome
apexes_orders_submitted_total{result="accepted"} 100
apexes_orders_submitted_total{result="rejected"} 5
apexes_orders_submitted_total{result="uncertain"} 2
apexes_orders_submitted_total{result="risk_rejected"} 3
apexes_orders_submitted_total{result="halted"} 1
apexes_fills_total 80
apexes_order_submit_latency_seconds_bucket{le="0.005"} 20
apexes_order_submit_latency_seconds_bucket{le="0.01"} 50
apexes_order_submit_latency_seconds_bucket{le="0.025"} 95
apexes_order_submit_latency_seconds_bucket{le="+Inf"} 100
apexes_order_submit_latency_seconds_count 100
apexes_rest_requests_total{class="2xx"} 200
apexes_rest_requests_total{class="5xx"} 4
apexes_rest_rate_limited_total 3
apexes_market_data_idle_seconds 0.75
apexes_stream_connected{family="spot"} 1
apexes_stream_connected{family="futures"} 0
apexes_stream_reconnects_total{family="spot"} 4
apexes_open_orders 3
apexes_open_positions 2
apexes_kill_switch_engaged 0
"#;

    async fn one_shot_http_server(
        status: &str,
        body: &str,
    ) -> (String, tokio::task::JoinHandle<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let body = body.to_owned();
        let status = status.to_owned();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 16 * 1024];
            let read = socket.read(&mut request).await.unwrap();
            request.truncate(read);
            let request = String::from_utf8_lossy(&request).into_owned();
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            request
        });
        (format!("ws://{address}/session/ws"), task)
    }

    #[tokio::test]
    async fn poller_authenticates_metrics_scrapes_and_retains_authorization_failures() {
        let (url, server) = one_shot_http_server("200 OK", SAMPLE).await;
        let (sender, mut receiver) = watch::channel(MetricsState::default());
        let task = tokio::spawn(run_metrics_poller(
            url,
            Some("test-bearer-token".into()),
            sender,
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while receiver.borrow().last_success.is_none() {
                receiver.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert!(receiver.borrow().last_success.is_some());
        let request = server.await.unwrap();
        assert!(request.starts_with("GET /metrics HTTP/1.1"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer test-bearer-token")
        );
        task.abort();

        let (url, server) = one_shot_http_server("401 Unauthorized", "").await;
        let (sender, mut receiver) = watch::channel(MetricsState::default());
        let task = tokio::spawn(run_metrics_poller(
            url,
            Some("expired-token".into()),
            sender,
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while receiver.borrow().last_error != Some(MetricsError::Unauthorized) {
                receiver.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(
            receiver.borrow().freshness(Instant::now()),
            MetricsFreshness::Unauthorized
        );
        let request = server.await.unwrap();
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer expired-token")
        );
        task.abort();
    }

    #[test]
    fn metrics_url_preserves_host_and_switches_websocket_scheme() {
        assert_eq!(
            metrics_url("ws://127.0.0.1:9731/session/ws")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:9731/metrics"
        );
        assert_eq!(
            metrics_url("wss://engine.example:9731/session/ws?x=y")
                .unwrap()
                .as_str(),
            "https://engine.example:9731/metrics"
        );
        assert!(metrics_url("ftp://example/session/ws").is_err());
    }

    #[test]
    fn parses_latency_throughput_errors_and_degraded_feed_metrics() {
        let raw = parse_prometheus(SAMPLE).unwrap();
        let now = Instant::now();
        let previous = parse_prometheus(
            r#"
apexes_orders_submitted_total{result="accepted"} 0
apexes_orders_submitted_total{result="rejected"} 0
apexes_orders_submitted_total{result="uncertain"} 0
apexes_orders_submitted_total{result="risk_rejected"} 0
apexes_orders_submitted_total{result="halted"} 0
apexes_fills_total 70
apexes_order_submit_latency_seconds_bucket{le="0.005"} 0
apexes_order_submit_latency_seconds_bucket{le="0.01"} 0
apexes_order_submit_latency_seconds_bucket{le="0.025"} 0
apexes_order_submit_latency_seconds_bucket{le="+Inf"} 0
apexes_order_submit_latency_seconds_count 0
apexes_rest_requests_total{class="2xx"} 0
apexes_rest_requests_total{class="5xx"} 0
"#,
        )
        .unwrap();
        let view = snapshot(
            raw,
            Some((now - Duration::from_secs(2), previous.counters)),
            now,
        );
        assert_eq!(view.orders_per_second, Some(55.5));
        assert_eq!(view.fills_per_second, Some(5.0));
        assert!((view.order_error_rate_percent.unwrap() - 11.0 / 111.0 * 100.0).abs() < 1e-9);
        assert_eq!(view.rest_error_rate_percent, Some(4.0 / 204.0 * 100.0));
        assert_eq!(view.p95_submit_latency_ms, Some(25.0));
        assert_eq!(view.market_data_idle_seconds, Some(0.75));
        assert_eq!(view.user_stream_status, Some(UserStreamStatus::Partial));
        assert_eq!(view.user_stream_reconnects, Some(4.0));
    }

    #[test]
    fn counter_resets_do_not_create_negative_throughput_and_unknown_values_stay_absent() {
        let raw = parse_prometheus(
            "apexes_orders_submitted_total{result=\"accepted\"} 1\napexes_fills_total 2\n",
        )
        .unwrap();
        let now = Instant::now();
        let previous = parse_prometheus(
            "apexes_orders_submitted_total{result=\"accepted\"} 100\napexes_fills_total 100\n",
        )
        .unwrap()
        .counters;
        let view = snapshot(raw, Some((now - Duration::from_secs(1), previous)), now);
        assert_eq!(view.orders_per_second, None);
        assert_eq!(view.fills_per_second, None);
        assert_eq!(view.p95_submit_latency_ms, None);
        assert_eq!(view.market_data_idle_seconds, None);
    }

    #[test]
    fn malformed_or_oversized_prometheus_payloads_are_refused() {
        assert!(parse_prometheus("not a metric").is_err());
        assert!(parse_prometheus(&"x".repeat(MAX_METRICS_BODY + 1)).is_err());
        assert!(
            parse_prometheus("apexes_orders_submitted_total{result=\"accepted\"} NaN").is_err()
        );
    }

    #[test]
    fn metrics_freshness_keeps_last_sample_but_marks_auth_and_staleness() {
        let now = Instant::now();
        let waiting = MetricsState::default();
        assert_eq!(waiting.freshness(now), MetricsFreshness::Waiting);
        let unauthorized = MetricsState {
            last_success: None,
            last_error: Some(MetricsError::Unauthorized),
        };
        assert_eq!(unauthorized.freshness(now), MetricsFreshness::Unauthorized);
        let fresh = MetricsState {
            last_success: Some(MetricsSnapshot {
                scraped_at: now,
                orders_per_second: None,
                fills_per_second: None,
                order_error_rate_percent: None,
                rest_error_rate_percent: None,
                p95_submit_latency_ms: None,
                market_data_idle_seconds: None,
                user_stream_status: None,
                user_stream_reconnects: None,
                rest_rate_limited: None,
                open_orders: None,
                open_positions: None,
                kill_switch_engaged: None,
            }),
            last_error: None,
        };
        assert_eq!(fresh.freshness(now), MetricsFreshness::Fresh);
        assert_eq!(
            fresh.freshness(now + STALE_AFTER + Duration::from_secs(1)),
            MetricsFreshness::Stale
        );
    }
}

#[cfg(test)]
#[path = "metrics_monitor/interval_tests.rs"]
mod interval_tests;

#[cfg(test)]
#[path = "metrics_monitor/epoch_tests.rs"]
mod epoch_tests;
