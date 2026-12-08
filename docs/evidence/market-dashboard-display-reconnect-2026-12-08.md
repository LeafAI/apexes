# Market dashboard physical display reconnect — 2026-12-08

## Environment

- macOS 26.6.2 (build 25G83), Apple M5 Pro
- External display: Mi Monitor, 5120 × 2880 at 60 Hz
- Built-in display: Color LCD, 3024 × 1964 Retina
- Running dashboard process: `apexes-ui` PID 76288, pre-change binary built from `d8ea42f3`
- Checkout was subsequently fast-forwarded to `e05590df` before the freshness implementation.

## Physical display cycle

The external Mi Monitor was reported online at 13:50:07 (UTC+9). It disappeared from the macOS display inventory by 13:50:11 and remained absent in subsequent checks. The built-in display stayed online. The Mi Monitor was detected online again at 13:52:28.

During the absent interval, the dashboard process remained alive. Its local bridge continued listening on `127.0.0.1:9731`, the local WebSocket connection remained established, and the process retained its outbound Binance TLS connections. After the external display returned, the native `Apexes Dashboard` window could be captured and rendered with the connection indicator and retained 256-trade heatmap.

Screenshot: `market-dashboard-display-reconnect-2026-12-08.png`.

## Feed freshness finding

The post-reconnect window displayed `Connected`, but its retained trade timestamps covered only 03:35:16.625–03:35:24.472 UTC while the workstation clock was around 04:53 UTC. The observations were therefore roughly 78 minutes old despite the connected transport indicator. This exposed a gap between socket state and actual event freshness; the old UI had no independent trade/ticker receipt-age indicator.

A separate opt-in live-feed smoke test on 2026-12-08 passed against the unauthenticated Binance Spot public feed: 5 trades, 27 ticker events, one synchronized depth snapshot and one incremental depth event. No credentials or private account streams were used.

The dashboard now tracks local monotonic receipt age independently for trade, ticker and depth streams. It marks data stale after 15 seconds for trades and 5 seconds for ticker/depth, invalidates the current observation epoch on transport reconnect, and requires new observations before reporting freshness again. Exchange timestamps remain diagnostic metadata and do not determine local receipt freshness.

## Scope and limitations

- This qualifies physical external-display removal/reconnection and survival of the dashboard process/window.
- It does not simulate a market-network outage or claim that the display cycle itself invalidated market depth.
- The live-feed smoke test is a bounded connectivity check, not an uptime SLA or exchange completeness guarantee.
- The screenshot records the pre-freshness-indicator UI; the updated UI requires a fresh native launch and visual review before feature 9.1 can be marked complete.


## Post-change native freshness-indicator review — 2026-12-08

A fresh native desktop capture was taken after the per-stream freshness implementation
was merged. The running `apexes-ui` process (PID 31605) displayed the `Apexes
Dashboard` window on the macOS desktop. The selected BTCUSDT stream showed
`trade fresh (262ms)`, `ticker fresh (9ms)`, and `depth fresh (477ms)` while
the transport remained connected. The 256-trade receipt-order heatmap was
visible in the same frame. This confirms that the new local-receipt freshness
indicators are rendered in the native window with live public-feed observations,
rather than only in headless tests.

Screenshot: `market-dashboard-feed-freshness-review-2026-12-08.jpg`. The
Level-2 observation section was collapsed in this capture; the screenshot is
evidence of the per-stream freshness indicators and heatmap, not a visual
claim about the expanded depth ladder. Existing deterministic depth projection
tests and the live-feed depth snapshot/delta smoke test remain the evidence for
that path.
