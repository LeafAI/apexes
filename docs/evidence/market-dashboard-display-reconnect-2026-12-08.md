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

## Expanded Level-2 live-feed native review — 2026-12-08

A second native-window capture was taken after the freshness-indicator review,
using the current dashboard source plus a temporary, local-only default-open
header label so the persisted collapsed state could not hide the depth panel.
The temporary source edit was restored immediately after the capture; no
production UI behavior or tracked source was changed for this review.

The capture shows the native `Apexes Dashboard` window connected to the public
Binance Spot feed, with BTCUSDT selected and trade, ticker and depth all marked
fresh. The expanded Level-2 observation panel identifies the data as an
incremental observation, explicitly not a complete order book; it shows the
sequence, event timestamp, observed input level count, separate bid/ask rows,
quantities and zero-quantity removals. At capture time the event reported 69
observed input levels, with the view bounded to at most 20 displayed levels
per side. This is a real-feed observation, not a synthesized screenshot or a
claim that the UI has reconstructed a complete exchange book.

Screenshot: `market-dashboard-level2-live-review-2026-12-08.png`.

The existing `market-dashboard-feed-freshness-review-2026-12-08.jpg` remains
the native capture showing the 256-trade receipt-order heatmap together with
fresh trade/ticker/depth indicators. These two captures complement one
another: the new image qualifies the expanded depth panel; the earlier image
qualifies the visible heatmap and freshness indicators. The deterministic
server-restart integration test remains the reconnect-ordering evidence; the
physical-display hot-plug drill qualifies window/process survival, not a
market-network outage.

## Re-run qualification checks — 2026-12-08

On the synchronized `master` revision `16d0086d133b776b9d9ea5508ec78d64aae10b76`,
the following focused checks passed:

- `cargo test --locked -p apexes-ui --lib depth_ladder_renders_in_both_themes_and_after_invalidation`
- `cargo test --locked -p apexes-ui --test server_client_roundtrip client_reconnects_after_server_restart_and_receives_fresh_depth`
- `cargo test --locked -p apexes-ui --test live_market_feed -- --ignored --nocapture`
  — public Binance Spot: 3 trades, 111 ticker events, one depth snapshot and
  one depth delta; all event-kind and depth-sequence assertions passed.
- `cargo clippy --locked -p apexes-ui --all-targets -- -D warnings`
- `cargo fmt --check`

The server-restart test verifies that the client enters `Reconnecting`,
re-establishes the WebSocket, receives the new connection's depth invalidation,
and then receives a fresh depth snapshot. This remains deterministic local
integration coverage; it does not claim a forced public-Binance network outage
was performed during the native display session.


## Depth health admission hardening — 2026-12-08

The dashboard's depth-health indicator now uses the same conservative event
quality boundary as the Level-2 projection. A live socket or a newly received
malformed depth event cannot make the stream appear fresh. The bounded health
check refuses invalid source ranges, non-positive prices, negative quantities,
duplicate prices within a side, events above 20,000 observed input levels,
non-advancing incremental sequences when both sequence values are available,
and crossed two-sided snapshots. It does not infer a crossed book from an
incremental event because those rows are partial changes rather than a
synchronized view of both sides.

Rejected events retain their local receipt age and exchange timestamp for
diagnostics, but invalidate freshness until a valid observation arrives. A
transport reconnect clears the remembered sequence boundary so the first event
in a new connection epoch is not compared against a sequence from the prior
epoch. These are event-admission checks only; they do not reconstruct a book
or establish exchange-side completeness.

Regression coverage includes malformed price/quantity shapes, duplicate
levels, oversized events, crossed snapshots, invalid source ranges, sequence
regression, recovery with a new snapshot, and reconnect sequence reset. The
full `apexes-ui` package suite passed with 279 tests; Clippy with warnings
denied and `cargo fmt --check` also passed on the local worktree.


## Production first-launch panel-state migration review — 2026-12-08

A fresh native `apexes-ui` process was launched from the merged production
source after the default-open panel change. The process connected to the public
Binance Spot feed, selected BTCUSDT, and displayed fresh trade, ticker and
depth receipts. The Level-2 panel opened without interaction and rendered a
real incremental depth observation, its sequence and timestamp, bid/ask rows,
and explicit zero-quantity removals. The panel continued to identify the data
as incremental rather than a complete reconstructed order book.

The first native review after PR #1000 showed that a prior collapsed state
from the old label-derived `ui.collapsing` ID could override `default_open`
in the persisted egui memory. The production header IDs are now versioned and
unique, so legacy collapsed state is not inherited. A deterministic UI test
seeds both old IDs as collapsed and verifies that the new depth and heatmap
bodies render on consecutive frames. Operators can still collapse a panel
afterward because the new IDs retain their own state.

Screenshot: `market-dashboard-default-open-live-review-2026-12-08.png`.
This image qualifies the actual production-source default-open Level-2 view;
the companion heatmap/freshness screenshot remains
`market-dashboard-feed-freshness-review-2026-12-08.jpg`.


## UI synchronized depth projection — 2026-12-08

The Level-2 UI now consumes the provider's already synchronized snapshot and
source-range-qualified deltas into a bounded local projection. A snapshot is
required to seed the book. Spot updates must include the previous update ID
plus one in their source range; when a previous-final sequence is present, it
must equal the last accepted sequence. The projection is invalidated on a gap,
regression, backwards event timestamp, malformed level, capacity overflow, or
crossed resulting best bid/ask. A fresh snapshot is required after invalidation
or reconnect.

The book is bounded to 20,000 retained levels per side, while the UI renders
up to 20 best levels per side. Zero-quantity updates remove price levels and
are reported separately as recent removals. The snapshot is provider-limited
and does not represent the complete exchange book. The UI does not use this
projection for order execution.

Native live screenshot: `market-dashboard-synchronized-book-live-review-2026-12-08.png`.
It records BTCUSDT with fresh trade/ticker/depth receipts, the synchronized
local-book label, sequence `104874902371`, 2,000 retained snapshot levels,
12 levels in the latest update, and rendered best bid/ask rows. The screenshot
was captured from the actual production-source binary after the projection
change, not from a temporary UI override.

Regression coverage now exercises snapshot seeding, source-range continuity,
zero-quantity removals, top-level replacement after deletion, crossed deltas,
recovery with a new snapshot, reconnect snapshot requirements, and agreement
between projection validity and the depth freshness indicator.
