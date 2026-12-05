# F04.01 — Opt-in scoped research reference migrations

Refs #251. Three independent reference strategies now have separate,
explicit opt-in offline variants:

- research/strategies/reference_trend_scoped.drift
- research/strategies/reference_mean_reversion_scoped.drift
- research/strategies/reference_breakout_scoped.drift

The original single-ETHUSDT references remain unchanged and the
existing alternative-comparison manifest still embeds those originals.
No deployment configuration or strategy selection default changes.

## State and behavior

The trend variant stores named EMA(3) and EMA(8) instances in the
instrument-scoped native indicator store. Mean reversion uses a
named SMA(8) and retains the previous mean in scoped data, so the
decision still excludes the current close. Breakout keeps the previous
three closes in scoped data and retains the original prior-window
breakout condition. Each variant retains its entry counter in scoped
data, and the existing closed-bar acceptance and entry/exit cooldowns
use the event's instrument-scoped time gates.

Each accepts distinct Binance USDT Spot instruments with multiplier
one and positive bounded prices. Removing the original ETH-only
filter is an explicit scope change. The 15-entry cap is per instrument,
not a new global cap. The shared account and risk engine must enforce
aggregate limits. Position and working order context is symbol-keyed,
so equal symbols across venues or asset classes are outside the
supported demonstration. The variants do not alter order size,
fee hurdle, exit thresholds, or cooldown periods within this scope.

Relative strength is intentionally not migrated: it depends on
cross-instrument benchmark observations and requires a separately
designed shared-state policy. The deployed trade-based mean reversion
script is also unchanged; its 600-sample windows originally exceeded the
512-period scoped indicator limit. The separate opt-in migration now uses
the extended SMA/stddev limit; no window shortening is required.

## Verification

The integration test compares actual interpreter intents against
independent legacy instances. For the BTC comparator only the
hardcoded ETH symbol guard is substituted in memory, with the exact
resulting source SHA-256 passed to the verified-source constructor.
All other legacy decision logic is unchanged.

The six regressions exercise asymmetric warm-up, fee-independent
risk exits, working-order and fee gates, per-instrument entry budgets
and cooldowns, duplicate/early/non-bar rejection, checkpoint
capture/restore and continuation, and cold-session initialization.

```sh
cargo test --locked -p apexes-strategy --test scoped_reference_strategies
```

The new test binary participates in existing workspace CI. The
checkpoint test explicitly opts in using the scoped constructor and
compares retained payloads and subsequent intents. Positions and
orders are synthetic account fixtures, not actual orders. No real
market performance, production recovery or deployment qualification
is claimed. F04.01 remains in progress.
