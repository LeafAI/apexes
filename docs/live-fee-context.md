# Live Spot and USD-M fee context

The live strategy context can expose a read-only Binance Spot or linear USD-M account commission
observation. It is deliberately separate from the frozen simulated fee schedule
used by backtests and paper trading.

## Source and refresh

`OrderManagerExecutor` refreshes configured Binance Spot and supported
USD-M perpetual symbols through the execution gateway's authenticated, signed
`GET /api/v3/account/commission?symbol=...` or
`GET /fapi/v1/commissionRate?symbol=...` observation method. Refreshes run in
a background task every 60 seconds, outside the OMS mutex, with at most four
concurrent requests, a five-second per-request timeout, and a 32-symbol bound.
A gateway that does not implement the read-only fee source reports unavailable;
it must not synthesize a zero fee.

The Spot schedule uses the maximum buy/sell commission for each role:
maker and taker. The strategy's `estimate_fee` function uses those undiscounted
worst-case rates. This is conservative and avoids assuming a maker fill or a
third-asset discount before an order is submitted.

The USD-M path requires an explicitly configured Binance Crypto perpetual,
unit multiplier, known distinct base and USDT/USDC quote currencies, and
an exact native base-plus-quote symbol. Spot-only gateways, inverse or
dated contracts, malformed/missing/duplicate required rate fields, symbol
mismatch, negative rebates and rates outside [0,1) are refused. Actual
zero is admitted only when the response explicitly reports zero. The
signed Futures GET uses the gateway's already-selected endpoint and
credentials; it never changes leverage, margin, position or orders.
Only maker and taker commission fractions are used. RPI, funding,
discounts, and actual commission-asset settlement are not inferred.
The read is bounded to five seconds, with local receipt time as the
availability boundary, not an exchange publication timestamp.

The shared 32-symbol cap applies to both products together. Ambiguous
symbol selections are not queried or retained, and every cached
observation must match the exact configured instrument (including product,
currency, multiplier and trading increments). An oversized selection clears
prior scope rather than silently using an old configuration.

A new refresh fences every older in-flight refresh. While it is pending, a
previous observation can still be read for an unchanged instrument within its
original freshness window. On completion, only fresh authenticated successes
for that generation are admitted; failed, missing or conflicting results are
unavailable. Cancelling the active refresh or failing to obtain request handles
invalidates its observations. An older generation cannot publish or invalidate
a newer one. For unchanged scope, an invalidated observation cannot be
resurrected by the same or an earlier observation timestamp; a strictly newer
authenticated result is required. Identical observations at the same timestamp
are idempotent only while still valid.

The cache uses nonblocking reads and checks freshness against both the local
wall clock and the callback decision time. No callback waits for an OMS lock
or a fee-refresh network request. These rules affect strategy observations
only; they do not change the order admission or commission reservation path.

## Context fields

- `source`: `live_binance_account_commission` for Spot or
  `live_binance_usdm_commission` for USD-M;
  `frozen_simulated_fees` for a session-frozen model.
- `observed_at`: local UTC time after the authenticated exchange response was
  parsed. A live observation is exposed only when it precedes the callback's
  decision time and is no more than five minutes old.
- `maker_fee_bps` / `taker_fee_bps`: undiscounted worst-case role rates across
  buy and sell sides for Spot, account role rates for USD-M.
- `fee_estimate_basis`: `undiscounted_worst_case_roles` for Spot,
  `account_usdm_quote_notional_roles` for USD-M.
- `discount_asset`, `discounted_maker_fee_bps`, and
  `discounted_taker_fee_bps`: informational account/symbol discount evidence.
  `discount_balance_verified` is `false` for a reported Spot discount; the context does not
  prove that the account has spendable discount-token balance or that a future
  order will pay fees in that asset. USD-M discount fields are null.
- `funding_rate_bps`: remains unavailable for both live commission sources. Frozen
  simulated funding assumptions are never attached to a live fee observation.

If there is no supported matching observation, it is future-dated,
or it exceeds the five-minute freshness budget, `costs` is `null`. Unknown is
not represented as zero.

## Limits

This is a current account/symbol fee observation, not historical fee provenance
or a signed source archive. It does not authenticate the exchange's publication
time, guarantee a future fee tier, verify discount-token balance, estimate
full-depth market impact, or qualify a production account. The context only
supports Binance Spot and the explicit linear USD-M subset; other venues,
contracts and unsupported gateways remain unavailable. F04.03 remains
In Progress pending broader live-service, depth, slippage/funding, and
historical-rule qualification.

## Verification

- Wiremock tests verify the signed account-commission route, side-specific
  parsing, conservative worst-case role rates, discount metadata, and refusal
  for non-Spot instruments. USD-M tests cover the distinct signed GET,
  exact role rates, malformed evidence, explicit zero and Spot-only refusal.
- Strategy tests verify source labeling, timestamp ordering, five-minute
  freshness, scope restrictions, and explicit unavailable discount balance.
  USD-M costs cannot be mistaken for simulated crossing assumptions.
- Live adapter tests verify that only configured gateway evidence enters the
  cache and an unsupported source remains unavailable. Those adapter tests use
  the isolated PostgreSQL service provided by CI.
- Pure cache regressions cover concurrent generations, cancellation, partial
  failures, duplicate results, exact scope changes, ambiguous products, cap
  overflow, watermark conflicts, explicit zero and nanosecond freshness
  boundaries; no database or network is needed.

## Bounded live next-funding context

Live sessions using the owned order-manager executor may expose the
most recent validated indicative USD-M funding mark on intervening
callbacks for the exact configured instrument. The original event time,
receipt time, next funding boundary, mark, rate and payload digest are
retained. The callback decision timestamp is updated; age is not
refreshed by a tick, depth update, bar or trade. The original five-second
event-age limit and strictly future settlement boundary remain mandatory.
The Drift next_funding object has retained_live=true on the owned live
cache path; a directly decoded mark callback in simulation has false.
The estimate remains hypothetical, not a final settled payment.

Only explicit unit-multiplier Binance Crypto perpetual instruments with
canonical native USDT/USDC pair identities qualify. The cache admits
at most 32 symbol/venue slots, never evicting fresh evidence to admit an
extra symbol. Invalid, missing-rate, duplicate or reordered marks clear
the snapshot; a newer causal mark is required. A clock regression clears
the affected snapshot. The retained event watermark prevents an old
frame from resurrecting an invalidated estimate within its freshness
window. Unseen non-mark callbacks do not allocate a slot. No durable
cache, replay forward fill, inferred zero, settlement inference,
exchange signature, funding authority or trading authorization is
introduced. Other executors keep their direct mark-only behavior.
Real feed and service qualification remains outstanding.
## Product-scoped live depth and combined cost

Live Binance Barter depth events carry the selected subscription's asset
class (Spot or Perpetual), including reconnect invalidations. The opt-in
public Spot relay also labels its raw events as Spot. Legacy JSON without
this optional field remains readable and serializes without a new field.
Historical storage rows that lack product identity remain unscoped; the
field is not inferred from a symbol or from its fee schedule. This does
not migrate historical storage or prove exchange origin independently.

The relay's snapshot cache separates products even when their native
symbols coincide. The strategy depth accumulator refuses a delta from
a different product; a new snapshot is required after invalidation.
The current symbol-oriented strategy context continues to refuse
ambiguous instrument selections. Do not configure overlapping Spot and
USD-M symbols in a single strategy session and assume that all other
market event types are product scoped.

For a supported, explicitly scoped live book, the Drift
ctx.live_depth_cost projection combines a bounded depth walk with fresh
authenticated account taker commission from the same instrument.
The source is live_usdm_depth_and_account_commission for USD-M, or the
existing live_depth_and_undiscounted_account_commission for Spot.
Both projections include asset_class. Missing product evidence, stale
depth or fee, mismatched instrument, wrong fee source, insufficient
liquidity or invalid arithmetic returns unavailable, not zero.
For a linear unit-multiplier perpetual, quantity is base units and
quote notional is the sum of price times filled quantity along the
retained side. The hypothetical cost is midpoint crossing plus taker
commission; funding, actual fee asset, liquidation, latency and future
price movements are not included. Zero is retained only if the
authenticated schedule explicitly reports zero. Nothing in this
projection permits submission or guarantees execution.

Tests cover product-separated snapshots and invalidations, exact
legacy and scoped JSON roundtrip, wrong-product delta refusal, matching
fee and depth evidence, stale/future/ambiguous context refusal, and
read-only arithmetic. Actual venue qualification remains outstanding.

## Selected live depth representation

Live normalized Binance depth now carries an optional explicit source
marker: BinanceBarterFullBook or BinanceNativeSpotRange. The former is
the materialized book produced by the Barter synchronizer, the latter
is the opt-in Spot stream retaining original update endpoints. The
Drift depth event's depth_source field exposes these markers in
snake_case; old untagged events report null. Legacy and historical
storage encoding remains unchanged and does not infer either marker.
No source marker independently authenticates the exchange.

The relay preserves the selected source in its reconstructed snapshots
and invalidations. A tagged Barter update replaces both sides; absent
levels cannot survive as if the update were an incremental patch.
Tagged native Spot updates retain their range checks, including gap
and previous-final checks, and source changes require a new snapshot.
A relay-reconstructed snapshot starts a new local sequence anchor;
it is not the original exchange snapshot or delta.

The live strategy executor dispatches by the explicit representation
and keeps separate product-scoped depth slots. Scoped events without
a selected source cannot authorize a scoped live cost observation;
legacy unscoped events retain their limited display compatibility.
Non-depth callbacks cannot select between multiple books for the same
symbol. Missing, crossed, stale, unanchored, or malformed books remain
unavailable. A reconnect clears the Barter provider's ready set until
a fresh snapshot is received. The bounded observation remains read-only;
actual exchange feed qualification is still outstanding.

## Bounded commission response and elapsed-time clock

The read-only Spot commission route validates the raw response before
normalizing the buy and sell rates: duplicate known JSON members (even
identical values), missing components, non-string rates, decimal values
that cannot be represented exactly, malformed discount fields and
responses exceeding 4096 bytes are unavailable. Disabled discount fields
may be omitted; enabled discounts require an explicit asset and rate.
Unknown fields are ignored for forward compatibility. The recorded
observation time is local response receipt, not exchange publication.
Both commission routes reject a backwards wall clock or more than five
seconds of wall or monotonic request elapsed time. This does not change
the separate Spot order preflight, reservation or fee accounting logic.

The cache uses a session-wide conservative UTC projection: each sample is
at least the actual wall clock and at least the last projected UTC plus
monotonic elapsed time. New receipt admission checks both the actual
wall clock (no future evidence) and this projection (no expired
evidence). Identical or newer observations cannot reset elapsed time,
including for a different symbol or after clearing an oversized or
ambiguous scope. A regression invalidates both products and fences
in-flight publication; a new generation needs evidence strictly after
the last effective clock boundary. Expiry at five minutes is inclusive,
and a subsequent clock change cannot resurrect an expired sample.
These are read-only evidence bounds, not a venue health or order
admission signal. Synthetic parser and cache qualification does not
establish actual authenticated venue availability.

## Callback event identity and retained market readback

A configured symbol is not sufficient product evidence. The read-only
instrument resolver and frozen/live fee projection now share the core
event/instrument scope check. Derivative mark-price events are valid only
for explicitly configured perpetual or dated-futures instruments; they
cannot carry a Spot or equity context even when venue and symbol match.
Explicit depth product and source contracts must agree with the configured
instrument, including the native update range if retained. Untagged
legacy Tick, Trade, Bar and depth remain subject to the existing unique
symbol/venue selection; this is not independent product authentication.
Duplicate configured symbols are still refused rather than disambiguated
using a single event.

Native strategies can use `ctx.market_for_event(event)` to requalify the
retained context at the actual callback decision time. Drift uses this
same readback. Selected historical rule provenance is downgraded to the
ordinary modeled rule source when the observation timestamp changes or
the actual decision lies outside the selected half-open interval.
Bar observations use their close time; reversed intervals cannot qualify.
Session-supplied rules retain precedence. Final observed funding remains
visible only at its exact settlement boundary. The readback also
revalidates the attached account observations, modeled depth estimate
and explicit live next-funding evidence without inferring replacements.
This is a read-only qualification: it does not modify matching, admission,
funding settlement, ledger accounting or event serialization. The original
historical selection and dataset commitments remain unchanged.

## Account wallet and commission transport observations

Managed OMS health now includes `account_wallet_queries` and
`account_commission_queries` (Drift sources
`oms_gateway_account_wallet_query` and
`oms_gateway_account_commission_query`). Each contains independently
bounded Spot and perpetual observations of the latest actual owned
read-only request. A null group denotes unmanaged health; a null product
denotes unavailable or expired evidence. The commission group is
product-level transport telemetry, not a per-symbol fee cache.

Constructing a request or dropping an unpolled future is not an attempt.
The first poll of a capability-qualified route records pending; completion
records succeeded or failed; dropping a polled in-flight request records
cancelled. A successful method response is not proof that the live cache
accepted the payload. Unsupported/default/simulated gateway methods are
not counted as real transport evidence; invoking an unsupported route
clears its prior product slot without changing the legacy return value.
An absent scoped wallet request does not imply a transport failure.

The Binance gateway explicitly opts in only for the actual supported
wallet product and selected fee instrument route. Spot-only gateways
cannot claim USD-M request health. There is no new HTTP request, retry,
polling cadence, balance inference or change to readiness, risk or
admission. Existing observations retain their independent scopes,
generation fences and conservative elapsed-clock 30-second expiry.
No private response, credentials, rates, wallet values, symbol identity
or error text is projected in these health groups. Authenticated live
venue qualification remains external.

## Explicit USD-M execution and next-funding scenario

The detached `UsdmCostScenario::for_event(event, ctx)` API and
`ctx.usdm_cost_scenario` Drift projection require all three sources:
the scoped validated live depth book, matching authenticated USD-M
commission, and the owned live cache's admitted indicative next-funding
mark. All must qualify for the same exact instrument and callback
decision time. No directly decoded simulated mark, frozen fees, Spot
book, expired mark or explicitly refused live cache entry substitutes
for a missing component. No additional polling is introduced.

Call the native estimator with the execution side, positive order
quantity, and **independent signed base-unit quantity hypothetically
held at the next settlement boundary**. In Drift, use
`ctx.usdm_cost_scenario.estimate("buy", 1.0, -2.0)` when the context
is non-null. The example specifies a one-unit buy and a hypothetical
two-unit short at the boundary; the order alone does not establish
that position. Explicit zero boundary exposure is supported but
does not bypass the requirement for valid source evidence.

The estimator retains the depth walk's quote notional, VWAP,
midpoint crossing and taker fee. It separately values the specified
boundary quantity at the retained mark and computes the signed
indicative funding payment (positive paid, negative received).
The net hypothetical cost is crossing plus fee plus signed funding;
a credit can exceed execution cost. Unrepresentable exact monetary
arithmetic and insufficient depth refuse the entire estimate. Drift
uses the existing floating-point projection of native decimal amounts.

The snapshot exposes the original depth/fee/mark timestamps, depth
sequence, funding payload digest, and next settlement boundary.
Retained closures are detached snapshots, not continually refreshed
quotes. This is not realized funding, P&L, a margin estimate, a
position forecast, or permission to submit an order. Actual rate,
mark, holdings and execution at settlement may differ. No matching,
risk, accounting or order-admission path is changed.

## Archived Spot rule source review

The historical V2 rule selection binds the configured Binance Spot instrument
inventory and the bounded simulated IOC policy. The separate offline source
review can additionally compare its five modeled rule fields against exact
retained Spot `exchangeInfo` response bytes. The caller must independently
retain the existing V2 rule commitment and the SHA-256 of the archive
declaration, not derive trusted pins from candidate files at review time.

The declaration is a JSON object with these exact fields:

```json
{
  "schema_version": 1,
  "kind": "binance_spot_archived_exchange_info",
  "network": "mainnet",
  "endpoint": "/api/v3/exchangeInfo",
  "source_id": "selected-archive-id",
  "captured_at": "2026-01-01T00:00:00Z",
  "declared_published_at": "2026-01-01T00:00:00Z",
  "declared_effective_from": "2026-01-01T00:00:00Z",
  "declared_effective_until_exclusive": "2026-01-02T00:00:00Z",
  "historical_rule_sha256": "<independently selected V2 rule digest>",
  "response_sha256": "<exact archived response SHA-256>"
}
```

The declared source and publication/effective boundaries must match the
selected policy exactly. The declared capture must fall between publication
and the effective start, inclusive. A later current exchangeInfo response
cannot substitute for a contemporaneous historical capture. The response's
`serverTime` does not establish rule publication or effective continuity.

```sh
cargo run --locked -p apexes-backtest --bin verify-historical-rule-source -- \
  selected-rule.json "$RULE_PIN" archive-declaration.json "$ARCHIVE_PIN" \
  archived-exchange-info.json
```

The selection file is the serialized `HistoricalRuleSelection` with explicit
V2 instrument scope. Selected symbols must be unique, match their explicit
base and quote identities, be marked Spot-trading eligible and list LIMIT.
The reviewer requires exact positive decimal strings from LOT_SIZE,
PRICE_FILTER and exactly one of NOTIONAL or MIN_NOTIONAL; missing, duplicate
or contradictory modeled filter evidence refuses. Other filters, including
price bounds, dynamic price bands, maximum notional and market-only limits,
are not qualified by this review. A full inventory may contain additional
unselected symbols; its exact bytes remain committed. The declaration is
bounded to 16 KiB, response to 16 MiB, inventory to 20,000 symbols and selected
symbol filter/order-type arrays to 64 entries.

The native API and CLI produce a separate descriptive receipt. Matching
retained bytes and explicit rule fields does not authenticate the archive's
origin, its claimed publication time, interval continuity, full exchange
rules, dataset coverage or trading authority. The existing historical event
qualification and simulated execution behavior are unchanged. No network or
account credentials are required. External contemporaneous provenance is
still outstanding.

### Require the original archive at replay launch

The previous standalone archive review remains available. To require the
same original archive comparison in an actual offline engine replay,
extend the existing `historical_evidence` selection with:

```json
"rule_archive": {
  "declaration": {
    "path": "/private/historical/archive-declaration.json",
    "expected_sha256": "<independent declaration byte SHA-256>"
  },
  "response": {
    "path": "/private/historical/archived-exchange-info.json",
    "expected_sha256": "<independent response byte SHA-256>"
  }
}
```

This is an additional optional requirement, not a replacement for
`historical_evidence.manifest`, `historical_evidence.rules` or the explicit
bounded simulated execution policy. All paths are absolute. The rules
selection retains its existing domain-separated V2 commitment; the
archive declaration and response use exact original byte SHA-256 values.
The response must also match the declaration's internal commitment.
V1 policy-only rules, orphan archive selections, changed bytes, changed
rule values, wrong instrument identity and mismatched declared times
refuse before the replay starts. No network access or fallback to a
current rule lookup is performed.

The engine reads bounded regular files and creates an opaque process-local
`VerifiedHistoricalRuleArchive` proof only by running the original
source comparison. The offline runner requires that proof to match the
exact selected policy and verifies the sealed replay events before any
strategy callback. A serialized review alone cannot substitute for that
proof. For an archive-bound replay, native
`ctx.market_for_event(event).historical_rules().archive` (through the
existing optional context) and Drift `ctx.market.historical_rules.archive`
retain the rule/declaration/response digests and declared capture time.
A legacy rule selection exposes no archive (Drift null). The existing
scope and causal callback checks still remove historical context on
mismatch or expiry.

The backtest report retains `historical_rule_archive` only for a
successfully compared archive; it is included in the canonical report
commitment. For independently selected report verification, reconstruct
the process-local proof from the original pinned archive files and use
`VerifiedHistoricalRuleArchive::verify_selected_report` with the original
manifest, instruments, date range, observations and independently retained
report digest. The existing rule-only readback verifies its original
scope; it is not archive readback. A changed or removed archive receipt
is refused by the archive-aware readback even if the edited report is
re-pinned.

The selected modeled subset matches retained bytes, not independently
authenticated source publication, effective interval continuity, full
venue rules, upstream completeness, fills or performance. Do not label
a current exchangeInfo response as historical. Actual archival provenance
must still be established separately.
