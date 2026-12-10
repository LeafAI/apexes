# F04.03 selected live-context qualification

This read-only operator workflow exercises the production Binance market-data
provider, authenticated gateway, managed OMS transport-health observation,
and owned live executor caches together. It does not start a trading strategy,
recover a production session, submit/cancel orders, acquire a user-data
listen key, or change margin or leverage. The qualification gate is an
isolated test gate, not a claim that the production account is ready to trade.

## Real-service qualification

Use an authorized, eligible host and a dedicated read-only HMAC key for
the selected account/product by default. Do not bypass venue eligibility
restrictions. A specific account-owner-authorized exception for a bounded
read-only qualification run must be documented as such; it does not establish
read-only key permissions or authorize account mutations. The December 10
qualification below used that narrow exception. Use a fresh disposable PostgreSQL
cluster for each invocation; its socket must be private, with no TCP
listener, database `postgres`, role `qualification`, schema `public`
and no pre-existing user relations. The command refuses other databases
before migration. It binds only the disposable Spot inventory.

Independently select the exact configured instrument, currency pair,
tick/lot increments and hypothetical order quantity. Example shape (the
illustrative increments and quantity are not a current exchange-rule claim):

```json
{
  "instrument": {
    "symbol": "BTCUSDT",
    "market_type": "Crypto",
    "venue": "Binance",
    "asset_class": "Spot",
    "base_currency": "BTC",
    "quote_currency": "USDT",
    "tick_size": "0.1",
    "lot_size": "0.001",
    "multiplier": "1"
  },
  "order_quantity": "0.001",
  "funding_boundary_quantity": null
}
```

For USD-M, select `asset_class: "Perpetual"` and an explicit positive
`funding_boundary_quantity` to evaluate both long and short hypothetical
exposures. The selection must match the supported linear unit-multiplier
contract and actual instrument metadata. Retain the exact selection bytes
and their independently recorded SHA-256. A separate disposable cluster
and separate selection are required for the other product.

Provision the following environment variables through a local secret
manager or a private shell, without including values in command history,
logs, evidence, or issue comments:

- `APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL`
- `APEXES_CONTEXT_QUALIFICATION_API_KEY`
- `APEXES_CONTEXT_QUALIFICATION_API_SECRET`

Run from the selected revision:

```sh
umask 077
cargo run --locked -p apexes-engine --bin apexes-context-qualification -- \
  --mainnet-read-only \
  --selection selected.json --selection-sha256 "$SELECTION_PIN" \
  --current-rule-response current-exchange-info.json \
  > context-receipt.json
```

Before reading account credentials or initializing the OMS, the executable
fetches current public exchangeInfo from the fixed product-specific mainnet
route (Spot symbol query or USD-M exchange-wide query). This unauthenticated
GET uses no redirects, proxy override, alternate host or retry on failure.
The response is bounded to 8 MiB and ten seconds. The selected exact native
symbol must have one trading row with the correct base/quote identity and
Spot permission or linear perpetual contract/margin-asset identity. Exactly
one PRICE_FILTER and LOT_SIZE must supply positive exact decimal increments
matching the selection. The hypothetical order quantity must lie within
the lot bounds and on the lot grid. Other filters, market lots, notional
limits, account permissions and trading admission are not qualified here.

The original public response is retained at the new, exclusive private
`--current-rule-response` destination. The receipt binds its SHA-256,
product route, selected modeled rule values and request/receipt times;
the response must precede the observation and remain within sixty seconds
of request at observation completion. Record the raw response and receipt
pins independently. Unavailable, ambiguous, stale or mismatched metadata
refuses qualification (exit 1), without substituting a different network
or treating present-day exchangeInfo as a historical archive.

Only the explicit Binance mainnet routes are used. The command obtains
one scoped wallet and commission refresh and, for USD-M, position-risk
refresh concurrently, then drives the production depth, ticker and
retained indicative mark caches for up to twenty seconds or 50,000 events.
Account transport, fee validity, wallet/position freshness, synchronized
depth and cost estimates must qualify **together at one callback**.
A separately observed fresh top of book is also required; it is never
substituted for synchronized depth. A snapshot-only book is insufficient.
USD-M additionally requires fresh retained funding and exact long/short
funding and execution scenarios, for both hypothetical order sides.

A redacted receipt preserves the selected scope, source timestamps,
depth sequence/source/integrity, funding payload digest, transport outcome,
availability and termination. No wallet/position amounts, commission rates,
secret values or private error bodies are emitted. Exit 0 indicates
the selected read-only source observations qualified; exit 2 retains an
unavailable or partial receipt; exit 1 refuses setup or malformed inputs.
Unavailable, unsupported, stale, invalid and snapshot-only inputs never
produce an affirmative complete receipt. This does not independently
authenticate an exchange payload or establish production account ownership,
ledger reconciliation, realized P&L, actual funding or order authority.

## Historical rule provenance and closure evidence

Separately retain the historical V2 Spot rule selection, its independent
commitment, the archive declaration with independent SHA-256, and exact
contemporaneous exchangeInfo bytes. Use the existing
[archived Spot rule source review](live-fee-context.md#archived-spot-rule-source-review)
command to qualify modeled fields. Current exchangeInfo cannot be relabeled
as a historical archive. The source verifier does not independently
establish genuine publication/effective continuity; retain the provenance
from an independently authorized archival source as well.

The issue's full acceptance requires actual authorized Spot and USD-M
receipts, the independently sourced historical archive evidence, and green
CI. A synthetic fixture is not a substitute for actual service qualification.
Local ledger context and the venue wallet/position observations remain
distinct; a selected-source receipt is not a production-session
reconciliation certificate. Retain the selected revision, independent
selection/receipt hashes and the actual verification outputs privately.
If the real service refuses access, record unavailability without bypassing
the restriction or declaring the feature qualified.

## Reproducible isolated fixture

```sh
python3 -B scripts/qualify_live_context.py --pg-bindir "$(pg_config --bindir)"
```

The fixture uses a dedicated socket-only PostgreSQL cluster, the actual
managed executor and explicitly scoped synthetic gateway/provider. It
exercises both products, native Spot range and USD-M synchronized depth,
fresh account/commission transport and position risk, funding digest
validation, and the refusal paths (missing wallet, commission, position,
funding, wrong product, snapshot-only and insufficient retained depth).
Its gateway panics on order/recovery operations. The CI job runs this
fixture independently from the shared database-backed tests.

## Independent review of paired retained live receipts

The offline reviewer independently checks the consistency of the redacted
Spot and USD-M receipts produced by the selected qualification executable.
Use the original bytes and separately recorded SHA-256 pins for all six
files (two selections, two public rule responses and two receipts),
the exact selected Git revision, and each observed executable exit
code (not the exit code of a pipe or shell wrapper). Do not calculate trusted
pins from untrusted candidate files during review.

```sh
python3 -B scripts/review_context_qualification.py \
  --revision "$SELECTED_GIT_REVISION" --require-current-rules \
  --spot-selection spot-selected.json --spot-selection-sha256 "$SPOT_SELECTION_PIN" \
  --spot-receipt spot-receipt.json --spot-receipt-sha256 "$SPOT_RECEIPT_PIN" \
  --spot-rule-response spot-current-exchange-info.json --spot-rule-response-sha256 "$SPOT_RULE_PIN" \
  --spot-exit "$SPOT_EXIT" \
  --usdm-selection usdm-selected.json --usdm-selection-sha256 "$USDM_SELECTION_PIN" \
  --usdm-receipt usdm-receipt.json --usdm-receipt-sha256 "$USDM_RECEIPT_PIN" \
  --usdm-rule-response usdm-current-exchange-info.json --usdm-rule-response-sha256 "$USDM_RULE_PIN" \
  --usdm-exit "$USDM_EXIT" --output paired-context-review.json
```

Each selection is scoped to its own explicit product, canonical Binance
symbol/base/quote identity, unit multiplier, exact positive increments and
quantity grid. USD-M requires the explicit positive hypothetical funding
boundary magnitude; Spot requires null. Use the documented decimal strings,
not JSON floats. A reviewed receipt must bind the exact selected file digest,
product and symbol, use the supported schema, preserve the negative
qualification flags, and contain no additional fields or private amounts.

For current-rule receipts the reviewer independently parses the retained
public bytes and checks selected product identity, status, modeled tick
and lot rules, quantity grid, receipt values and original run freshness.
It refuses missing, changed, duplicated or mismatched evidence even if
an untrusted candidate receipt is re-pinned. Older envelopes without
current-rule evidence remain reviewable for their original scope only:
`both_current_modeled_rule_comparisons_verified` is false, and
`--require-current-rules` refuses that legacy pair. This review does not
establish full trading-rule admission, exchange origin or historical
continuity.

The reviewer checks the joint callback against the original decision time
using exact UTC nanosecond comparisons: fee age at most five minutes,
synchronized depth at most one second, funding receipt age at most five
seconds and a strictly future funding boundary. It checks source/integrity
compatibility, depth sequence, all-or-none source identities, transport
outcomes and product-specific nullability. It independently recomputes
the reported complete/partial predicate from the retained fields, rejects
contradictory termination and exit status, and preserves incomplete source
observations (including a later invalid event).

Exit 0 means both retained selected-source claims are internally complete;
exit 2 means at least one consistent claim is partial; exit 1 refuses
malformed, altered, overclaiming or mismatched evidence and emits no receipt.
Optional output is exclusive and private; existing files are not replaced.
The original executable's exit 1 produces no qualifying receipt and cannot
be used as a completed observation. Retain such failures separately without
recording sensitive diagnostics.

These checks do **not** re-execute any network request, authenticate the
reported runtime revision or process exit, verify account identity, replay
private cost arithmetic, or independently authenticate exchange origin.
A funding payload digest is only a retained identifier, not original bytes.
An internally consistent pair alone cannot satisfy actual authorized
service qualification or historical archive provenance. CI independently
reviews all ten Rust-generated synthetic fixture receipts as well as
adversarial Python cases; these tests are not real-service evidence.

## Credential-bearing transport boundary

The qualifier registers a dedicated `ContextReadOnlyGateway` rather than
the ordinary full trading gateway. It delegates only the selected product's
wallet and exact-instrument commission observation, plus the exact USD-M
position-risk observation. A selected instrument includes increments,
currencies, venue and contract type; matching a symbol string alone does
not grant a capability.

All submission, bounded-buy, amend, cancellation, recovery, individual
order and open-order queries are refused locally. In particular an
unsupported foreign-order query cannot fabricate zero foreign orders.
This remains true even if the isolated managed observation gate appears
Running. It cannot subscribe to a credential-bearing user-data stream.

The underlying signed REST client independently enforces the following
exact GET allowlist before clock synchronization, signing or dispatch:

| Product | Wallet | Commission | Position risk |
| --- | --- | --- | --- |
| Spot | `/api/v3/account` | `/api/v3/account/commission` | unavailable |
| USD-M | `/fapi/v2/balance` | `/fapi/v1/commissionRate` | `/fapi/v2/positionRisk` |

Wallet requests take no extra parameters. The other signed requests
take exactly the independently selected ASCII symbol. Only the same
product's unsigned clock route may be used for synchronization. The
qualification transport refuses other methods, routes, parameters and
product families, including calls through the idempotent request entry
point. It uses one fixed HTTPS mainnet origin, no proxy, no redirects,
no permissive client fallback, and bounded response reads. The ordinary
trading REST client's configuration and behavior are unchanged.

This is an application-level defense in depth, not proof of the key's
exchange-side permissions, host eligibility, account ownership, network
authenticity, or production reconciliation. A separately provisioned
read-only key remains mandatory. A venue refusal stays unavailable;
neither the qualifier nor its tests switch to an alternate route.
Local wire fixtures verify allowed observations and zero HTTP requests
for forbidden operations; they are not genuine account evidence.

## Strategy-facing capital views (receipt schema 2)

Wallet transport success is not evidence that a strategy can consume
that wallet at its callback. The schema-2 native qualifier calls the
actual `StrategyContext::spot_capital` or `StrategyContext::margin_capital`
method with the selected instrument and market event. It requires the
exact same fresh wallet observation to survive the strategy projection
(including its amounts, checked only in memory) and verifies that the
opposite product's capital API does not return a view.

The selected isolated callback intentionally has no reconciled local
positions, balances, reservations, parent orders or margin status.
A Spot capital view must not report either local reservation row. A USD-M
margin view must not report a local ledger balance, unallocated quote,
allocation shortfall or event margin mode. Empty local state is not
proof of zero exchange exposure or a reconciled allocation. The
qualifier never serializes private amounts or position counts.

Each schema-2 best callback has a `capital_view` field, null when the
projection cannot be qualified. When present, its kind is
`spot_venue_only` or `usdm_margin_venue_only`, and it retains only the
wallet request/receipt timestamps and three explicit false local
qualification flags. The native joint-completeness decision requires
this view; wallet health and successful transport alone are insufficient.
The offline reviewer checks the correct product, exact request/receipt
ordering, five-second request bound, thirty-second freshness from
request start, selected observation interval, strict field inventory
and absence of local claims. These checks do not independently replay
the private wallet amounts or authenticate the exchange.

Use both strict options in the independent paired review for new
qualification attempts:

```sh
# Supply all of the independently retained selection, receipt and public
# rule-response pins and native exit codes described above.
python3 -B scripts/review_context_qualification.py \
  --require-current-rules --require-capital-views \
  ...other-required-arguments...
```

Previously retained schema-1 receipts remain reviewable in their
original scope. They cannot satisfy the strict capital-view policy.
The paired capture manifest and independent review separately report
`both_strategy_capital_view_claims_complete`; neither reports
`local_capital_reconciliation_verified` as true. A schema-2 partial
receipt can retain a valid capital projection while failing some other
joint source check; a complete capital claim alone does not qualify
the pair. For new closure evidence, require both complete selected source
claims as well as the two strict flags. Use a freshly selected native
binary implementing receipt schema 2.

Native tests exercise both real strategy projection methods using
synthetic authenticated-wallet shapes, exact instrument terms,
wrong-product callbacks, missing/future/stale observations and
unreconciled local input. The integrated disposable-PostgreSQL campaign
also checks the projection in the real managed adapter. Offline tests
cover older schema compatibility, partial projection, private-field
rejection, timestamp bounds at nanosecond precision and paired capture
retention. These fixtures are synthetic; no source authenticity,
actual production health, independent historical provenance or local
ledger reconciliation is established by them.

## Live local Spot reservation projection

The unified live callback now receives a conservative local reservation
view from the managed OMS alongside its fresh order snapshot. This view
does not use venue free balance as a local ledger amount, nor does it
reduce a venue balance by local reservations a second time. The current
callback ledger is the sole balance input. Shared quote-asset direct
reservations and explicitly recorded third-asset fee holds are summed
with exact decimal arithmetic; the full original hold is retained
until authoritative terminal evidence. Partial fills therefore can
leave a modeled reservation shortfall. That is visible, not spendable
negative capital or evidence of an exchange deficit.

The projection is qualified for a pure, bound Spot session with an
initialized and fully acknowledged execution prefix, a healthy managed
gate, matching configured instrument scope and complete one-to-one
order/reservation evidence. A bounded query at baseline initialization
may establish an empty durable parent allocation table. Such a session
has a direct-only fast path until its first parent mutation attempt.

For parent-managed sessions, the managed OMS additionally reads the
active durable parent allocation and associated child rows in one
read-only repeatable-read PostgreSQL transaction. It bounds the input
to 512 parents and 8192 child rows, verifies scope and exact parent
allocation totals against child rows, and rejects duplicate, overlapping,
unsettled or inconsistent evidence. The currently scheduling parent IDs
in the callback must match the unreleased durable allocations exactly.

For each unreleased parent the additional reservation is the exact
budget minus allocated amount. The full working child reservations are
already counted once by the order projection; settled spend is not
reserved again. A released parent contributes no additional budget,
but its working children retain their full holds until terminal
settlement. The same arithmetic applies independently to explicit
third-asset commission budgets. A missing asset ledger row remains
unknown, not a fabricated zero. Incomplete child evidence or a
nonrepresentable aggregate refuses the entire projection.

The callback reads orders and capital under the existing bounded OMS
lock. Parent reserve, release, child or direct submission, amendment
and reconciliation paths invalidate the parent cache before any
mutation; the next eligible callback may refresh it within a 50 ms
deadline. A failed or cancelled refresh leaves the projection
unavailable until another managed mutation invalidates it. Normal
events do not repeatedly query the database. A busy manager serves
only the legacy cached order map, never cached capital. The durable
parent snapshot is not evidence of an unchanged external database
under a separate administrator's writes; the managed single-writer
lease is a required assumption.

Unmanaged sessions, unbound stores, mixed or ambiguous scopes, dirty
or pending execution delivery, a faulted gate, malformed holds,
negative ledger amounts or nonrepresentable arithmetic likewise
return unavailable. Historical simulated arrival reservations retain
their own projection. USD-M venue margin context and the read-only
source qualifier are unchanged; neither infers a reconciled local
ledger from this projection.

These are modeled local reservations, not actual exchange free funds,
authoritative production reconciliation or trading admission.
PostgreSQL integration exercises actual bound OMS parent reserve,
child dispatch, release and cancellation. Unit tests cover settled
spend, discount-asset budgets, exact parent identity and stale child
evidence. Actual authorized source observations and production capital
reconciliation still need independent qualification.

### Local capital provenance and quiescent wallet comparison

The native callback now carries a typed CapitalSnapshot: the source
and the local reservation map travel together. Historical simulated
arrivals use SimulatedSpotReservations; only the managed live OMS
adapter supplies ManagedOmsSpotReservations. The existing native
local_capital(asset) and spot_capital(event) lookups still check every
row against the current ledger and exact reservation arithmetic.
An explicitly empty snapshot preserves its source; absence is unknown.

In Drift, ctx.capital.source and ctx.spot_capital.local_source now
report "managed_oms_spot_reservations" for actual managed OMS
snapshots. Simulated arrival callbacks continue to report
"simulated_spot_reservations". A venue-only pair has null local_source.
Strategies that previously tested the simulated label in live mode
must explicitly handle the managed source. Rust callers constructing
StrategyContext or CallbackOrderState with a capital map must now wrap
it in CapitalSnapshot::simulated or CapitalSnapshot::managed_oms as
appropriate; the wrapper does not itself confer authority.

The native spot_capital_comparison(event) and Drift
ctx.spot_capital_comparison expose an additional diagnostic only when:

- the managed submission gate is running and not engaged or blocked;
- the current callback contains the managed OMS capital source;
- both selected local asset rows match the callback ledger;
- there are no tracked working orders or EMS parents;
- neither selected asset has a local reservation or venue lock; and
- the exact event-scoped authenticated wallet remains fresh.

Each asset reports its independent local ledger balance and venue total,
an exact comparison direction (equal, local_excess or venue_excess),
and the absolute difference. No cross-asset netting or tolerance can
turn a discrepancy into equality. Missing rows, simulated sources,
stale or future observations and nonrepresentable arithmetic return
null rather than a false match. In Drift, absolute_difference is a
decimal string so the exact result survives the language's floating-point
numeric representation; existing numeric amount fields keep their
normal representation. The wallet request/receipt times and actual
decision time are separately exposed.

amounts_match is deliberately not a reconciliation verdict: the
wallet can precede the callback, foreign orders and external cash flows
can exist, and matching numbers alone establish neither a coherent
execution prefix nor account ownership. The Drift diagnostic always
reports reconciliation_verified=false. It never changes ledger,
reservations, risk admission or session readiness. The existing
read-only qualification receipts remain venue-only and do not claim
a managed local comparison. The PostgreSQL test exercises actual
managed OMS projection and separate synthetic wallet inputs.

## Selected historical observation coverage across rule changes

The native read-only verifier additionally checks a sealed schema-2
(observation-ordered) historical dataset against a selected partition of
historical Spot rule archives. This is complementary to the dual-key
custody review, not a replacement for it. It operates on exact local
inputs and never contacts a venue or places an order.

Retain the canonical selected dataset manifest (the bytes produced by
`DatasetManifest::encode_selected_manifest`), its independently selected
domain-separated manifest digest, and the original JSON array of
`MarketEvent` values. Separately select its raw SHA-256. Construct a
schema-1 coverage selection with the fields:

- `symbol`, `base_currency`, `quote_currency` (one Binance Spot pair);
- `manifest_sha256` (native selected manifest commitment, not a plain file hash);
- `events_sha256` (raw SHA-256 of the exact event JSON);
- `from`, `until_exclusive` (UTC half-open observation interval);
- `slices` (1–32 ordered objects with `rule_sha256`,
  `declaration_sha256`, and `response_sha256`).

Use the same independently selected archive commitments as in the
combined custody review; each numbered archive subdirectory (000, 001,
...) contains `selection.json`, `declaration.json` and `response.json`.
Retain the signatures separately or in the same archive subdirectory;
this native tool does not check the custody signatures. Pin the
coverage selection bytes independently before invocation.

```sh
verify-historical-rule-coverage selection.json "$SELECTION_SHA256" \
  canonical-manifest.json events.json archives/
```

The verifier checks the selected manifest's native partition and ordered
event hashes, exact event byte digest, the native V2 rule commitments and
archived response comparisons, exact scope, and contiguous declared
intervals. It uses the causal observation time (bar close time, not
open time). A bar spanning a rule boundary is refused. Every slice
must contain at least one event. A boundary event belongs to the new
slice; observations outside the selected interval are refused. The
dataset day inventory must exactly enclose the selected interval.
Rule increments may change between slices. No sorting or deduplication
is performed by the verifier.

A successful receipt records each slice's first and last observation
time, count, archive pins and the overall selected manifest, event
and replay commitments. The receipt establishes coverage only of the
supplied sealed observations. It does not prove upstream completeness,
source origin, effective-time authenticity, performance, fill execution
or trading authorization. It does not close F04.03; actual authorized
source observations, independent archive custody and production
qualification remain separate requirements. The current source and
custody review can be retained alongside this native coverage receipt.

## Margin capital provenance and independent USD-M observations

The local margin ledger is a projection, not an exchange account
inventory or a free-collateral guarantee. Native consumers should use
`MarginCapitalObservation::local_allocation()` rather than treating the
legacy scalar allocation fields as known zero when local data is absent.

The projection's source is explicit:

- `unified_ledger_projection`: the event loop's local accounting ledger
  (including simulated and execution-derived ledger paths);
- `owned_demo_ledger_projection`: the narrow owned USD-M demo lifecycle's
  terminal-fill ledger;
- `unspecified_ledger_projection`: explicit caller-supplied local
  position or selected quote rows without producer provenance;
- null: no explicit local allocation projection. A wallet, venue
  position-risk response or unrelated currency balance does not establish
  that the selected local ledger is flat.

A producer-tagged empty ledger can have known zero allocations while
its quote balance is still unknown. Invalid and ambiguous positions
continue to refuse the local aggregate rather than being excluded.

In Drift, `ctx.margin_capital.local_allocations_available` and
`local_source` distinguish explicit local data from absence. The existing
`source=local_ledger_margin_allocation` and numeric fields remain for a
local projection. Without one, `source=usdm_venue_observations_only`
indicates fresh venue evidence, or `source=unavailable` when all sources
are absent. Local allocation fields, counts and scope are null, not zero,
in these observation-only/unavailable views. A missing selected quote
balance remains null even with known positions.

The wallet and scoped position-risk responses are exposed independently,
with their original request and receipt timestamps; either can expire or
be missing without fabricating the other. Their presence does not prove
a coherent account snapshot or full position coverage. The owned demo
projection exposes only the separately retained recent account evidence
when its wallet and signed position quantity match the selected,
quiescent local callback. It does not merge that evidence with ordinary
USD-M wallet or position-risk sources. The account's reported available
balance is not substituted for local unallocated quote. A stale or
mismatched demo observation disappears without erasing the local ledger.

The read-only qualification callback explicitly checks that there is no
local allocation source; it cannot qualify a tagged empty ledger as
venue-only. No new margin, collateral, reconciliation or trading
authorization claim is made by this API.

## Native acquisition-window consistency

The isolated native qualifier samples the managed OMS transport state
before fixing the callback decision time. A successful wallet or
commission query qualifies only when the retained source was acquired
inside that exact completed attempt, in the same isolated run and
product. Wallet request and receipt times must both be contained; the
commission observation time must also fall inside its own attempt.
Another product's query, absent or inconsistent attempt timestamps,
an expired detached health sample, or a successful request with no
matching usable response cannot produce a qualified success label.
Failed, pending and canceled query outcomes remain diagnostic evidence.

Depth, wallet, commission, scoped position risk and funding receipt
times must fall inside the selected run. Their independent source
freshness bounds still apply. A complete callback additionally requires
a positive depth sequence, supported product-specific synchronized
depth source and integrity, complete causal funding identity with a
future settlement boundary for USD-M, and no USD-M fields for Spot.
No absent field is filled using an unrelated observation.

This strengthens native qualification without changing the redacted
schema-2 receipt. The retained status labels attest these native
predicates; they do not expose private transport intervals for an
independent reconstruction. The independent reviewer still checks the
retained receipt's visible fields and selected evidence. Real authorized
source acquisition and external authenticity remain separate.

## Independently reviewable acquisition windows (schema 3)

New native receipts retain four additional nullable callback fields:
`wallet_transport_interval`, `commission_transport_interval`,
`wallet_response_interval`, and `position_risk_response_interval`.
Transport rows retain the selected outcome, start/completion/sample
timestamps and conservative age/elapsed millisecond counters. Response
rows retain request and receipt timestamps only. No account identifier,
balance, position quantity, commission rate or raw private response is
added. An unavailable or rejected observation remains null.

The offline reviewer now independently validates the recorded causal
intervals, including nanosecond wall-time bounds, outcome/completion
consistency, elapsed counter lower bounds and the remaining conservative
transport lifetime. Successful transport must enclose its corresponding
wallet request and receipt or fee observation. The capital-view timestamps
must agree with the wallet response interval. USD-M position-risk
availability must have a fresh scoped response interval; Spot must not
have one. All retained source times must belong to the selected run.

Schema 1 and 2 receipts remain reviewable using their original limited
claims. For new campaigns, pass `--require-source-windows` to the paired
receipt reviewer, capture-bundle reviewer, combined custody reviewer or
combined native observation reviewer to refuse either older receipt
version. The retained result exposes the receipt schema per product.
Even schema 3 is not authenticated exchange evidence or proof that
runtime-reported monotonic counters are genuine. Source arithmetic,
account identity and production reconciliation remain separate.

## Actual historical point-in-time rule evidence

The [2023-01-29 BTCUSDT archival capture](evidence/f0403-wayback-btcusdt-20230129/README.md)
retains an original independently dated Binance Spot exchangeInfo response,
the matching Internet Archive CDX record, fixed SHA-256 pins, the selected
modeled rules, and the native comparison output. The capture is a real
historical observation: the original archived SHA-1/Base32 digest also
matches the raw response. It was acquired without credentials.

The new native `verify-historical-spot-snapshot` command verifies the
exact point-in-time evidence without requiring invented publication or
effective interval timestamps. It reuses the existing strict archived
symbol/filter comparison, requires a single matching symbol-specific CDX
record and independently selected byte pins, and emits only a descriptive
receipt. The native tests reproduce the real capture and refuse changed
bytes, mismatched archive identity, stale or wrong rules, duplicate fields,
truncated content and overclaiming interval-policy selections.

No current response is relabeled as historical. This evidence is not an
archive-bound historical replay certificate, a complete rule change log,
or a claim of effective continuity; that distinction remains explicit in
the result. Real authorized live qualification and any selected historical
replay's interval-bound evidence still require their own acceptance.

### Actual mainnet partial qualification (2026-12-10)

The operator ran the native selected-source workflow on macOS against both
BTCUSDT products at revision `34d1dfbbdf5f1a79cea391a3ecef8646d1de0baf`.
Both redacted receipts were retained; both native processes exited 2.
Current modeled rules, commission, depth and buy/sell estimates were
available on both products (4,134 Spot and 13,752 USD-M market events).
USD-M wallet context was present. Spot wallet refresh, USD-M position-risk
refresh and next-boundary funding scenarios were not qualified.

A subsequent public-only comparison from the same host observed mark-price
messages on Binance's routed `/market/stream` endpoint but no events on the
legacy `/stream` endpoint in eight seconds. The
[venue migration notice](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Important-WebSocket-Change-Notice)
confirms the required market route. The public Spot exchangeInfo inventory
also contained the actual non-ASCII asset identifiers 币安人生 and 牛来:
rejecting any such unrelated wallet row could invalidate the entire ASCII
BTCUSDT wallet observation. The selected instrument restriction remains
unchanged; this is an inventory compatibility correction, not authorization
to trade Unicode instruments.

New receipts additionally include an optional `source_diagnostics` object
with only fixed, reviewed refusal codes for the selected Spot wallet or
USD-M position-risk observation. Codes distinguish missing selected rows,
unsupported hedge mode, wire shape, stale/invalid values, and transport
failures. No response bodies, amounts or arbitrary error text are retained.
A successful gateway code does not prove cache publication or a complete
joint callback. Missing or ambiguous position rows are never synthesized
into a flat position. The two fixes require a fresh native run against
the actual venue before claiming completion.

The private retained evidence is independently identifiable by these
original SHA-256 commitments (not reconstructed receipts):

| Evidence | SHA-256 |
| --- | --- |
| Spot receipt | `56242cc0dac3b2e064f3e4ee8230755e18a66520ee5ec5fa3d4a598a7907d05a` |
| Spot current exchangeInfo | `ada9f48dc4604b55209077549fa168c7664185dca8e5ba58bad1acc63e0ceb8b` |
| USD-M receipt | `fee089486df0acee7c486d276c55b59bea0059fd7cfe2d076917faac8c60f90d` |
| USD-M current exchangeInfo | `2a5961d99e030432c5bef574d5abb452cde65674fe11b5166a87da9673cd2c6b` |

The account operator explicitly authorized the existing mainnet HMAC key
for this read-only qualification run; that specific exception does not
establish independently verified read-only key permissions or authorize
any order, cancellation, transfer, change of position mode or leverage.
Both original receipts explicitly deny trading authorization. The
qualification database remains disposable and isolated; no production
ledger reconciliation is claimed. The retained partial evidence cannot
be promoted to a passing receipt by changing the result flags.

### Second actual mainnet observation and public pipeline repair (2026-12-10)

The second native pair at revision `a85d4defefbccb13896573fdbb804c93abf1dfe8`
qualified both strategy capital views, both commissions and both current
rule comparisons. It still exited 2 on both products. Spot wallet source
code was `succeeded`; USD-M reported `hedge_mode_unsupported`. Both best
joint callbacks had snapshot-only depth. Original redacted receipt SHA-256:

- Spot: `5f644d7bc8064764aa09c84f51b8dd1dbe81cf39b4d447eacb4bb14afbf3f60f`.
- USD-M: `01cb38f92bd635b6fba96713bc92790d65d814a916ec1b072864684f872d48b8`.

Public depth probes confirmed a 1,000-level snapshot can grow past that
level count on ordinary advancing updates. The strategy cache now retains
up to 20,000 levels per side without discarding deeper known prices; the
callback exposes only the nearest 1,000 retained levels. Capacity overflow
still invalidates the chain. Barter 0.11 emits sequence-checked *deltas*,
not a full materialized order book. The provider now explicitly applies
absolute quantities and deletions before publishing the full-book source,
and invalidates/reconnects on invalid, stale, or crossed books.

USD-M read-only position risk now preserves explicit LONG and SHORT rows
from the same scoped response. Missing or duplicate legs, mixed position
modes, invalid signs and stale rows are refused; scalar one-way fields
are unavailable in hedge mode. The Drift context exposes `position_mode`,
`long` and `short` without inferring net exposure or reconciliation. This
is observation support only, not hedge-mode order execution authority.

A credential-free native public smoke at revision
`62aca90415d38fa2e0cd5f1042674fbf8a71da55` on macOS passed both products:
Spot delivered an advancing verified-range callback; USD-M delivered a
synchronized callback jointly with retained funding evidence. The smoke
uses the production provider and strategy caches, not account endpoints.
Run `cargo run --locked --release -p apexes-engine --example qualify_public_context`
on an eligible host. This does not substitute for a new authenticated pair.


## Final actual mainnet qualification (2026-12-10)

The account operator explicitly authorized the existing mainnet credential
for the restricted read-only test, and personally entered it into the local
macOS qualification process. No credential values or private account
amounts were retained in the evidence, committed to Git, or included in
issue comments. The dedicated read-only credential remains the recommended
procedure; permission independence is not claimed for this exception.
No order or account mutation was authorized or performed.

The native qualification pair passed against BTCUSDT Spot and linear USD-M
at executable source revision `62aca90415d38fa2e0cd5f1042674fbf8a71da55`
(binary SHA-256 `3b1fa53734311d76fe7882b3ed2d135396e58276a42748ffd377538f14d33fc0`).
The code and scripts are identical to the merged #1190 tree
(`a2e9bdaab1b08018dcc01065e93cbe0506a011b4`); the later PR commit adds only
documentation. All applicable CI checks passed on the exact #1190 head
`b77cfbc97111fae5633963bda2ee6b047729666a` (lint, test, Docker,
native-selection, CI Checks; native macOS matrix skipped by selection).
The native binary itself was built and run on the operator's Mac.

| Selected evidence | Spot | USD-M |
| --- | --- | --- |
| Native interval (UTC) | 04:46:31.755942–04:46:33.370360 | 04:47:03.263953–04:47:05.318940 |
| Exit / termination | 0 / selected_sources_observed | 0 / selected_sources_observed |
| Market events | 638 | 35 |
| Managed transport health, wallet and capital view | Passed | Passed |
| Current modeled rules / commission | Passed | Passed |
| Synchronized depth | verified_ranges | contiguous |
| Buy and sell depth cost estimates | Passed | Passed |
| Position risk | Not applicable | Passed |
| Long and short indicative funding scenarios | Not applicable | Passed |

The offline pair reviewer was rerun on the original retained files using
`--require-current-rules --require-capital-views --require-source-windows`,
with the independently recorded SHA-256 pins below and both reported exits
set to zero. It verified receipt consistency, complete selected-source
claims, capital views, current modeled rule comparisons and schema-3
acquisition windows on both products. It did not authenticate an exchange
signature or replay private account arithmetic. The original capture,
selections, public exchangeInfo bytes, redacted native receipts and independent
review remain in the operator's private directory
`~/.apexes/context-qualification/f0403-public-62aca904/capture/`
(directory mode 0700, review mode 0600). Reproduction uses the
[offline pair reviewer](../scripts/review_context_qualification.py) on those
exact files; no fresh account access is needed.

| Retained file | SHA-256 |
| --- | --- |
| capture.json | `a4fc0cb12293bdec3efd87438de0158160bd68d6c1b580645ca68c69707e9f17` |
| independent-review.json | `e9ca3733a0f62f3c89812099c3261755295714fa15fda5219783c79df12c741e` |
| spot-selection.json | `6beef197bd906bf214a6ed389d2401392d7776ce35531c4b3b4fb1fea889687b` |
| spot-receipt.json | `bcbdb9e9d44067db549c748b970a5d341a658a32cc6bcaa4a6932afddaf8397b` |
| spot-current-exchange-info.json | `ebcda281e2238553a86951f1efda78bdd7578cea67a720e878f8a4f4a0c8154c` |
| usdm-selection.json | `7c3ebcd3800b254f288ad9680f0c9d1db87b325116af31cf40b8d264af296d55` |
| usdm-receipt.json | `670c9126a744dd2ba855482f99517a5f28b993b79a97ceded4c07ab1e78839cd` |
| usdm-current-exchange-info.json | `b1ab4707a57e2f13649c673cae4f5f213f307201a5251f492b6229dd4ebdc1cd` |

The actual [historical BTCUSDT Spot observation](evidence/f0403-wayback-btcusdt-20230129/README.md)
from January 29, 2023 was independently sourced from the Internet Archive.
The native historical verifier was rerun on the retained original response
and CDX record and matched `native-review.json` byte-for-byte (SHA-256
`adbb3a85fb64cecb110633455a5cd163233b218250dc006c472825a343508df4`).
This establishes the selected point-in-time trading-rule provenance and
exercises the historical source verification path. Continuous effective
interval provenance for any specific historical replay remains a separate
selection-time requirement, not an inferred claim about every historical
period.

Together these retained actual observations and green implementation CI
qualify the selected F04.03 Context API scope of #253. Unavailable/unmanaged
values remain distinct; venue capital is not a claim of reconciled local
allocations. Production-session qualification, operator eligibility,
independent key permissions, exchange-origin authentication, complete
historical interval coverage, realized funding, local ledger reconciliation
and trading authorization remain outside this acceptance. Production
rollout and recovery drills remain governed by their own requirements.
