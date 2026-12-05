# 1.4.1 — Opt-in Alpaca IEX trade subscriptions

Refs #236. The unconfigured US-equity provider still refuses subscription;
the separate `AlpacaIexProvider` needs explicitly supplied market-data
credentials. No new gateway registration, environment discovery, account
signup, live trading enablement or production default is introduced.

The implementation follows Alpaca's documented JSON WebSocket protocol:
- [Streaming market data](https://docs.alpaca.markets/us/docs/streaming-market-data)
- [Real-time stock data](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data)
- [Market data plan coverage](https://docs.alpaca.markets/us/docs/about-market-data-api)

The fixed TLS endpoint is `wss://stream.data.alpaca.markets/v2/iex`; no
user-selected destination receives credentials. This is the Investors
Exchange feed, not the discontinued IEX Cloud service or consolidated
SIP data. Use an account with entitlement to this feed. Credentials
are explicit constructor inputs and are not printed or serialized by
the provider; this is not a credential custody or rotation implementation.

## Selected scope and lifecycle

A single subscription per provider (including its clones), with 1–30
distinct uppercase alphanumeric USD equity symbols, multiplier one,
and configured Nasdaq or NYSE listing venues. Other listing tapes and
punctuated symbols are outside the first increment. The server must
acknowledge exactly the selected trades and automatic correction and
cancel/error channels, and no other channels. Each handshake is bounded
to eight seconds; transient startup transport failures retry at most
twice, after 2 and 4 seconds. Authentication, entitlement, rate/connection
limits and protocol failures do not auto-retry.

A WebSocket message is limited to 256 KiB and at most 1024 records.
A complete batch is checked before emission, with no background queue.
Prices are parsed from the original JSON token without binary-float
conversion; only positive fixed decimal representations that fit the
native Decimal are admitted. A positive integer share count is required.
The source timestamp is UTC, at most nanosecond precision, not receipt
time. No inferred aggressor side. Source exchange V (IEX) and listing
tape C/A must match the selected listing identity. Core Venue represents
the configured instrument listing/routing venue, **not** execution venue;
the trade ID has a V: prefix to preserve the execution source. IDs are
not guaranteed globally unique. Conditions are validated for basic
bounded representation but not used as trading eligibility flags.

`subscribe_trades` exposes a fallible stream with a terminal failure
once, then EOF. After disconnect, timeout, corrections, cancels/errors,
or invalid/unselected data it must stop; the legacy MarketDataProvider
interface maps that termination to EOF with a redacted warning. The
caller must drop/exhaust the stream before a new subscription. Reconnect
after admission is explicit: a new epoch does not promise replay,
deduplication, gap recovery or continuous coverage. A quiet market may
hit the 180-second message wait; do not interpret it as proof of venue
outage. Do not automatically reopen after rate/entitlement failures.
No correction reconciliation, NBBO, quote/book or bar support is
introduced; do not treat the limited source as an executable consolidated
price feed.

## Verification

```sh
cargo test --locked -p apexes-market-data-usequity -- --test-threads=1
```

Deterministic tests cover exact wire values and timestamps, admission,
acknowledgement and redaction, real local WebSocket handshake and batching,
explicit reconnect, terminal correction, no retry on rate-limit or auth
refusal, and bounded startup retry. They use synthetic credentials and
local fixtures. Live Alpaca credentials, entitlement, source observations,
actual upstream throttling, reconnect and production suitability remain
unqualified. No provider-side claim of completeness or profitability.

## Bounded explicit observation command

For an operator with authorized Alpaca data access, the standalone
`alpaca-observe` binary records one bounded subscription attempt. Inject
`APEXES_ALPACA_KEY_ID` and `APEXES_ALPACA_SECRET_KEY` through the
operator's existing secret environment, not command-line arguments.
Do not paste credentials into issue comments, shell history or evidence.

```sh
cargo build --locked -p apexes-market-data-usequity --bin alpaca-observe
umask 077
target/debug/alpaca-observe 60 1000 NASDAQ:AAPL,NYSE:IBM > observation.json
status=$?
sha256sum observation.json
```

The three positional arguments select observation duration (1–600
seconds after admission), count (1–10,000 trades) and an explicit comma
separated listing-venue/symbol scope (1–30 distinct symbols). The
existing bounded startup retries precede that observation window.
Select the limits before connecting. The adapter's idle timeout may end
a quiet window earlier. No order placement, automatic subscription after
termination, gateway modification or deployment configuration occurs.

The command emits one bounded JSON report (at most 8 MiB) including a
redacted admission failure or the actual selected normalized trades,
in receipt order. Per-symbol counts, first/last and min/max source
timestamps, and counts of strictly regressing source timestamps are
computed without sorting or dropping duplicate trades. Each trade
retains a local ordinal and monotonic elapsed nanoseconds since admission.
The elapsed value describes when the observation loop received the
normalized event, not wire-arrival time or network latency. Wall times
and monotonic intervals remain separate. Raw exchange frames, trade
conditions and a proof of complete exchange coverage are not retained.

The first duration limit, count limit, terminal stream failure or
unexpected EOF stops the selected observation. The command releases the
stream rather than silently reconnecting. An exit status of zero means
a normal limit was reached and every selected symbol appeared at least
once. Nonzero status with a complete JSON report is valid negative or
partial evidence (including no observations, missing selected symbol,
admission or stream failure); invalid configuration, missing/malformed
credentials or I/O failure may produce no complete report. Always retain
exit status along with the exact bytes and verify that output is complete.
Do not treat a report as evidence that the credential or listing identity
is independently attested. The command's positive status is not a
qualification or trading-authorization gate.

Synthetic stream tests cover timing, order and precision, per-symbol
summaries, partial results, failures and output bounds, plus a real
loopback subscription with correction termination. CLI refusal tests
never use live credentials. Real upstream access, throttling behavior,
source identity and independent provenance still require operator
qualification. This increment leaves issue #236 in progress.

## Selected offline normalized observation review

An operator can independently select the exact observation bytes and
recorded process exit status, and review both without network access or
credentials. Keep the original output named `observation.json` inside
a private evidence directory. Use the separately retained digest and
exit status rather than regenerating either from the evidence:

```sh
python3 -B scripts/review_alpaca_observation.py \
  --root evidence --sha256 "$EXPECTED_SHA256" --exit-status "$OBSERVE_STATUS"
```

The reviewer holds the selected directory and regular file descriptors
through all validation and final content rechecks. It refuses symlinks,
hardlinks, changed bytes, duplicate JSON keys, malformed output,
unsupported versions and unknown fields. It limits the input to the
producer's 8 MiB, requires its final LF and enforces the explicit symbol,
duration and count bounds. A complete selected report with exit code 1
can represent meaningful negative evidence; it is never promoted to a
successful observation. Other process exit statuses and incomplete
output do not satisfy this report contract.

It independently reconstructs every selected symbol's count, first,
last, minimum and maximum source timestamp and strict regressions from
the retained ordered records. It checks contiguous local ordinals,
nondecreasing monotonic elapsed nanoseconds, matching listing venue,
IEX-prefixed uint64 trade IDs, exact positive native decimal prices,
positive uint64 integral shares and absent aggressor side. Source time
is reconstructed to nanoseconds, not rounded to Python datetime
microseconds. The review accepts canonical UTC timestamps in four-digit
Gregorian years, with the producer's 0/3/6/9 fractional-digit forms.
It reports wall-clock deltas separately without treating wall-clock
regression as monotonic failure.

The stop reason, observed-symbol completeness and supplied exit status
must agree with the producer's completion semantics. In particular,
admission refusal cannot contain observations; count limits require
the exact configured count; duration limits cannot end before the
selected duration. Terminal failure, unexpected EOF or an incomplete
symbol set must be reported with exit status 1.

For each symbol the review additionally reports equal-source-time
transitions, first and last local elapsed nanoseconds, exact minimum
and maximum normalized prices, recorded share totals (including
repeats) and trade-ID reuse. Repeated IDs are classified against their
first normalized observation within that symbol, not treated as
globally unique or deduplicated. A matching normalized record is not
a proof of a retransmission; a differing record does not establish
a source correction. No inferred exchange volume or price return.

The deterministic regression suite tests exact timestamp and decimal
bounds, ordered records, scope, stop/exit consistency, repeated IDs and
selected-byte refusal. It uses synthetic normalized records and does
not contact Alpaca. The review validates the recorded contract, not
the authenticity of the exit status, independent execution, raw wire
provenance, source completeness, continuity or deployment readiness.
Issue #236 stays in progress.

## Selected subscription-epoch comparison

The offline epoch reviewer permits a bounded comparison of two to four
separately retained observation reports for the same explicit symbol and
listing-venue scope. It is intended to support an operator's explicit
reconnect/refusal investigation. It does not start, reconnect or retry a
subscription, or require a successful epoch. In particular, do not use
this command as an instruction to reopen a refused or rate-limited
subscription; follow the provider's access and retry requirements.

Prepare a private evidence directory with fixed paths:

```text
evidence/
  epochs.json
  epoch-01/observation.json
  epoch-02/observation.json
```

An optional third or fourth epoch uses the same numbered path convention.
Each observation file contains the original bounded producer JSON, not a
regenerated report. Retain its original exit status and SHA-256 independently.
Write an explicit version-1 manifest with the following fields (replace the
placeholder digests with the separately retained values):

```json
{
  "schema_version": 1,
  "kind": "alpaca_iex_selected_epochs",
  "epochs": [
    {"epoch": 1, "sha256": "FIRST_SELECTED_DIGEST", "exit_status": 1},
    {"epoch": 2, "sha256": "SECOND_SELECTED_DIGEST", "exit_status": 0}
  ]
}
```

The manifest and each producer file must end with LF. Select the manifest
digest independently and review:

```sh
python3 -B scripts/review_alpaca_epochs.py \
    --root evidence --sha256 "$EXPECTED_MANIFEST_SHA256"
```

The reviewer pins all selected child directories and files before parsing
the first observation and holds their descriptors through final digest checks. The manifest is at most 4 KiB;
each producer file is at most 8 MiB and 10,000 rows. Duplicate digests,
arbitrary paths, changed symbol or listing scope, malformed reports,
mismatched exit statuses and replaced evidence are refused. No files are
discovered automatically. The existing single-observation contract is
validated independently for every selected epoch.

For each adjacent manifest entry, record the signed difference between the
previous recorded end wall time and the next subscription start, and
classify it as advanced, equal or regressed. Neither wall timestamps nor
the supplied manifest order establish the real elapsed reconnect delay.
Per-symbol source-time boundaries use the last and first retained record
in receipt order, as well as the previous maximum and next minimum.
An overlapping source-time range is not proof of replay or continuity;
missing observations retain null boundary values.

Cross-epoch ID accounting compares each normalized record with the first
occurrence of its ID within the same selected symbol. A repeat in the
first occurrence epoch is counted separately from rows repeating the ID
in later epochs. A later record is classified as matching or differing
from that first normalized source timestamp, price and quantity. IDs
are not compared across symbols, and no deduplication, fill inference,
retransmission attribution or correction reconciliation is performed.
The per-epoch row counts and totals must reconcile exactly. First-seen ID
counts and a sparse origin-to-later-epoch matrix reconcile repeated rows
without moving an ID's origin after a later occurrence. Distinct-ID counts
across matrix cells are not additive when an ID appears in several epochs.

A report ending in a failure remains negative evidence even if a later
selected report appears complete. Failure classes, including access and
rate refusals, and the next report's admission and completion are
reported separately. No claim of a successful actual reconnect,
rate-limit recovery, raw wire provenance, continuity, source completeness
or deployment authorization is made.

Ordinary CI runs the deterministic selected-epoch regression suite.
Real upstream access and independent reconnect/rate-limit qualification
still require separately authorized operator observations. Issue #236
remains in progress.

## Credential-free startup attempt traces

The optional `AlpacaIexProvider::subscribe_trades_with_startup_trace`
returns the same fallible stream or failure together with a
`StartupTrace`. The original subscription interface remains unchanged.
The trace comes from the actual admission path, not a second probe.
The observer also exposes `observe_with_startup_trace`, returning the
existing observation report and the trace from the same admission.

An explicit CLI flag writes a separate JSON trace followed by LF to stderr.
For example, with the existing explicitly configured credentials:

```sh
umask 077
alpaca-observe 30 100 NASDAQ:AAPL,NYSE:IBM --startup-trace \
    > observation.json 2> startup-trace.json
```

The optional trace is emitted only after a completed observation call
(including a recorded admission failure). Stdout retains the existing
version-1 observation schema; completion and exit status retain their
existing meaning. Argument or credential validation failures occur before
subscription and produce the existing redacted diagnostic instead of a
trace. A process interruption or output failure can leave incomplete files;
retain and check the original exit status. Do not treat stderr as valid
trace JSON without parsing and checking the kind/schema. Ordinary CLI use
without the flag does not emit the trace.

A trace contains zero to three attempt records, monotonic elapsed
nanoseconds relative to the call start, a fixed terminal failure class
(or null), and whether subscription admission succeeded. Each record
contains its one-based ordinal, last entered handshake phase (connect,
greeting, authentication or subscription), start/end elapsed time, failure
class (or null on admission), and configured delay before the next attempt
(or null on the final attempt). The eight-second total handshake timeout
and 2/4-second backoff policy are unchanged. Scope and busy refusals occur
before connection attempts. Authentication, entitlement, rate-limit,
slow-client and protocol failures never schedule a retry, even after an
earlier transient failure. A phase identifies where local processing
stopped; it does not establish what was received or committed remotely.

The trace contains no credentials, endpoint, symbol names or arbitrary
remote error strings. The adapter records only bounded local observations;
the trace neither authenticates execution nor establishes source
completeness, reconnect continuity, trading eligibility or deployment
authorization. Successful admission is not a completed market observation.
Dropping/cancelling an in-progress call produces no completed trace.
No retry after an admitted stream's terminal failure is introduced.

Deterministic and isolated loopback regressions cover invalid scope,
busy provider clones, admitted streams, HTTP rate refusal, phase-specific
protocol/access failures, the two configured retries, retry exhaustion,
terminal refusal after retry, timeout and unchanged receipt format.
The public network is not required by these tests. Hosted workspace
CI runs the Rust integration and unit tests. Real API credentials,
market hours, exchange access and independent upstream verification
remain prerequisites for full qualification of #236.
