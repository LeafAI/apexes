# 1.4.1 — Selected reconnect evidence contract review

Part of #236. The finite reconnect collector in #731 records separate
observations and startup traces in one bounded report. This independent
Python reviewer verifies the recorded local state machine and trade
accounting without initiating a connection or executing the collector.

## Selection

Keep the collector stdout as reconnect.json in a selected private
directory. Retain its actual process exit status separately, and obtain
the expected SHA-256 digest through an independent trusted selection.
Then run:

```sh
python3 -B scripts/review_alpaca_reconnect.py \
    --root evidence --sha256 "$EXPECTED_DIGEST" --exit-status "$EXIT_STATUS"
```

The existing bounded descriptor-pinned evidence reader verifies the exact
selected bytes and rechecks the descriptor, path and content before
returning. It refuses duplicate JSON object members, unsupported numeric
tokens, invalid report framing, unexpected fields and invalid claims.
The eight-MiB bound applies to the complete report, including LF.

## Startup and campaign policy

Reconcile the configured eight-second handshake timeout, two/four-second
startup delays, three-connection limit, phase vocabulary, monotonic
attempt offsets, failure classification and terminal admission status.
A zero-attempt trace is permitted only for a scope or busy refusal. A
failed transient final attempt must exhaust the startup retry budget.
Nonretryable failures cannot precede another attempt. A successful attempt
must enter the subscription phase. All nested trace durations must fit
inside the corresponding recorded subscription duration.

Review each epoch using the existing single-window reviewer. Require
unchanged scope, listing venues and requested bounds; verify the aggregate
configured trade and observation-duration limits even if fewer epochs
were used. Reconcile the outer monotonic epoch offsets and each nested
subscription/observation interval. Between epochs require the configured
two-second minimum delay after a transient admitted-stream failure.
A refused admission, normal window, unexpected EOF or nonretryable
stream failure cannot be followed by another epoch. Exhausting the
epoch limit is distinguished from an incomplete campaign.

Recompute the recorded number of readmissions and the campaign exit
status: at least one fresh admission and a final normally bounded
observation containing all selected symbols. A valid negative campaign
also passes offline contract review. Review success is not collection
success. Nested epoch statuses are derived for validation only, not
separately observed process exits.

## Retained observations

Reconcile every normalized trade, per-symbol summary, exact numeric
value and receipt ordinal using the existing observation contract.
Compare repeated IDs across epochs against their first normalized
record, without deduplication or merging of epochs. Report signed
adjacent wall-clock and source-time comparisons separately from recorded
monotonic delay intervals; clock regression is diagnostic, not a reason
to repair timestamps. Output only bounded summaries, not raw trades,
credentials or endpoint URLs.

## Verification and limits

Twenty-one new regressions cover positive and negative campaigns,
startup retry and timeout consistency, receipt refusal, aggregate
budgets, scope changes, duplicate IDs, timing, terminal transitions,
exit status, pinned-byte selection and redacted CLI refusal. The retained
wire fixture was emitted by the actual Rust loopback reconnect test
with fixture credentials and synthetic messages, not by a live provider.
It contains the two admitted epochs and three retained rows from that
test. No network is required for the offline regressions.

This verifies internal consistency of a digest-selected report. It
does not authenticate the exit status, independently prove that a
connection was made or restored, recover lost events, establish
deduplication, demonstrate rate-limit recovery or qualify live service
availability. Authorized live access and independent provenance
remain necessary before closing #236. No deployment is authorized.
