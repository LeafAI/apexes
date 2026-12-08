# Independently selected fresh-paper timer inputs and quiet replay (#252)

The existing offline timer review verifies a manifest, the scope, the
pending timer receipt, and optionally an independently exported archive
copy. It previously checked the original config and source digest
strings in the manifest without inspecting the original bytes.

The review now accepts optional `--config` and `--source` paths together
with the existing independent digest selections. It verifies bounded
exact bytes, applies the same configuration admission as the fresh
paper producer, and requires the original instrument scope to match
the retained scope. The source must be UTF-8. Without explicit replay
the review does not evaluate the selected source.

A new explicit `--qualify-quiet-replay` option additionally regenerates
the complete schedule using the selected Drift source, recorded
logical timer observation times and the existing pending receipt
qualification. Both original paths are required. A dedicated local
runtime supports the isolated interpreter. No gateway is contacted,
no order is submitted, and no storage/recovery operation is authorized.

The entire selected transcript must be market-free before replay.
Market callbacks can change the interpreter and depend on the actual
ledger and strategy context. A mixed transcript is not eligible for
this mode: replay with fabricated market context would not establish
equivalence. Structural review remains available for mixed transcripts.
The existing independent receipt and optional archive selection checks
are still required. A validly re-pinned but different schedule, source
capacity or due batch is refused.

Example (all five digest arguments are independently retained pins):

    apexes-paper-timer-review --capture-dir /private/timer-run \
      --manifest-sha256 MANIFEST_PIN --config-sha256 CONFIG_PIN \
      --source-sha256 SOURCE_PIN --scope-sha256 SCOPE_PIN \
      --receipt-sha256 RECEIPT_PIN --config /private/config.json \
      --source /private/strategy.drift --qualify-quiet-replay

The report adds `selected_input_bytes_verified` and
`quiet_timer_replay_verified`. Both are false for the original
structural-only invocation. Input verification is not a claim that a
strategy compiled or ran; quiet replay establishes only the recorded
timer due batches and exact pending schedule, not market decisions,
upstream coverage, external custody, or future recovery authorization.

Targeted tests cover independent file selection and tampering, shared
producer configuration validation, scope mismatch, malformed and
oversized sources, exact schedule regeneration, altered pending
deadlines and source schedules, optional archive review, explicit
CLI argument admission, and rejection of market-containing evidence
for quiet replay. Existing real loopback WebSocket producer tests
remain unchanged. Actual externally selected gateway/service and
mixed-market historical-context replay qualification remain open.
