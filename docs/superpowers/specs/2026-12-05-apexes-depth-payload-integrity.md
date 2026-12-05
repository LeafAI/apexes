# F03.03 — Independently recomputed depth payload and manifest integrity

Part of #248. The existing selected paired journal, grid and availability
reviewers reconcile retained accounting and book structure, but their reports
deliberately do not claim to recompute collector payload hashes. This additional
review independently reproduces the normalized schema-v1 collector wire bytes
and checks all corresponding selected digests. It does not run the Rust replay.

## Offline review

```sh
python3 -B scripts/review_depth_payload.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

The entire paired selection, journals, instruments and qualified bundles
remain descriptor-pinned by the existing evidence-closure verifier. The
existing accounting, native-range, book reconstruction, grid and recorded
observation-support checks all remain prerequisites. No network or subprocess
is invoked by this review.

## Fixed wire contract

The encoder supports only the existing Binance normalized depth representation:
the externally tagged Depth event, fixed Rust structure order, ASCII instrument
symbol, exact Decimal strings, unsigned sequence labels, Boolean snapshot flag,
and chrono UTC seconds with optional canonical 3/6/9-digit fractional part.
Depth source_range is omitted when absent, with explicit nullable
previous_final inside a present range. The encoder preserves decimal scale and
array order; it does not sort events, normalize numeric precision, accept
alternate numeric representations, or silently discard unknown fields.
The cross-language golden fixture is checked against the actual Rust serde
output, including zero-scale and trailing-zero strings, the maximum decimal
coefficient, all timestamp precisions and the maximum unsigned sequence.
The supported format is intentionally narrower than general serde input.

## Digest reconstruction

For each ordered journal intent, hash the compact JSON array of exactly its
declared events. Compare against its payload_sha256 and reconcile the aggregate
event counts. Independently hash each event using its big-endian u64 byte-length
prefix and canonical bytes, matching the existing schema-v1 manifest framing.
Check the full ordered replay digest and every UTC-day partition digest, count,
stream identity and order. Include empty intervening days (the SHA-256 of an
empty byte stream). Require the manifest definition derived by qualify_export:
one depth stream, v1 identity, first observed day through the day following
the last observation, and exact capture run/source identifiers. Do not accept
other manifest schemas or identity policies.

Each hash is incremental. Limits on event count, level count, total canonical
payload bytes and partition count prevent unbounded reconstruction. A mismatch
or invalid canonical form refuses the entire selected pair; no partial positive
report is emitted. Reports retain only aggregate byte/count diagnostics and
the reconstructed replay digest, not raw payloads.

## Scope

This proves internal consistency of the selected normalized evidence under the
specified wire contract. It does not attest original exchange frames,
independent origin, omitted market events, historical instrument metadata,
clock synchronization, continuity, replay equivalence, or deployment readiness.
A party capable of replacing and consistently rehashing all selected inputs
can still supply a different internally consistent dataset; obtain the
expected pair digest from an independent trusted selection.

Ordinary CI runs the Python reviewer regressions and the Rust wire fixture.
The optional paired public capture workflow additionally retains a successful
payload-review.json artifact. No actual public capture is executed by the
synthetic tests. #248 remains in progress.
