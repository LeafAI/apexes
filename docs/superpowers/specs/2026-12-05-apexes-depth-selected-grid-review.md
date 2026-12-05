# F03.03 — Selected instrument grid review for paired depth

Part of historical dataset qualification, issue #248. The existing pinned
paired-depth journal and book review reconstructs each normalized order book,
but deliberately does not establish alignment with a selected tick or lot size.
This separate offline review adds a stricter, exact selected-grid contract.

## Reproduction and trust boundary

```sh
python3 -B scripts/review_depth_grid.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

Supply a separately trusted selection digest. The reviewer reuses the pinned
pair closure and validates both market instruments, normalized events, journal
accounting and book reconstruction. Each market uses its own selected
instrument.json. Metadata is passed from the existing pinned read into the
instrument-aware bundle callback, not reopened by filename later. The two
market closures remain pinned through final verification, including both
instrument files. The old journal and book entry points retain their existing
contracts.

## Exact numerical admission

Tick size, lot size, multiplier, prices and quantities are admitted in the
bounded exact decimal domain used by the existing book reviewer. Every
normalized price must be a positive integral multiple of the selected tick
size. Every quantity must be a nonnegative integral multiple of the selected
lot size; snapshots require positive quantities. Zero-quantity incremental
deletions still require aligned prices. No rounding or tolerance is used.
An increment with no level rows is distinct from an explicit invalidation.
The existing market identity, ordering, continuity, level count and book
reconstruction bounds still apply.

The selected multiplier is retained as exact metadata but is not used to
infer settlement value, contract equivalence or cross-market exposure.
The output uses strings for potentially large integer grid units and
exact rational metadata, avoiding floating-point conversion.

## Reconciliation and report

For each market, report the selected grid, snapshot/increment/invalidation
counts and row-free increments. All normalized level rows are partitioned
by book side, event kind, and the cross-product of the two. Each partition
must reconcile to the total count, positive/deletion count, extrema and
sum of input quantities. Deletion counts must agree with reconstructed
book deletion and absent-deletion operations.

The input-row quantity sum includes repeated absolute depth updates and
must not be interpreted as volume, retained liquidity, or execution.
Empty groups have null extrema; deletion-only groups have no positive
quantity extrema.

For each reconstructed synchronized segment, report its exact minimum
and maximum spread in ticks and its final best bid/ask price ticks and
quantity lots. The final spread must lie within the reconstructed extrema.
These are selected-grid units, not a cross-market spread comparison.

## Qualification and limitations

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
    -s scripts -p test_review_depth_grid.py -v
```

Ordinary CI runs the deterministic tests; the opt-in paired public capture
workflow also retains the grid report for a successful capture. A selected
grid mismatch fails that review rather than silently normalizing the data.
Reviewing a fixture does not establish that its instrument metadata
matches exchange rules at the time of capture. Historical exchange
metadata attestation, genuine collector evidence, independent reference
coverage and empirical replay qualification remain open. No deployment
or order authorization is given. Issue #248 remains in progress.
