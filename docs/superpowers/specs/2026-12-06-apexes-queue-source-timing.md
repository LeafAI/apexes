# Selected queue source timing diagnostics (F03.02)

Issue #247 remains in progress. The offline source timing reviewer extends
the existing six-file normalized source closure with a fixed-factor prefix
comparison. It reuses the source selection and existing numerical admission
contracts, without adding an input format or modifying the simulation.

## Invocation

Retain the original source-selection.json digest separately from the
selected source directory, then run:

```sh
python3 -B scripts/review_queue_source_timing.py "$selected_root" \
  --sha256 "$retained_source_selection_digest"
```

All six files are descriptor-pinned through source reconciliation,
diagnostics and final byte rechecks. No network access is required.
The selected factor is the original training-selected factor verified by
the numerical reviewer; no alternative holdout factor is evaluated.

## Prefix contract

For every selected order window, the reviewer scans eligible retained
prints in chronological order and groups maker fills by exact normalized
nanosecond timestamp. At each distinct fill timestamp it compares
cumulative recorded filled quantity against two tape prefixes:

- Strict: eligible volume with timestamps strictly before the fill group.
- Inclusive: eligible volume at or before the fill group.

Eligibility follows the existing passive side and limit-price predicate.
The same-time group is never assigned an invented ordering between the
independent source records. Multiple fills at one timestamp form a single
comparison group. For each prefix, the fixed model subtracts the original
visible quantity multiplied by the selected factor, floors at zero and
caps at the accepted order quantity.

Each comparison falls into one of five mutually exclusive categories:
below strict, equal strict, between strict and inclusive, equal inclusive,
or above inclusive. A degenerate equal-bound interval uses equal strict.
A recorded fill above the inclusive tape prefix is reported as a timing
deficit, not rejected solely because of timing. The original horizon
quantity and maker-label admission rules still apply.

The scan consumes each selected eligible print and fill once, with exact
bounded arithmetic. Its final tape and fill totals must reconcile with
the independently checked horizon quantities. Existing source row and
numerical work limits apply. No interpolation or matching is performed.

## Output and limitations

Training and holdout are separately summarized, each with an overall and
two passive-side cohorts. Empty cohorts and unfilled orders have explicit
zero counts and null timing extrema. Counts and quantities reconcile
across sides and against the selected source closure. Timing quantities
are relative to recorded acceptance and never interpreted as exchange
execution latency. The report emits no order, trade or fill identifiers
or absolute record timestamps.

This diagnostic does not establish cross-source clock alignment,
matching trade/fill identities, actual queue position, continuous order
lifecycle, independent provenance, completeness or empirical calibration.
A deficit does not prove feed loss; a surplus does not prove a valid
fill. Neither simulated prefixes nor normalized receipt agreement
authorize deployment or live trading.

The offline tests cover nanosecond ties, multiple fills at a timestamp,
both passive sides, eligibility, cumulative deficits, zero fills, capped
predictions, exact reconciliation, redaction, descriptor mutation and
CLI refusal. Synthetic fixtures do not establish empirical evidence.
