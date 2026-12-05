# Selected queue source coverage diagnostics (F03.02)

Issue #247 remains in progress. The source coverage reviewer builds on the
existing normalized receipt closure contract. The input directory and
selection digest are unchanged.

## Invocation

```sh
python3 -B scripts/review_queue_source_coverage.py "$selected_root" \
  --sha256 "$independently_selected_source_digest"
```

All six selected files are validated by the original closure reviewer before
the coverage diagnostics run. That reviewer holds the selected descriptors
open throughout both passes and performs final identity and exact-byte
rechecks before returning either result. No separately generated summary is
accepted as source evidence. The original closure CLI and default result
remain unchanged.

The diagnostic pass reuses the market receipt index and exact timestamp,
quantity and passive-side contracts. The existing bounded byte, row,
arithmetic and observation limits still apply. The additional work scales
with the retained rows and sample windows, with sorted timing distributions
and binary searches over timestamps. It does not scan the entire tape per
sample.

## Receipt timing coverage

The selected receipt interval runs from its declared start to its
inclusive end. Sample windows are acceptance-exclusive, horizon-inclusive,
as in the existing closure contract. For elapsed duration calculations
endpoint inclusion does not affect the measure.

Sample windows do not overlap. Their aggregate duration plus the leading,
intermediate and trailing outside-window durations must equal the complete
declared receipt duration. Report that fraction in reduced exact rational
form rather than floating point. Partition retained trade rows before the
first window, between windows and after the final window. A trade exactly
at acceptance is outside the window; a trade at its horizon is inside.
All rows must reconcile across these categories and the two sample cohorts.

Report the number of retained snapshots not selected for any sample and
the intervals between successive retained snapshots and trade rows.
These intervals describe selected evidence, not observed upstream loss.
Snapshot sequences may be absent and are not treated as a native continuous
sequence space.

## Training and holdout cohorts

The selected calibration boundary determines the existing training/holdout
partition. For each cohort retain aggregate counts and integer nanosecond
distributions of:

- Admission snapshot age, including equality at the configured maximum.
- Observation window duration and missing snapshot sequence fields.
- Retained trades, eligible and ineligible prints, empty windows, prints
  at the horizon and equal-timestamp adjacent rows.
- Time from acceptance to first print and final print to the horizon.
- Maximum retained-print and eligible-print gap within each window,
  including both endpoints. Empty windows contribute their whole duration.
- Maker-fill count, zero/full/multiple-fill samples, fills at the horizon,
  first-fill and last-fill offsets, and maximum recorded fill gap.

Eligibility uses the existing opposite-aggressor and price-at-or-through
limit rule, not an additional market model. Exact eligible volume and
observed maker-fill volume are aggregated without rounding. Timing
distributions have count, minimum, lower median and maximum; empty
distributions have null extrema and median. Zero is a valid interval for
simultaneous rows. These measurements do not infer exchange execution
latency, cancellations or queue position.

## Claims and remaining qualification

All original source closure non-claims remain false. Reported receipt
duration and outside-window prints do not establish true market coverage.
A long gap between prints may reflect an inactive market or unavailable
records; neither can be inferred from this receipt alone. The new reviewer
does not alter the fitted factor, training selection, holdout scores or
calibration gate.

Independent feed provenance, native update completeness, continuous order
lifecycle, real maker-fill evidence and empirical production calibration
remain required. No raw trade, order or fill identifiers are emitted.
Synthetic fixture tests are not production evidence.

## Validation

Tests cover partition and duration accounting, exact nanosecond arithmetic,
missing snapshot sequence, unused snapshots, empty windows, equal
timestamps, split maker fills, both passive sides, outside-window prints,
CLI refusal and mutation during diagnostics. They run in the existing
queue-calibration CI group alongside the standalone closure tests.
