# F03.02 — Selected queue calibration evidence and reproduction

Refs #247. The existing offline Rust queue-calibration CLI fits a
single isolated visible-queue factor on training data and evaluates
the selected factor once on holdout. This slice does not change that
model, infer real maker labels or promote a factor into settings. It
makes a calibration run reproducible against selected input and
executable bytes, and keeps structural review distinct from execution.

## Run

Build a trusted executable from a reviewed revision. Make a private,
singly linked copy: Cargo may hard-link its target binaries.

```sh
cargo build --locked -p apexes-backtest --bin queue-calibrate
umask 077
mkdir -p evidence
install -m 0700 target/debug/queue-calibrate evidence/queue-calibrate
```

Select the exact input and binary digests before running. For synthetic
CI the versioned repository fixture is the input. For recorded data
the operator must separately qualify the source and labels; the
caller-declared evidence class is never treated as independent proof.

```sh
python3 -B scripts/qualify_queue_calibration.py qualify \
  --binary evidence/queue-calibrate --binary-sha256 <selected-binary-sha256> \
  --input observations.json --input-sha256 <selected-input-sha256> \
  --output evidence/selection
```

The output directory must not already exist. The selected input is
copied byte-for-byte to private temporary storage for each invocation;
the binary receives no account environment, no stdin and only the input
path. Each invocation has a 120-second limit and an 8 MiB output-file
limit. The wrapper bounds input to 32 MiB, executable to 512 MiB,
observations to 10,000, and factor grid to 1,001 entries. It validates
binary identity and digest before and after execution. The executable
and host are trusted: environment restriction is not sandboxing.

Two identical successful CLI results are required before publishing
the input, report and exclusive selection marker; successful
qualification additionally reviews the retained bytes and re-executes
the CLI. A failed run may leave an incomplete directory or an ambiguous
marker; do not use a marker from a failed invocation. Keep incomplete
directories private for diagnosis and never reuse them.

## Review

Save the reported selection SHA-256 separately in a trusted location.

```sh
python3 -B scripts/qualify_queue_calibration.py verify evidence/selection \
  --sha256 <trusted-selection-sha256>
```

Review pins the selected directory and file identities, checks the exact
input/report digests and closed selection schema, and checks report
metadata, the input factor grid and chronological training/holdout split,
holdout order IDs, observation times and label quantities, prediction
quantity bounds, score counts and training tie-breaking. Timestamp
comparison preserves nanosecond ordering and accepts equivalent offsets;
the wrapper uses explicit RFC3339 clock-field ranges and does not accept
leap seconds. Structural review does not execute the model, recompute
all numeric scores or prove the source's data is valid.

To re-execute the model with the separately trusted exact executable:

```sh
python3 -B scripts/qualify_queue_calibration.py verify evidence/selection \
  --sha256 <trusted-selection-sha256> --binary evidence/queue-calibrate
```

The binary must match the recorded SHA-256 and the resulting report must
match byte-for-byte. Retain the original executable separately if exact
replay is required later; a rebuild may not produce the same bytes.
No executable is loaded automatically from the evidence directory.

## CI and limits

The ordinary CI tests the wrapper deterministically using the existing
synthetic input fixture and a subprocess stand-in; a separate step uses
the actual Rust CLI, checks the synthetic factor 0.5, and retains input,
report, marker and review results. The real executable is not uploaded
as an artifact. These checks demonstrate reproducibility and structural
binding, not independent provenance, empirical maker-fill calibration,
statistical identification, production readiness or permission to trade.
A recorded label alone is not evidence of a real maker execution.
F03.02 remains in progress pending recorded data and qualification.

## Independent bounded numerical review

A separate standard-library reviewer compares the selected report to
exact rational arithmetic over the input's market observations. Unlike
the structural review, it recomputes every candidate's training score,
the selected factor's holdout score, and all holdout visible queue,
eligible volume and predicted quantity values. It does not execute the
selected binary or access market/order services.

```sh
python3 -B scripts/review_queue_calibration_numeric.py evidence/selection \
  --sha256 <trusted-selection-sha256>
```

The three selected file descriptors remain pinned from before parsing
through the final sequential streaming digest checks (also used by the
existing structural/reproduction reviewer). This detects observable
identity or byte changes, not an atomic or adversarial filesystem
snapshot. Use private quiescent evidence directories.

The numerical review validates full causal snapshots with sorted positive
depth, a passive limit within retained depth, consistent venue/symbol,
snapshot age at nanosecond precision, strictly post-acceptance and
nondecreasing trade times, unique trade identifiers across partitions,
known aggressors and observed fills bounded by quantity and eligible
trade volume. It rejects unknown nested fields and incremental source
ranges on full snapshots. Both sides use at-or-better visible liquidity
and opposite-side, price-eligible prints; other prints are validated
but excluded. It computes the isolated model's predicted quantity as
the eligible volume left after the scaled visible queue, capped at the
order quantity. All quantity intermediates must be exactly representable
by a 96-bit coefficient with scale at most 28. Values requiring rounding
in a quantity operation are outside this reviewer's deliberately
restricted domain; their refusal does not imply the Rust CLI is wrong.

The three fractional score means are compared with fixed absolute
tolerance 1e-20, since the CLI uses finite precision Decimal division
and accumulation rather than rational arithmetic. Counts and holdout
quantities must agree exactly. The structural reviewer still enforces
the CLI's reported training tie rule. The numerical receipt separately
reports the exact rational minima count, candidates within twice the
score tolerance of the exact minimum, and whether the selected factor
is an exact minimum. A reported minimum within that band may differ
from the exact rational minimum; this is not bit-for-bit Rust rounding
verification. The band is not a statistical confidence interval.

This optional review limits factor/sample work to 250,000 combinations,
market rows to 250,000, and rational numerators/denominators to 4096
bits. It also inherits the existing input, report, factor and sample
limits. Unsupported evidence is refused without emitting row data or a
positive receipt; do not weaken bounds to force qualification.

Ordinary CI runs deterministic mutation and exact-domain tests, then
uses the actual Rust CLI's retained synthetic selection to produce an
additional numeric review artifact. A successful comparison does not
attest the selected executable, validate labels against a venue,
prove an empirical queue model, qualify a live setting or authorize
trading. The existing exact-binary replay remains a separate check.

## Exact fit geometry and fixed baseline diagnostics

The optional diagnostic report uses the same pinned selection and fully
validated rational arithmetic grid. It does not change the model, select
another factor, execute a binary, or access market/order systems.

```sh
python3 -B scripts/review_queue_fit_diagnostics.py evidence/selection \
  --sha256 <trusted-selection-sha256>
```

For quantity q, eligible volume t, visible ahead v and supplied label y,
the algebraic prediction is min(q, max(0, t - v*f)), with f in [0,1].
The reviewer intersects each observation's closed exact-fit interval with
[0,1]. A zero label requires f >= t/v, a full label requires
f <= (t-q)/v, and a partial label fixes f = (t-y)/v. With zero visible
ahead, the prediction is constant: either all factors fit or none do.
The intersection over a partition is reported as a closed interval or
null when no common exact fit exists. A feasible rational point need not
be a configured grid factor or exactly representable as Rust Decimal.
This is an algebraic diagnostic, not a continuous optimization or
execution of an off-grid model. Individual feasibility does not imply
a common factor.

For training the report enumerates exact grid minima and factors within
the existing numeric rounding band, the next distinct loss gap (null
for a flat grid), and the selected factor's excess loss. For each of
training and holdout it separately records fill-label composition,
individual fit categories, shared exact-fit geometry, factor-insensitive
observations, mean endpoint span, selected prediction error direction and
signed error. It compares the unchanged training-selected factor with
two predefined endpoints: no visible queue (0) and full visible queue
(1). Differences are selected loss minus baseline loss; negative values
favor the selected factor on that partition. Only the training-selected
factor and these two fixed baselines are scored on holdout; holdout
geometry is descriptive and must not be used to tune a replacement.

Fractions are reduced signed numerator and positive denominator strings,
rather than approximate decimal displays. The diagnostics inherit the
selected input and rational work bounds and additionally bound the three
score passes per observation. The selected file descriptors remain
pinned through all calculations and final sequential digest checks.
CI retains the diagnostic report from the actual synthetic CLI output.
Neither a zero error nor a unique algebraic fit is statistical
identification, independent source coverage, empirical validation or
authorization to trade. F03.02 remains in progress.

## Strict CLI evidence admission and resource budgets (#247)

The standalone `queue-calibrate` binary now reads a single regular-file
JSON document through a 32 MiB byte budget (one extra byte detects
overflow). Its dedicated decoder rejects unknown and repeated fields
at every object level, requires the known aggressor side and trade ID,
and validates fixed-decimal strings and original JSON number tokens
without converting through binary floating point. Scientific notation,
out-of-range coefficients, excessive scale, and unsupported decimal
syntax are refused instead of rounded. Timestamps require an explicit
RFC3339 offset, at most nine fractional digits, and no leap second.
Full snapshots must not contain a non-null incremental source range;
omitted or null ranges and optional sequence values remain supported.
The ordinary core market-event serialization contract is unchanged.

Both direct typed calibration callers and the CLI check at most 10,000
observations, 1,001 factors, 250,000 factor/sample combinations and
250,000 total depth/trade rows before fitting. Metadata, order IDs and
trade IDs are limited to 1,024 characters and must be nonblank and
NUL-free. The CLI alone imposes the raw byte and 8 MiB encoded report
budgets, and refuses an invalid input without emitting positive output
or printing user-provided paths or malformed field contents. A failed
output write can still interrupt emission; check the process status.
The regular-file check is not an adversarial filesystem pin; use the
existing selected-evidence reviewer for descriptor-pinned verification.

The original fixture report, model, factor tie rule and holdout split
remain unchanged. The CLI input domain is intentionally narrower than
generic serde input; the offline exact numeric reviewer may also refuse
quantity operations that would require rounding. These limits establish
bounded input admission, not empirical maker-label integrity or a
deployment decision.

Run `cargo test --locked -p apexes-backtest --test queue_calibration_admission`
and the existing `queue_calibration` tests. Regression coverage includes
nested schema mutations, raw decimal and timestamp precision, source
range rejection, typed work budgets, bounded I/O and CLI refusal.
