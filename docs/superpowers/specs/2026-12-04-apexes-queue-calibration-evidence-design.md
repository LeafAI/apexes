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
