# Paired read-only context capture (F04.03)

Use this workflow only from an eligible, authorized host and a dedicated
unprivileged operating-system account. Obtain separately provisioned
read-only HMAC credentials for Spot and USD-M. Do not use a production
trading key or work around geographic, account or venue restrictions.
Never paste credentials into issue comments, chat, logs, or this repository.

The capture driver orchestrates the current native
`apexes-context-qualification` binary; it does not download, build,
authenticate, or authorize a binary or exchange credential. Select a
reviewed revision containing both current exchange-rule retention
(#1154) and the restricted read-only gateway (#1156). Those changes must
actually be present in the selected revision; the old binary does not
supply the required current-rule envelope and will not qualify here.
Use the full reviewed checkout for the Python scripts and their
PostgreSQL fixture helpers.

## Prepare inputs

Build the selected native binary in a trusted build environment before
acquiring any credentials. Independently record the exact Git revision,
binary SHA-256 and both selection file SHA-256 values. Select the
instruments and exact quantity using the documented selection schema in
[context-qualification.md](context-qualification.md). Do not calculate
trusted pins from untrusted candidate artifacts at verification time.
Use distinct Spot and USD-M selections; the USD-M selection includes a
hypothetical funding-boundary quantity.

Install PostgreSQL's local server tools and Python 3 on the authorized
host. The selected executable must be runnable from a private temporary
directory (including local native-library availability); a no-exec
temporary filesystem will fail rather than weakening the boundary.
Choose a new destination in a private directory on the host. Run:

```sh
umask 077
python3 -B scripts/capture_live_context_pair.py \
  --mainnet-read-only \
  --revision "$SELECTED_GIT_REVISION" \
  --binary ./target/debug/apexes-context-qualification \
  --binary-sha256 "$SELECTED_BINARY_PIN" \
  --pg-bindir "$(pg_config --bindir)" \
  --spot-selection spot-selected.json --spot-selection-sha256 "$SPOT_SELECTION_PIN" \
  --usdm-selection usdm-selected.json --usdm-selection-sha256 "$USDM_SELECTION_PIN" \
  --output private-context-capture
```

The driver validates both input selections, copies and hashes the pinned
executable and creates a new private destination before asking for a key.
Each product is prompted separately without terminal echo; the credentials
are passed only through the native child's minimal environment. Ambient
database, proxy, credential and loader configuration is not forwarded.
The operator is still responsible for OS-level credential isolation:
environment variables may be observable to the same OS account or a
privileged local process. The driver is not a secret manager and does
not prove that the exchange has disabled trading permission on the key.

Each invocation uses a fresh disposable socket-only PostgreSQL cluster
and a private scratch directory. The previous cluster is stopped before
the other product's credential prompt. The qualifier's stdout and public
response are size-bounded, each process has a ninety-second deadline,
and diagnostics are not forwarded. A timed-out or interrupted process
is killed before cleanup. The driver never retries or switches networks
on an eligibility refusal. No live exchange call is made by the offline
tests or the synthetic PostgreSQL fixture.

## Retention and review

The destination is exclusive (mode 0700); retained files are mode 0600.
The two original selections are preserved, followed by the valid exact
native receipt and exact public exchangeInfo bytes for each successful or
partial observation. `capture.json` is written last and records selected
revision and binary pin, per-product receipt/response/selection pins,
local process exit status, start/end times, and explicit negative
qualification flags. It never contains key values, private account
amounts, or native error bodies. It is an operator capture claim,
not independent authentication of origin, revision, key permissions,
host eligibility or historical data.

Exit 0 means both selected native claims were complete and their
redacted receipts and public response byte bindings were retained.
Exit 2 means both receipts were retained but at least one was partial.
Exit 1 means a refusal or failed/incomplete capture: do not treat
an absent receipt as zero or complete. A successful product can be
retained independently of failure in the other product. An interrupted
prompt or failure writing the manifest can leave an incomplete directory;
do not reuse it or infer success from individual filenames. The original
diagnostics are intentionally not retained. Use a new directory for any
authorized subsequent attempt.

Before retaining a receipt, the capture driver now recomputes the
modeled current rules from the original public response bytes using
the same exact-decimal comparison as the offline reviewer. A valid
digest alone is insufficient: mismatched symbol, status, product,
duplicate row or filter, tick size, step size or selected quantity
is refused before either receipt or response is retained. This is an
operator-side consistency check, not an independent source review.

Have a separate reviewer retain the original manifest pin, original
selection pins, selected executable pin and Git revision through the
authorized evidence channel. Copy the seven original files to an
isolated review directory without modifying their contents.

### Review the complete retained bundle

Use the offline bundle reviewer to check the capture manifest and all
six associated files together:

```sh
python3 -B scripts/review_context_capture_bundle.py \
  --capture /trusted/retained-pair \
  --capture-sha256 "$SELECTED_CAPTURE_SHA256" \
  --revision "$SELECTED_REVISION" \
  --binary-sha256 "$SELECTED_BINARY_SHA256" \
  --spot-selection-sha256 "$SELECTED_SPOT_SHA256" \
  --usdm-selection-sha256 "$SELECTED_USDM_SHA256" \
  --require-capital-views \
  --output /trusted/review.json
```

The reviewer requires exactly these seven files:

- `capture.json` (the independently pinned canonical manifest);
- `spot-selection.json`, `spot-receipt.json`,
  `spot-current-exchange-info.json`;
- `usdm-selection.json`, `usdm-receipt.json`,
  `usdm-current-exchange-info.json`.

Files must be bounded singly linked regular leaves, with no symlink
substitution. The reviewer retains the checked descriptors while
reviewing the entire bundle and checks for changes before returning.
Keep the review input protected from concurrent hostile modification;
this is not a filesystem sandbox. Output is exclusive and must be
outside the capture directory. Do not generate trusted pins by
re-hashing a candidate bundle after it has been received.

The reviewer compares the recorded executable and revision to the
independently retained values, verifies exact selection and receipt
and rule-response bytes, replays the modeled rule comparison, checks
product identity, native reported exit and termination consistency,
receipt schemas, capital claims and nonoverlapping attempt intervals.
It recomputes the paired summary and refuses unknown fields, false
qualification claims, incomplete file inventory and substituted
evidence. The report is redacted, and the original capture is not
changed.

Exit 0 means both native source claims are complete and the whole
retained bundle is internally consistent with its selected evidence.
Exit 2 means a consistent retained pair with partial source claims.
Exit 1 means refusal and no successful review output. With
`--require-capital-views`, a missing capital claim on either product
is refused even if its older receipt is otherwise complete. Omit this
flag only when reviewing older or deliberately partial evidence; it
does not upgrade their claims. Always require complete source claims
and both capital-view claims for new closure evidence.

The reviewer does not independently observe the native process exit,
authenticate the executable build, host, exchange account, source
origin or historical publication, or reconcile local positions.
For separately retained receipts without a complete capture manifest,
use the lower-level paired reviewer in
[context-qualification.md](context-qualification.md), with independently
pinned public responses and both strict flags. Do not treat that review
as verification of the operator capture bundle.

Neither current exchange metadata nor a successful paired observation
establishes contemporaneous historical rule publication or effective
continuity. Separately obtain and authenticate the historical archive
evidence under the [historical archive custody workflow](historical-rule-archive-custody.md).
Only submit a full F04.03 completion claim when those independent
requirements and applicable CI are satisfied.

## Reproduce the offline campaign

```sh
APEXES_CAPTURE_FIXTURE_PG_BINDIR="$(pg_config --bindir)" \
  python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
    -p test_capture_live_context_pair.py -v
```

The synthetic executable tests the exact pinned executable boundary,
separate credential environments, independently selected bytes,
exclusive evidence retention, partial/refused/oversized/tampered results,
timeouts, and real isolated PostgreSQL startup and cleanup. In the
PostgreSQL fixture, each invocation verifies an empty database and
creates a probe table that must not exist in the other product's database.
All credentials and responses in this fixture are invented. No fixture
result can be used as genuine exchange evidence.

The bundle reviewer tests also execute the selected synthetic capture
binary end to end and then review its actual retained output, with
manifest and file mutation, independent pin substitution, wrong product,
interval and completeness claims, correctly rehashed but inconsistent
rule data, extra/missing files, symlink and hardlink substitution,
legacy schema and partial receipt cases. The CLI is tested for exclusive
output and no stdout on refusal. Run them with the existing reviewer
suite:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p 'test_review_context*.py' -v
```

## Combined selected F04.03 evidence package

For a completion review, retain the current two-product bundle alongside
the separately selected historical Spot rule evidence. Use
`scripts/review_context_evidence.py` to independently recheck the original
inputs rather than combining two candidate-produced success reports. The
selection is a separate, independently pinned JSON record (schema 1).
For example, its field inventory is:

```json
{
  "schema_version": 1,
  "kind": "selected_f0403_context_evidence",
  "revision": "<selected 40-character Git revision>",
  "current": {
    "capture_sha256": "<original manifest pin>",
    "binary_sha256": "<selected native executable pin>",
    "spot_selection_sha256": "<independent Spot selection pin>",
    "usdm_selection_sha256": "<independent USD-M selection pin>"
  },
  "historical": {
    "from": "2026-01-01T00:00:00Z",
    "until_exclusive": "2026-01-02T00:00:00Z",
    "verifier_sha256": "<independently selected historical verifier pin>",
    "slices": [
      {
        "selection_sha256": "<original V2 selection file pin>",
        "declaration_sha256": "<original archive declaration pin>",
        "response_sha256": "<original historical response pin>",
        "rule_sha256": "<domain-separated V2 rule commitment>",
        "collector_key_sha256": "<trusted collector SPKI pin>",
        "reviewer_key_sha256": "<trusted reviewer SPKI pin>",
        "custody_reference": "archive/inventory-identifier"
      }
    ]
  }
}
```

Replace the illustrative timestamps with the independently selected
historical review interval; it must cover the intended historical use,
not merely a convenient subset. Every digest is lowercase hexadecimal
SHA-256. Up to 32 independently selected archive slices are supported.
The ordered declarations must partition the exact half-open selected
interval with no gaps, overlaps, duplicates or unselected extensions.
Each slice must include the exact current Spot symbol and base/quote
pair, but its historical rules need not equal today's values. The
declared historical interval must end before the current observation
starts. Exact current response bytes cannot be reused as historical
evidence. These checks establish a consistent **declared** interval
partition, not authenticated effective continuity or event coverage.

The archive directory contains exactly one numbered subdirectory per
selected slice (`000`, `001`, etc.). Each contains the original
`selection.json`, `declaration.json`, `response.json`,
`collector.pub`, `collector.sig`, `reviewer.pub`, and `reviewer.sig`.
Use the two-role signing workflow in
[historical-rule-archive-custody.md](historical-rule-archive-custody.md).
Never retain private signing keys or extra files in this inventory.
Supply the separately selected trusted native historical verifier.

```sh
python3 -B scripts/review_context_evidence.py \
  --selection /trusted/selected-evidence.json \
  --selection-sha256 "$EVIDENCE_SELECTION_PIN" \
  --capture /trusted/current-pair \
  --archives /trusted/historical-slices \
  --verifier /trusted/build/verify-historical-rule-source \
  --output /trusted/evidence-review.json
```

The reviewer requires complete current source and capital-view claims,
rechecks the exact retained capture, replays each native historical
comparison and both role signatures, and checks the current bundle again
before publishing an exclusive redacted report. Keep all selected input
directories immutable during review; bounded regular-file checks are
not a hostile-filesystem sandbox. Output must be outside the evidence
directories. No exchange calls are made. Exit 1 refuses an incomplete,
partial, inconsistent or unverifiable package without a successful
stdout report; exit 0 records the consistency of the selected package.

The report commits to the current review, every historical receipt,
custody review and independent selection. It explicitly leaves actual
production readiness, source origin, publication time, effective
continuity, historical event coverage, local capital reconciliation,
independent operator identity, verifier build provenance, CI results,
feature closure and trading authority unverified. Reviewers still need
actual authorized source observations, independently authenticated
archive provenance and green applicable CI before claiming F04.03
completion. A synthetic fixture or a consistent set of signed claims
cannot establish these facts.

The combined test suite uses synthetic current observations and a
synthetic native historical verifier with actual Ed25519 signatures.
The existing separate native Rust verifier tests continue to cover
the modeled-rule comparison. Run the combined regression suite:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p 'test_review_context*.py' -v
```
