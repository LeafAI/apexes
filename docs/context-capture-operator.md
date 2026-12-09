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

Have an independent reviewer record the manifest and original file
pins in the authorized evidence channel. From the same reviewed
checkout, run the paired offline reviewer with
`--require-current-rules`, the two selections, two receipts, two public
responses, their independently retained pins and the two actual native
exit codes as described in [context-qualification.md](context-qualification.md).
Reviewing a partial pair must not turn it into a complete one. This
driver checks callback receipt consistency and the current-rule byte
binding, but does not replace the independent modeled-rule comparison.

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
