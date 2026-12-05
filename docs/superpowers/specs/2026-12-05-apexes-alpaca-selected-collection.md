# 1.4.1 — Selected Alpaca IEX collection and retained receipts

Part of #236. The bounded Rust collector and independent offline
observation/startup/reconnect reviewers now have a common selected
collection envelope and manual qualification workflow. Ordinary PR
CI runs synthetic contract tests and never invokes the live provider.

## Manual qualification

The Alpaca selected IEX qualification receipts workflow must be
dispatched explicitly on a trusted revision with authorized data-feed
credentials. Configure the repository secrets APEXES_ALPACA_KEY_ID and
APEXES_ALPACA_SECRET_KEY first. Select single or reconnect mode. Both
use NASDAQ:AAPL,NYSE:IBM, 30 seconds and 1,000 trades per epoch; reconnect
allows at most three epochs. No external connection is forced to fail.
A normal first window is negative evidence for the reconnect experiment,
not a failed ordinary subscription.

The workflow builds the locked release collector before exposing
credentials, passes only those two credential environment variables
to the child, and uses no credential-bearing command-line arguments.
The fixed executable is invoked once with no shell or wrapper retry.
The Rust collector retains its own existing bounded startup and
reconnect policies. No request is made merely by enabling the workflow.

The same wrapper can be used locally on a trusted POSIX host with the
credentials explicitly supplied in the environment:

```sh
cargo build --locked --release -p apexes-market-data-usequity --bin alpaca-observe
python3 -B scripts/qualify_alpaca_collection.py collect \
  --root evidence --binary target/release/alpaca-observe --mode single
```

Use a fresh root under a private trusted parent. For reconnect use
--mode reconnect --epochs 3. Bounds can be selected explicitly on the
CLI and are checked before invocation.

## Selection and validation

The wrapper hashes the selected executable before and after execution.
It uses an explicit wall timeout derived from the admission and observation
budgets, bounded redirected streams, private temporary files and a fresh
private evidence directory. The child environment excludes unrelated
credentials. Only valid normalized JSON reports are retained; arbitrary
stderr, malformed output, timeouts and pre-report failures are not
published as receipts. No raw exchange frames are retained.

A single receipt includes observation.json and startup.json from the
same invocation. A reconnect receipt contains reconnect.json with its
nested startup traces. A strict selection.json binds mode, exact scope
and bounds, executable digest label, original process exit status and
every required report digest. The manifest is written last. The
independent review reopens and pins all selected leaves and checks the
same single-epoch or campaign contract, including startup admission
agreement and invocation bounds. It needs neither executable nor
credentials:

```sh
python3 -B scripts/qualify_alpaca_collection.py review \
  --root evidence --sha256 "$EXPECTED_SELECTION_DIGEST"
```

Obtain the expected selection digest through a separately trusted
selection. A valid negative collection exits 1 but retains a reviewable
receipt; offline review exits 0 for either valid result. A refused
collection or review exits 2 and emits only a fixed diagnostic.
The workflow compares the collection review and independent offline
review, uploads only reviewed evidence, and then requires a positive
collection. It retains valid negative evidence before failing the gate.

## Limits

The wrapper assumes the selected binary and parent directory are trusted.
Before/after hashing does not authenticate the executed code or protect
against a hostile concurrent writer. The exit status is recorded by the
local wrapper, not independently authenticated. A digest-selected report
does not prove external source provenance, completeness, actual market
availability, gap-free reconnection or production authorization.
Artifact access and retention must comply with the operator's data
license. No live workflow was dispatched in synthetic validation.

Sixteen regression tests use local synthetic child executables, verify
both modes, negative receipts, bounds, credential environment isolation,
binary and selected-leaf changes, timeout, output limits, and redacted
refusal. #236 remains in progress until genuine authorized evidence
and independent qualification are available.
