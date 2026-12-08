# Independently pinned native installation integrity (#825)

The native launcher verifies the actual binary SHA-256 on every
invocation. It now also verifies the exact completed installation
inventory, the bytes and sizes of all support files, and the canonical
manifest. This includes the packaged administrator SQL, evidence
reviewers, workspace helpers, and the launcher itself.

No package format change is needed: the v4 manifest already records
the required hashes and byte counts. An older installed launcher
does not acquire the stronger checks by itself. Use the reviewed
source checker and pinned launch route, or stage a fresh installation
from the updated checkout.

## Select the independent pins

Retain both the binary and installation manifest SHA-256 values from
separately trusted build/staging evidence. For a macOS artifact, retain
the CI receipt for the independently selected commit, run, attempt,
architecture and archive; install using the corresponding archive
and binary pins. The manifest digest in that selected receipt is
the additional installation pin.

Do not generate a replacement pin from a suspected modified
installation or treat a locally self-consistent manifest as proof of
trusted provenance. The checker cannot authenticate its own source,
prove a publisher signature, or establish the current venue state.
Run it from the separately trusted reviewed checkout.

## Verify without executing native code

    python3 -I -B scripts/run_futures_demo_native.py \
      --verify-install "$INSTALL" \
      --binary-sha256 "$BINARY_SHA256" \
      --manifest-sha256 "$MANIFEST_SHA256"

This is an offline inspection. Both independent pins are required;
no action may be supplied. No installed Python source is executed,
no native binary is launched, and no credential, database or
exchange connection is required.

The selected private directory must contain exactly the native
executable, the allowlisted read-only support files and the completion
manifest. The checker refuses symlinks, hardlinks, special files,
unexpected inventory, unsafe permissions, oversized files, duplicate
or noncanonical JSON, mismatched sizes or digests, and detected
changes while inspecting the selected members. The receipt contains
the selected digests, reconstructed file records and explicit false
authorization/provenance claims.

Keep the installation directory separate from workspace/evidence
outputs; invoke Python helpers with -B to avoid creating bytecode
cache files inside the private installation. Do not repair or delete
unexpected members automatically. Inspect the original installation
and stage a new one when appropriate.

## Independently pinned product launch

Use the trusted checkout's existing explicit Futures selector with
the additional manifest pin:

    scripts/run-testnet.sh --product binance-usdm-demo \
      --native-install "$INSTALL" --binary-sha256 "$BINARY_SHA256" \
      --manifest-sha256 "$MANIFEST_SHA256" plan "$CONFIG"

Both pins are prefix-only selection options. The trusted source
launcher checks the complete installation before native exec,
without interpreting the installed Python launcher. Exact argument,
working-directory, exit-code and action-scoped environment semantics
are preserved. No Cargo or Spot fallback occurs.

For an already trusted installed launcher, the existing binary-only
command remains supported; its upgraded implementation also checks
the actual support-file digests and canonical manifest, but without
an independent manifest pin it establishes only local consistency.
It does not establish support-code provenance. Directly executing an
installed Python script requires trusting that script before launch.

The native executable still enforces all explicit action admission,
role, owner, plan, contract and confirmation checks. Verification
does not reserve ownership, authorize trading or imply authenticated
demo qualification. Linux uses the verified executable descriptor
where supported; Darwin uses the checked private pathname. Both
require a trusted owner-controlled installation and parent directory.
This is not a sandbox against a malicious same-user process.

## Qualification

Unit and product dispatch tests cover independently pinned verification,
digest drift in every support file, rewritten manifests, malformed JSON,
unsafe files and permissions, unexpected inventory, size bounds and
the trusted launch route bypassing the installed Python launcher.
The actual native qualification also verifies a staged installation,
compares manifest-pinned plan output with the original compiled
operator, rejects a wrong manifest pin and a modified SQL member
through both product routes, restores only its disposable fixture and
re-verifies the exact record. The same qualification runs against
the reinstalled macOS archive on both architectures in hosted CI.
