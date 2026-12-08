# Downloadable macOS Futures demo operator test builds (#825)

The existing native source build and staging workflow remain available.
For PRs touching the dedicated operator, packaging, reviewers or selected
build inputs, the ordinary CI workflow now also builds the actual native
operator on two GitHub-hosted macOS 15 runners: Apple Silicon (arm64)
and Intel (x86_64). These are two jobs within the same workflow run, not
a second independently triggered workflow. Unrelated changes and
post-merge pushes intentionally skip this expensive matrix.

The selector compares the first parent of the PR's tested merge commit
to its candidate tree using NUL-delimited paths and no rename inference.
The stable CI Checks job requires the selector to succeed and the native
matrix to succeed when selected, or be skipped when not selected. The
Linux lint, test and Docker gates are still required. A selected native
job that fails, is cancelled, or is skipped does not pass the gate.

## Qualification and retained artifacts

Both architectures run native staging and archive regressions, compile
the actual pinned Cargo binary with debug information disabled, and
verify the runner's native architecture. The build is a development
binary, not a release-optimized package or a performance qualification.
The qualification helper independently runs the original and staged
binary with fictional offline plan input and compares exact plan and
prepare-execute stdout. It then creates the distribution archive, installs
it into a new private directory, and repeats the exact comparisons with
the actual reinstalled launcher. An execute action without the mandatory
confirmations must refuse. The job never uses authenticated exchange
credentials or submits any order.

A successful job retains two files in its architecture-specific Actions
artifact for 14 days:

* futures-demo-operator.tar: a bounded, uncompressed tar with the native
  binary and only the existing allowlisted offline tools and manifest.
* receipt.json: the artifact format, architecture, tested candidate
  commit, workflow run ID and attempt, archive size/hash, exact binary
  and manifest hashes, platform version, build profile, and explicit
  offline-only qualification outcomes. The receipt is also in CI logs.

The receipt records the tested candidate merge commit, which is not
necessarily the PR head or eventual master merge commit. Confirm the
workflow run, source and corresponding successful job when selecting
a build. This is not a signed release, notarized installer, universal
binary or cryptographic build attestation. A downloaded archive and
receipt from the same untrusted source do not establish trust.

## Install on macOS

Use `uname -m` on the target machine to choose arm64 or x86_64. Select
the artifact from the independently reviewed CI run and retain the
archive and native binary SHA-256 pins from the trusted job evidence.
Download/extract the GitHub artifact envelope; retain the inner tar
unchanged. Use Python 3 and the installer script from a separately
trusted checkout (it imports the existing stage helper):

    python3 -B scripts/package_futures_demo_macos.py install \
      --architecture arm64 \
      --archive /path/to/futures-demo-operator.tar \
      --archive-sha256 REVIEWED_ARCHIVE_SHA256 \
      --binary-sha256 REVIEWED_NATIVE_SHA256 \
      --output "$HOME/.apexes/futures-demo-native-ci-1"

Do not reuse an installation directory. The installer checks the exact
archive bytes, the thin 64-bit Mach-O executable header and explicit
architecture, a strict member allowlist, regular member types,
normalized metadata, member sizes, independently pinned native digest
and canonical manifest before creating a destination. It copies only
those verified files, preserves restrictive modes, and writes the
completion marker last. It never calls tar extractall, follows archive
links, executes downloaded bytes, resolves credentials, or overwrites an
existing installation. Do not treat this as a sandbox against a hostile
local owner. A matching archive hash is necessary but not sufficient to
authenticate the source.

Launch an offline plan with the same independently selected binary
digest and the new installed launcher:

    python3 -B "$HOME/.apexes/futures-demo-native-ci-1/run_futures_demo_native.py" \
      --binary-sha256 REVIEWED_NATIVE_SHA256 plan /absolute/path/demo.json

The installer does not bypass macOS security policy, code signing or
quarantine. If platform policy refuses the binary, use the trusted
local source-build path rather than disabling host protections.
The archive contains no database configuration, credentials, strategy,
Cargo cache, or operating-system installer. Version 4 archives include [fresh schema preparation](2026-12-08-apexes-futures-demo-portable-schema.md)
and retain the separately selected PostgreSQL grant SQL
and [portable administrator helper](2026-12-08-apexes-futures-demo-portable-grants.md).
Version 4 additionally includes the [read-only initial setup check](2026-12-08-apexes-futures-demo-native-setup-check.md).
Earlier v1 artifacts require the original checkout-based procedure. Follow the native and
runtime-grants specifications before any authenticated observation or
explicit order-capable action. Native offline qualification is not
authenticated demo end-to-end qualification; mainnet remains unavailable.

The [installation integrity workflow](2026-12-08-apexes-futures-demo-install-integrity.md)
uses the independently selected manifest and binary digests from the CI
receipt to verify and launch the complete installed package.
