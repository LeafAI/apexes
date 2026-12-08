# Native deployment of the USD-M Futures demo operator (#825)

For CI-built Apple Silicon and Intel test artifacts, see the
[downloadable macOS workflow](2026-12-07-apexes-futures-demo-macos-artifact.md).

The source-tree Cargo wrapper remains available. A native deployment
instead stages the exact previously built operator binary together with
the offline reviewer and retention scripts. Native launch uses the
selected executable directly; it neither invokes Cargo nor looks up a
binary in PATH. It does not enable Spot, mainnet, automatic execution or
recovery. This is a local deployment path, not a signed release service.

For independently pinned verification of the complete installed package and
trusted-source launch, see the [installation integrity workflow](2026-12-08-apexes-futures-demo-install-integrity.md).

The [native action environment policy](2026-12-08-apexes-futures-demo-native-environment.md)
limits native children to the selected role and action credentials and
requires connection defaults to be configured explicitly in the role URL.

## Build and stage

Use the same architecture and operating system as the intended runtime.
In the reviewed checkout, with the pinned Rust toolchain installed:

    cargo build --release --locked -p apexes-engine --bin futures-demo-operator

Record the SHA-256 of that independently selected build. On macOS,
`shasum -a 256 target/release/futures-demo-operator` prints it. On Linux,
use `sha256sum`. Do not derive the trusted pin from an unknown staged
directory. The binary is platform-native, not cross-platform; macOS
Apple Silicon and Intel builds are separate. Python 3 and the runtime
system libraries remain prerequisites. The operator is not the Spot GUI.

From that same trusted checkout, choose a new private destination:

    python3 -B scripts/stage_futures_demo_native.py \
      --binary target/release/futures-demo-operator \
      --binary-sha256 REVIEWED_BINARY_SHA256 \
      --output "$HOME/.apexes/futures-demo-native-1"

Staging does not build or execute anything. It copies the selected bytes
and only the named reviewer/bundler scripts from the checkout. No
configuration, credentials, environment values, databases, source tree
or Cargo cache are copied. Files are owner-only and read-only, with the
native executable marked executable. The manifest is written last and
contains byte counts and digests. Record its digest independently if
retaining the installation provenance. An interrupted or incorrect
stage may leave an incomplete directory; use a fresh path after
inspecting the failure, never overwrite an existing install.

## Offline plan and native execution

Invoke the staged launcher explicitly with the independently selected
binary digest on every invocation:

    python3 -B "$HOME/.apexes/futures-demo-native-1/run_futures_demo_native.py" \
      --binary-sha256 REVIEWED_BINARY_SHA256 plan /absolute/path/demo.json

The action and every argument are forwarded unchanged. Relative plan
and strategy paths retain the native CLI's normal semantics (the
configuration path is relative to the caller, the strategy path is
relative to the configuration). No automatic action, plan confirmation,
credential selection or trading mode is added. The launcher does not
interpret operator stdout/stderr or convert the operator exit code.
It refuses missing/changed binary bytes, an incomplete installation and
unsafe executable permissions. Linux may execute the verified file
descriptor directly; macOS uses the checked private path. A trusted,
owner-controlled parent directory and checkout are required. This is
not a sandbox or defense against an attacker who can replace the
launcher itself or write to the install directory.

See the plan, setup confirmation, runtime preflight and execute
specifications for the exact role/credential pins and explicit flags.
Provision must still use a separately verified migration principal.
Native v4 installations include [fresh schema preparation](2026-12-08-apexes-futures-demo-portable-schema.md)
and retain the [portable initial grants workflow](2026-12-08-apexes-futures-demo-portable-grants.md);
its administrator action remains separate from the native operator.
The [portable read-only setup check](2026-12-08-apexes-futures-demo-native-setup-check.md)
retains both role inspections and preflight without exchange access.
runtime and observation require their own dedicated role and account.
Before any order-capable execution, first qualify offline plan and
prepare-execute, inspect the runtime role, and perform authorized
read-only observation. Do not automatically proceed on success: the
operator must explicitly choose execution, limits and feed/drain
policy. The installed Python reviewer/bundler scripts can retain and
recheck those outputs without the source tree.

Use the [native read-only recovery inspection](2026-12-07-apexes-futures-demo-native-recovery.md)
with the retained original plan after an ambiguous or armed exit.

There is no automatic restart, promotion, credential fallback or
ownership release. Runtime exit 3 retains armed ownership; exit 1 or
an ambiguous/interrupted process requires original-owner inspection.
A new installation does not change the old schema or owner state.

## Qualification boundary

The local tests use a fake executable and verify staging permissions,
exact bytes, argument/exit/stderr forwarding, no Cargo/PATH lookup,
pin mismatch, incomplete staging, and symlink/FIFO/hardlink refusal.
Hosted Linux CI also stages the real compiled binary and compares its
offline plan and preparation outputs with the original binary; missing
execution confirmations and wrong binary pins must refuse. No
authenticated exchange request or order is made by these tests.
Native macOS execution and authenticated Futures demo end-to-end
qualification still require the corresponding authorized environment.
