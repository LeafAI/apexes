# Explicit testnet product selector

Issue #825. The source-tree operator entrypoint now has two explicitly
separated routes. Legacy calls with no product flag continue to use the
Binance Spot Testnet GUI and preflight.

## Commands

From a trusted Apexes source checkout:

```sh
scripts/run-testnet.sh --check
scripts/run-testnet.sh --product binance-spot-testnet --check
scripts/run-testnet.sh --product binance-usdm-demo --help
scripts/run-testnet.sh --product binance-usdm-demo plan /private/plan.json
```

The product flag must come first. Only `binance-spot-testnet` and
`binance-usdm-demo` are available. Neither the environment nor a strategy
extension selects a product. Spot flags such as `--check` and `--strategy`
are not Futures actions. The Futures route never enters the Spot preflight,
provisions the Spot database, starts the Spot market-data gateway or opens
the Spot GUI. An absent or unsupported action refuses; the product flag
alone never starts trading.

The source route is equivalent to selecting `--source` and forwards the
explicit action and arguments to the existing source-pinned operator
wrapper. It builds/runs through Cargo. A trusted source checkout and toolchain
are required; Cargo can see the action's selected environment. For
credential-bearing actions prefer the independently pinned staged binary.

## Native route

Stage the exact native executable with the existing native deployment
workflow, independently retain its SHA-256, and then select both explicitly:

```sh
scripts/run-testnet.sh --product binance-usdm-demo \
  --native-install /private/native-install --binary-sha256 "$PIN" \
  plan /private/plan.json
```

The directory and launcher must be private, owner-controlled and regular,
with no symlink at either selected path. The staged loader remains trusted
local code and enforces the independent binary digest and completed
installation. Native mode does not invoke Cargo, search PATH for a different
binary, download anything, or fall back to source/Spot. The original caller's
working directory, arguments, stdout, stderr and exit status are preserved;
in particular exit 3 retains its original armed-ownership meaning.

Use the existing operator's full action syntax and confirmations, for example
`prepare-execute CONFIG ...` with the independent product, owner, runtime
database and exact-plan pins and bounded execution settings. The selector does
not supply any confirmation, infer bounds or make `execute` implicit. Review
the plan and preparation first. Mainnet Futures remains unavailable.

## Environment separation

The selector removes Spot and other legacy Apexes credentials and generic
network/database aliases from Futures children. The selected action receives
only its dedicated Futures variables:

| Action | Dedicated variables allowed |
| --- | --- |
| plan, prepare-execute | none |
| inspect-db | selected migration or runtime database URL |
| provision | migration database URL |
| inspect-recovery, check-runtime | runtime database URL |
| observe, audit-recovery, execute | runtime database URL and demo API key/secret |

Future bounded income/history audit commands use the same runtime and demo
account permission boundary; older operators still refuse unknown actions.
The source/native operator owns full action admission, not the environment
selector. No environment values are printed. Spot children do not inherit
the separate demo variables. This is application routing, not a sandbox of
the user's arbitrary shell environment or build tools.

## Qualification

Offline tests exercise the actual top-level and source wrappers with a fake
Cargo command and an actual staged loader running a fixture executable.
They verify exact argument forwarding, relative paths with spaces, explicit
product and native selection, strict independent pinning, action-specific
environment, no fallback, legacy Spot checks, missing/private installation
refusals and status preservation. Existing macOS selection covers these
files. Linux and both macOS CI architectures also route the actual compiled
native operator through this selector: plan and prepare-execute must match
direct invocation byte-for-byte; unconfirmed execution/recovery and the
wrong native pin must refuse.

No exchange credentials, database ownership, authenticated demo trading,
mainnet Futures, or release qualification are established by these tests.
