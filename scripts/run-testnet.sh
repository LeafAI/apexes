#!/usr/bin/env bash
# Product selector. Default: Binance Spot TESTNET launcher + console.
# Futures demo requires an explicit product and operator action; no fallback.
#
#   scripts/run-testnet.sh                          # check, build the latest code, open the app
#   scripts/run-testnet.sh --check                  # check existing DB and build; provision nothing
#   scripts/run-testnet.sh --strategy FILE.drift    # pre-fill the Spot launcher
#   scripts/run-testnet.sh --product binance-spot-testnet --check
#   scripts/run-testnet.sh --product binance-usdm-demo --help
#   scripts/run-testnet.sh --product binance-usdm-demo plan CONFIG.json
#   scripts/run-testnet.sh --product binance-usdm-demo --native-install DIR --binary-sha256 SHA256 [--manifest-sha256 SHA256] plan CONFIG.json
#
# Every run rebuilds the release binaries from the current source first
# (`cargo build --release`: a no-op of a second or two when nothing changed, a
# minute or so after a code change). A failed build stops the script, so it can
# never start binaries that do not match the source. A session or gateway that
# is already running keeps the code it was started with; the script warns about
# those, and never stops them.
#
# --strategy takes a path to any readable file (relative paths are taken from
# where you run this, not from the repository). It only fills the Launcher's
# "Strategy file" box; you still press Launch, and can change it there. Without
# it the launcher starts with deploy/strategy.example.drift.
#
# Reads your testnet HMAC key from ~/.apexes/binance.yaml:
#
#   testnet:
#     hmac-sha256:
#       api-key: ...
#       secret-key: ...
#
# The values are exported only into this script's own environment (for the app
# and the processes it starts) and are never printed.

set -euo pipefail
# Never trace secret-bearing shell expansions, even under bash -x.
set +x

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG="${APEXES_BINANCE_CONFIG:-$HOME/.apexes/binance.yaml}"
CHECK_ONLY=0
STRATEGY=""

fail() { echo "ERROR: $*" >&2; exit 1; }
ok()   { echo "  ok  $*"; }
usage() { sed -n '2,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' | sed '$d'; }

# The product must be the first option, never inferred from a config,
# credential, environment setting, strategy extension, or failure.
PRODUCT=binance-spot-testnet
case "${1:-}" in
  --product)
    [ $# -ge 2 ] && [ -n "$2" ] || fail "--product needs an explicit product"
    PRODUCT="$2"; shift 2 ;;
  --product=*)
    PRODUCT="${1#--product=}"; shift ;;
esac
case "$PRODUCT" in
  binance-usdm-demo)
    command -v python3 >/dev/null || fail "python3 is required for the Futures demo selector"
    exec python3 -I -B "$ROOT/scripts/run_testnet_futures_demo.py" "$@" ;;
  binance-spot-testnet) ;;
  *) fail "unsupported product; select binance-spot-testnet or binance-usdm-demo" ;;
esac

# Spot never receives the separate demo account or database variables.
# The legacy Spot preflight below still performs its own pinned key read.
while IFS= read -r variable; do
  case "$variable" in
    APEXES_FUTURES_DEMO_*) unset "$variable" ;;
  esac
done < <(compgen -e)

# Arguments are checked before anything is started or any credential is read,
# so a typo costs nothing.
while [ $# -gt 0 ]; do
  case "$1" in
    --check) CHECK_ONLY=1 ;;
    --strategy)
      [ $# -ge 2 ] && [ -n "$2" ] || fail "--strategy needs a file path"
      STRATEGY="$2"; shift ;;
    --strategy=*)
      STRATEGY="${1#--strategy=}"
      [ -n "$STRATEGY" ] || fail "--strategy needs a file path" ;;
    -h|--help) usage; exit 0 ;;
    *) fail "unknown argument: $1 (try --help)" ;;
  esac
  shift
done

if [ -n "$STRATEGY" ]; then
  [ -e "$STRATEGY" ] || fail "strategy file not found: $STRATEGY"
  [ -f "$STRATEGY" ] || fail "strategy path is not a file: $STRATEGY"
  [ -r "$STRATEGY" ] || fail "strategy file is not readable: $STRATEGY"
  # Absolute, because the engine is started from another directory.
  STRATEGY="$(cd "$(dirname "$STRATEGY")" && pwd)/$(basename "$STRATEGY")"
fi

echo "Apexes testnet launcher"

# 1. Credentials: one pinned read, no key fragments in diagnostics.
PREFLIGHT="$ROOT/scripts/spot_testnet_preflight.py"
command -v python3 >/dev/null || fail "python3 is required"
command -v psql >/dev/null || fail "install the PostgreSQL client (psql)"
# An inherited exported variable must not turn a local assignment into
# an environment export to subsequent clock, database or build children.
unset KEY_PAIR API_KEY API_SECRET APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET
KEY_PAIR="$(python3 "$PREFLIGHT" credentials "$CONFIG")" || fail "invalid private Testnet credential file (mode 0600 required)"
API_KEY="${KEY_PAIR%%$'\n'*}"
API_SECRET="${KEY_PAIR#*$'\n'}"
unset KEY_PAIR
[ "${#API_KEY}" -eq 64 ] && [ "${#API_SECRET}" -eq 64 ] || fail "invalid Testnet credential pair"
ok "private Testnet HMAC credential file validated (not authenticated)"

# 2. Public Testnet reachability and safe clock bound, before service changes.
SKEW="$(python3 "$PREFLIGHT" clock)" || fail "cannot establish a safe Binance Testnet clock sample; check connectivity and sync the clock"
ok "Binance Testnet clock offset ${SKEW} ms within uncertainty bound"

# 3. PostgreSQL: --check must never start a service or create a database.
if ! python3 "$PREFLIGHT" database-ready; then
  [ "$CHECK_ONLY" = 0 ] || fail "local apexes_live database is not ready; --check will not provision it"
  command -v nc >/dev/null || fail "nc is required to check the local listener"
  if ! nc -z -w 2 localhost 5432 2>/dev/null; then
    echo "  ..  Postgres not running; starting it with docker compose"
    command -v docker >/dev/null || fail "Postgres is not running and docker is not installed"
    docker info >/dev/null 2>&1 || fail "docker is not running"
    (cd "$ROOT" && APEXES_NETWORK=testnet docker compose up -d postgres) >/dev/null
    for _ in $(seq 1 30); do
      nc -z -w 2 localhost 5432 2>/dev/null && break
      sleep 1
    done
    nc -z -w 2 localhost 5432 2>/dev/null || fail "Postgres did not come up on localhost:5432"
  fi
  EXISTS="$(python3 "$PREFLIGHT" database-exists)" || fail "cannot verify local database inventory"
  if [ "$EXISTS" = no ]; then
    # Only provision the default managed deployment; the actual CREATE
    # goes to the same localhost endpoint the GUI will use.
    command -v docker >/dev/null || fail "create apexes_live in your local PostgreSQL first"
    CONTAINERS="$(docker ps --format '{{.Names}}')" || fail "cannot inspect local Docker containers"
    grep -qx apexes-postgres <<<"$CONTAINERS" || fail "create apexes_live in your local PostgreSQL first"
    python3 "$PREFLIGHT" database-create || fail "could not create isolated apexes_live database"
  fi
  python3 "$PREFLIGHT" database-ready || fail "local apexes_live database connection failed"
fi
ok "default local apexes_live database and role verified"

# 4. Binaries: always built from the current source ---------------------------
# An existing binary says nothing about whether it matches the source (it was
# once launched stale after a code change), so cargo decides every time. When
# nothing changed this is a quick no-op.
BIN="$ROOT/target/release"
command -v cargo >/dev/null || fail "cargo is not installed or not on PATH; it is needed to build the latest code (https://rustup.rs)"
echo "  ..  building the latest code (cargo build --locked --release; quick when nothing changed)"
if ! (cd "$ROOT" && cargo build --locked --release -p apexes-engine -p apexes-market-data-gateway -p apexes-ui); then
  fail "the build failed, so nothing was started (running old binaries against new source is exactly what this stops). Fix the errors above and run again."
fi
for b in apexes-operator apexes-engine apexes-market-data-gateway; do
  [ -x "$BIN/$b" ] || fail "$BIN/$b is missing after a successful build"
done
ok "release binaries built from the current source"

# A process started before the rebuild keeps running the old code.
python3 - "$BIN" <<'PY'
import os, re, subprocess, sys, time

bin_dir = os.path.realpath(sys.argv[1])
names = ("apexes-operator", "apexes-engine", "apexes-market-data-gateway")
binary_mtime = {n: os.stat(os.path.join(bin_dir, n)).st_mtime for n in names}


def seconds(etime):
    days, _, rest = etime.rpartition("-")
    parts = [int(p) for p in rest.split(":")]
    while len(parts) < 3:
        parts.insert(0, 0)
    return int(days or 0) * 86400 + parts[0] * 3600 + parts[1] * 60 + parts[2]


now = time.time()
stale = []
out = subprocess.run(["ps", "-axo", "pid=,etime=,comm="], capture_output=True, text=True).stdout
for line in out.splitlines():
    pid, etime, comm = (line.split(None, 2) + ["", ""])[:3]
    if not re.fullmatch(r"\d+", pid) or not re.fullmatch(r"[\d:-]+", etime):
        continue
    path = os.path.realpath(comm)
    name = os.path.basename(path)
    if name in names and os.path.dirname(path) == bin_dir:
        started = now - seconds(etime)
        if binary_mtime[name] > started + 2:
            stale.append((name, pid, time.strftime("%H:%M", time.localtime(started))))
for name, pid, at in stale:
    print(f"  WARN {name} (pid {pid}, started {at}) is running OLD code: it predates the build just made")
if stale:
    print("       Stop its session in the Launcher (Stop), then launch again. A running gateway is reused by new")
    print("       sessions on its symbols, so stop it too once no session uses it: pkill -f apexes-market-data-gateway")
PY
if [ -n "$STRATEGY" ]; then
  ok "strategy: $STRATEGY"
  case "$STRATEGY" in
    *.drift) ;;
    *) echo "  WARN $STRATEGY does not end in .drift; the engine will still try to read it as a Drift script" ;;
  esac
else
  [ -f "$ROOT/deploy/strategy.example.drift" ] || fail "deploy/strategy.example.drift is missing"
  ok "demo strategy present"
fi

if [ "$CHECK_ONLY" = 1 ]; then
  echo "All checks done (no service, database or app started by --check)."
  exit 0
fi

# 5. Run -------------------------------------------------------------------------
# The app resolves the engine and gateway next to itself, so it works from any
# directory; the strategy path in the launcher is relative to this directory.
cd "$ROOT"
export APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY="$API_KEY"
export APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET="$API_SECRET"
ARGS=()
[ -n "$STRATEGY" ] && ARGS+=(--strategy "$STRATEGY")
echo "Starting the app. In the Launcher tab: leave Testnet selected, press 'Launch on TESTNET'."
[ -n "$STRATEGY" ] && echo "The Strategy file box is pre-filled with $STRATEGY"
exec "$BIN/apexes-operator" ${ARGS[@]+"${ARGS[@]}"}
