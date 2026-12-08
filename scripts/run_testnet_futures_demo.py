#!/usr/bin/env python3
"""Explicit Futures demo route from run-testnet.sh; never launch Spot."""
from dataclasses import dataclass
import os
from pathlib import Path
import stat
import sys

PRODUCT = "binance-usdm-demo"
KEY = "APEXES_FUTURES_DEMO_API_KEY"
SECRET = "APEXES_FUTURES_DEMO_API_SECRET"
RUNTIME = "APEXES_FUTURES_DEMO_DATABASE_URL"
MIGRATION = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL"

# These are environment *permissions*, not action admission. The existing
# source wrapper and native CLI still validate all confirmations, config,
# selected owner, database, limits and contract terms.
ACTION_ENV = {
    "plan": frozenset(),
    "prepare-execute": frozenset(),
    "inspect-db": frozenset({RUNTIME, MIGRATION}),
    "provision": frozenset({MIGRATION}),
    "check-runtime": frozenset({RUNTIME}),
    "inspect-recovery": frozenset({RUNTIME}),
    "observe": frozenset({RUNTIME, KEY, SECRET}),
    "audit-recovery": frozenset({RUNTIME, KEY, SECRET}),
    # Reserved for the subsequent bounded audit commands. A selected installed
    # or source operator without the action must still refuse it itself.
    "audit-recovery-income": frozenset({RUNTIME, KEY, SECRET}),
    "audit-recovery-history": frozenset({RUNTIME, KEY, SECRET}),
    "audit-recovery-flat": frozenset({RUNTIME, KEY, SECRET}),
    "inspect-local-archive": frozenset({MIGRATION}),
    "preserve-local-archive": frozenset({MIGRATION}),
    "audit-archived-flat": frozenset({MIGRATION, KEY, SECRET}),
    "finalize-archived-flat": frozenset({MIGRATION, KEY, SECRET}),
    "inspect-finalized-archive": frozenset({MIGRATION}),
    "reconcile-terminal": frozenset({RUNTIME, KEY, SECRET}),
    "execute": frozenset({RUNTIME, KEY, SECRET}),
}
GENERIC = frozenset({
    "API_KEY", "API_SECRET", "KEY_PAIR", "DATABASE_URL", "APEXES_NETWORK",
    "APEXES_BINANCE_CONFIG", "BINANCE_API_KEY", "BINANCE_API_SECRET",
    "BINANCE_SECRET_KEY", "BINANCE_BASE_URL", "BINANCE_TESTNET",
})
SELECTORS = frozenset({"--product", "--native-install", "--binary-sha256", "--manifest-sha256", "--source"})
HEX = frozenset("0123456789abcdef")
USAGE = """Usage:
  run-testnet.sh --product binance-usdm-demo [--source] ACTION [ARGUMENTS]
  run-testnet.sh --product binance-usdm-demo --native-install DIR --binary-sha256 SHA256 [--manifest-sha256 SHA256] ACTION [ARGUMENTS]

Start with plan CONFIG.json; prepare-execute is offline and execute requires
the complete explicit native confirmations and execution limits. Source mode
uses the existing Cargo wrapper; native mode uses the selected private install.
With an independent manifest pin, the trusted checkout launcher verifies
the complete selected installation without running its Python launcher.
No automatic provisioning, observation, execution, retry or Spot fallback.
See run-futures-demo-operator.sh --help for the source operator's action syntax.
"""


class Refusal(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Refusal(message)


@dataclass(frozen=True)
class Selection:
    install: Path | None
    pin: str | None
    arguments: tuple[str, ...]
    manifest_pin: str | None = None


def parse(arguments):
    args = tuple(arguments)
    install = pin = manifest_pin = None
    if args and args[0] == "--source":
        args = args[1:]
    elif args and args[0] == "--native-install":
        require(len(args) >= 5 and args[1] and not args[1].startswith("--")
                and args[2] == "--binary-sha256",
                "native install requires a directory, independent binary pin and explicit action")
        install = Path(os.path.abspath(args[1]))
        pin = args[3]
        require(len(pin) == 64 and all(c in HEX for c in pin),
                "canonical independently selected binary SHA-256 required")
        args = args[4:]
        if args and args[0] == "--manifest-sha256":
            require(len(args) >= 3, "explicit manifest pin and action required")
            manifest_pin = args[1]
            require(len(manifest_pin) == 64 and all(c in HEX for c in manifest_pin),
                    "canonical independently selected manifest SHA-256 required")
            args = args[2:]
    require(args and args[0] in ACTION_ENV, "explicit supported Futures demo action required")
    require(not any(arg.split("=", 1)[0] in SELECTORS for arg in args[1:]),
            "product and implementation selectors are prefix-only and cannot be repeated")
    # Refuse an absent argument before invoking any build or native code.
    require(len(args) >= 2 and args[1] and not args[1].startswith("--"),
            "explicit configuration or database role required")
    if args[0] == "inspect-db":
        require(len(args) == 2 and args[1] in {"migration", "runtime"},
                "explicit dedicated database role required")
    if args[0] == "plan":
        require(len(args) == 2, "plan takes exactly one configuration")
    return Selection(install, pin, args, manifest_pin)


def child_environment(arguments, environ):
    action = arguments[0]
    allowed = ACTION_ENV[action]
    if action == "inspect-db":
        allowed = frozenset({MIGRATION if arguments[1] == "migration" else RUNTIME})
    return {
        name: value
        for name, value in environ.items()
        if name not in GENERIC
        and not name.startswith("APEXES_CRED_")
        and (not name.startswith("APEXES_FUTURES_DEMO_") or name in allowed)
    }


def native_loader(install):
    root = os.lstat(install)
    require(stat.S_ISDIR(root.st_mode) and root.st_uid == os.geteuid()
            and root.st_mode & 0o077 == 0, "private owner-controlled native installation required")
    path = install / "run_futures_demo_native.py"
    info = os.lstat(path)
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
            and info.st_nlink == 1 and info.st_mode & 0o7277 == 0
            and info.st_mode & 0o400, "private read-only native launcher required")
    # The installation directory is trusted local code, just as when directly
    # invoking its launcher. The native launcher verifies the independent
    # binary SHA-256 and the completed installation before executing it.
    return path


def command(selection, scripts):
    if selection.install is None:
        return ["/bin/bash", str(scripts / "run-futures-demo-operator.sh"),
                *selection.arguments]
    if selection.manifest_pin is not None:
        # Run the separately trusted source launcher, not selected install
        # Python code. It independently verifies all bytes before native exec.
        return [sys.executable, "-I", "-B", str(scripts / "run_futures_demo_native.py"),
                "--launch-install", str(selection.install), "--binary-sha256", selection.pin,
                "--manifest-sha256", selection.manifest_pin, *selection.arguments]
    path = native_loader(selection.install)
    return [sys.executable, "-I", "-B", str(path), "--binary-sha256", selection.pin,
            *selection.arguments]


def main():
    if sys.argv[1:] == ["--help"] or sys.argv[1:] == ["-h"]:
        print(USAGE, end="")
        return 0
    try:
        selection = parse(sys.argv[1:])
        argv = command(selection, Path(__file__).resolve().parent)
        env = child_environment(selection.arguments, os.environ)
        # Preserve the caller's working directory, exact argv, exit status,
        # stdout and stderr. Neither shell interpolation nor fallback is used.
        os.execve(argv[0], argv, env)
    except Refusal as exc:
        print("Futures demo selection refused: " + str(exc), file=sys.stderr)
        return 2
    except OSError:
        print("Futures demo selection refused: selected implementation unavailable",
              file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
