# F04.05 — Isolated strategy recovery qualification

Run `python3 scripts/qualify_strategy_timer_recovery.py --pg-bindir <postgres-bin-directory>` as an unprivileged user. The runner creates a separate disposable PostgreSQL cluster for each explicitly selected integration test, using only a private Unix socket and the existing `Cluster` fixture. The test-only database selection is checked on the actual connection before schema creation: no TCP listener, Unix socket, qualification role, postgres database. Default CI database selection remains unchanged. No existing service is stopped or modified. Each invocation requires the exact named test to pass; success with zero tests, ignored tests or mismatched test output is refused.

## Retained qualification

2026-12-03, runner-macos, PostgreSQL 17.11, pinned Rust 1.99.0, `--locked`, warnings denied. All six exact integration tests passed on the guarded disposable route; the same six also passed before adding the route guard. Two Python harness tests passed.

- Managed timer empty execution and historical continuation.
- Committed timer continuation runtime retention and history.
- Completed direct callbacks and checkpoint commit as one exact boundary.
- Injected commit failure rolls back both head and boundary receipt.
- Combined timer attachment rollback preserves claim, head and journal.
- Combined timer attachment commit and independent readback.

These tests use real PostgreSQL with synthetic/mocked exchange and market-data inputs. This is targeted reproducible evidence, not a claim of complete recovery coverage, externally authenticated state, production restart safety, or permission to remove the existing one-time startup claim restriction. No production runtime authority or schema change is introduced.
