# F04.05 — Isolated schema guard and cancellation qualification

Use `python3 scripts/qualify_strategy_timer_recovery.py --pg-bindir <postgres-bin-directory> --suite schema-guard` for the two exact EMS schema-lock cases and `--suite cancellation` for four exact cancellation cases. Each test uses a fresh disposable private Unix-socket PostgreSQL cluster through the guarded fixture. `--suite all` now selects all 16 unique tests; the default timer suite remains unchanged.

2026-12-03, runner-macos, PostgreSQL 17, pinned Rust 1.99.0 with warnings denied: both schema guard cases and all four cancellation cases passed. Four Python harness tests passed, including exact suite routing and disjoint membership. The tests cover opening admission and atomic writing during in-flight schema initialization, final-stop cancellation during database wait, fresh timer cancellation, atomic writer cancellation, and managed startup cancellation before readiness.

This is targeted real-database qualification using synthetic inputs, not production recovery or venue authentication. No runtime authority, database schema, or one-time claim restriction changes. No existing database is modified. The aggregate suite was not rerun in this batch.
