# F04.05 — Isolated commit-transport qualification

The test-only PostgreSQL wire relay now supports the existing disposable private Unix-socket fixture in addition to its original loopback TCP CI route. The socket branch preserves the generated fixture search path and the explicitly supported repeatable-read or serializable transaction defaults, refusing unrelated query parameters. The relay and upstream both use the private fixture directory; no database on port 5432 is accessed by this branch. Existing interruption markers and before/after/cancellation evidence checks are unchanged.

Run `python3 scripts/qualify_strategy_timer_recovery.py --pg-bindir <postgres-bin-directory> --suite transport` for four independently provisioned PostgreSQL integration tests. The original timer suite remains the default; `--suite all` selects both. Exact named pass and test counts are required.

## Retained evidence

2026-12-03, PostgreSQL 17.11, Rust 1.99.0: four exact integration tests passed: EMS migration commit outcome matrix, managed startup migration interruption, startup claim interruption, atomic batch interruption without retry. The last initially refused the transaction-isolation query parameters in the new socket relay; preserving the explicitly allowed options resolved the fixture issue. Three Python harness tests passed.

This is synthetic test transport and database evidence, not production network, authenticated venue, or restart authority. It does not remove the existing one-time startup claim restriction or change production code. The additional independent schema-guard cases are not part of this selected suite.
