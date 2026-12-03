# F04.04 — Isolated lifecycle callback qualification

Run `python3 scripts/qualify_strategy_timer_recovery.py --pg-bindir <postgres-bin-directory> --suite lifecycle`. The existing live-loop restart drill and strategy recovery fixtures now share the guarded test-only database selection. The default CI connection is unchanged; the explicit override requires an actual socket-only qualification cluster before any schema is created. Each named test runs in a separate disposable PostgreSQL cluster; the aggregate selector now contains 23 distinct tests.

2026-12-03, runner-macos, PostgreSQL 17.11, Rust 1.99.0 with warnings denied: all three exact lifecycle tests and four harness tests passed. The restart drill seeds inventory from reconciled journal fills without replaying old callbacks; incomplete fill or terminal callback prefixes refuse publication; a zero-fill terminal callback is retained in the coherent checkpoint boundary. The full aggregate 23-case suite was not rerun in this batch.

The exchange and market transport remain mocked. This qualifies deterministic interruption boundaries with real database persistence, not external exchange reconciliation, automatic dispatch repair, or exactly-once callback delivery across process failure. No production authority or startup claim restriction changes.
