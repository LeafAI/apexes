# F04.04 — Isolated interrupted dispatch qualification

The recovery harness accepts `--suite dispatch` for the two existing EMS interruption cases. Its exact test routing selects the EMS integration target, with a disposable private-socket PostgreSQL cluster for each case. The EMS test fixture verifies the connected cluster before creating its schema; the default CI database selection remains unchanged. Empty, duplicate and unknown case selections are refused before cluster provisioning.

On 2026-12-03, both dispatch cases, all four lifecycle cases and six Python harness tests passed. Strict EMS integration Clippy, formatting and diff checks passed. The aggregate selector includes 26 distinct cases, but the entire aggregate was not rerun in this batch.

The dispatch cases retain evidence of a pending marker, refusal to submit a replacement on restart, and a linked OMS child after interrupted receipt publication. They use real PostgreSQL and simulated exchange behavior. They do not establish automatic dispatch repair, live exchange reconciliation or exactly-once strategy callback recovery. No production recovery authority is changed.
