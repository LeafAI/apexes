# F03.04 — Seeded strategy/provider replay qualification

## Goal

Extend deterministic replay beyond the fixed no-order collector probe to supported
strategy and historical-provider implementations. A qualification must be
reproducible from independently selected, exact input bytes and must reject a
provider whose ordered observations change between repetitions.

## Contract

- A versioned selection pins provider configuration bytes, strategy source bytes,
  backtest configuration bytes, and the exact ordered event stream digest.
- The selection carries an explicit 64-bit seed and a bounded repeat count (2–5).
- A caller-supplied factory constructs a fresh `BacktestConfig`, `Registry`,
  `HistoricalMarketDataSource`, and `Strategy` for every run from those exact
  inputs and the seed. This supports concrete provider/strategy types without
  trait-object erasure or a new dependency on a particular provider.
- The qualification injects a domain-separated, seed-derived replay identity
  into each fresh registry. Strategy factories receive the same seed and are
  responsible for seeding any strategy-owned randomness; the canonical report
  comparison detects unseeded nondeterminism that affects observable results.
- A pinned source wrapper verifies event count, bounded serialized size,
  causal observation order, and the exact ordered event digest on every run
  before returning observations to the normal `run_backtest` path.
- The complete canonical report digest must match across all runs. A receipt is
  emitted only after every provider and report check succeeds.

## Boundaries

- This is deterministic replay qualification, not source authenticity, strategy
  correctness, or proof that external code obeys the supplied seed.
- Provider and strategy factories must use the supplied pinned input bytes;
  secrets and credentials must never be included in those bytes.
- Randomness or wall-clock reads hidden inside a strategy are not controlled by
  the runner; observable divergence is refused rather than normalized away.
- Existing replay and live/paper behavior remains unchanged unless a caller
  explicitly invokes the new qualification API.

## Verification fixture

The in-crate fixture seals its exact ordered events as a historical dataset
manifest before each replay. This exercises the same manifest requirement as
production replay identity rather than bypassing the runner's evidence gate.
Regression cases cover changed provider/strategy/config bytes, provider event
drift between runs, unseeded strategy divergence, invalid selection metadata,
and seed-dependent identities/reports.
