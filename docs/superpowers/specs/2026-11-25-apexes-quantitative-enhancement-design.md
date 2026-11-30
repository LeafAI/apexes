# Apexes quantitative trading enhancement — design

## Objective

Establish a reproducible, cost-aware research and trading system without
replacing the existing Rust workspace or shared event loop. Binance Spot is
the first integration; synthetic fixtures and testnet verify correctness,
not profitability. Production market data is required for research. Mainnet
activation is outside this plan until explicit operator approval and safety
qualification.

## Invariants

- One trading loop and consistent strategy semantics across modes.
- Never retry an order of uncertain outcome as a new order. Reconcile first.
- Exchange fills are authoritative; block new exposure on an unresolved ledger discrepancy.
- Separate inventory, strategy ownership, cost basis and reserved balances.
- Never let an entry throttle alone prevent a verified exposure-reducing action.
- Model fees, spreads, latency and liquidity; avoid double-counting slippage.
- Use causal, timestamp-ordered data; no lookahead or repeated tuning against the holdout.
- Scope strategy state by instrument unless explicitly portfolio-wide.
- Preserve original strategy and backward-compatible APIs where feasible.
- No credentials, signed URLs or secrets in diagnostics.
- Feature status lives exclusively in FEATURES.md; sequence in PLAN.md.

## Delivery

One feature per independently reviewable iteration. Regression tests precede
fixes; deterministic local tests precede any testnet qualification. Use
signed and signed-off commits when approved by the owner. Full workspace
build, serial tests, clippy and fmt are required before declaring a feature
complete; external integration tests are explicitly qualified or reported
unverified. The feature-level acceptance criteria are in the companion plan.

## Baseline design (F00.01)

Use the unchanged deploy/strategy.trend_guard.drift through the actual
DriftScriptStrategy, BacktestConfig and shared event loop. Synthetic
ETHUSDT trades and order-book snapshots have fixed UTC timestamps and
deterministic prices. Three cases: flat (no fills, unchanged equity),
trend (take-profit buy/sell, exact fee and final-equity identities), and
trend followed by a sharp decline (stop-loss exit after entry). Run the round trip twice at 10 bps and once at zero fees.
Compare all economic report fields except randomly generated order/fill UUIDs;
the report is economically reproducible, not byte-identical.

Keep simulation working-order views consistent with the live OMS. A terminal
order belongs in the bounded order history, not in the open-orders map.
Resting orders remain visible until terminal. This regression was discovered
by the baseline test: the original script bought once but could never sell
because has_open_order() saw a filled order. Incomplete immediate market
orders remain a separate execution-model issue (F03.02).

The fixture is intentionally synthetic and assumes executable depth at the
displayed bid/ask. It proves accounting and control flow only. Actual
production data, fees and execution assumptions are evaluated in Phase 3.


## Managed live lifecycle evidence (F04.04)

See [managed live fill attribution and notification progress](2026-11-28-apexes-live-fill-attribution-design.md). The existing durable execution journal remains authoritative; inventory replay is not a receipt for strategy callback execution or an atomic strategy-state checkpoint.


See also [authoritative managed live terminal callbacks](2026-11-28-apexes-live-terminal-callbacks-design.md): a terminal delivery marker shares the existing authoritative status/fill transaction; live terminal callbacks wait for the fill notification prefix and never infer terminal state from disappearance. Startup inventory and terminal baselines are not durable strategy receipts.

[Explicit simulated trigger terminal evidence](2026-11-28-apexes-trigger-terminal-evidence-design.md) separates an actual stop-market IOC remainder from a rejected stop conversion. Both preserve original order identity and notify after committed fills; disappearance due to invalid depth is not terminal evidence. Live exchange terminal normalization remains unchanged.

[Lifecycle recovery qualification](2026-11-28-apexes-lifecycle-recovery-qualification-design.md) verifies the restart boundaries of managed fill and terminal delivery and the actual live loop after inventory recovery. Recovered baselines are not callback receipts; a running manager may not reset them. Durable strategy-state restore and callback atomicity remain separate work.

## Strategy state and warm-up (F04.05)

[Versioned strategy state contract](2026-11-28-apexes-strategy-state-contract-design.md) validates a bounded checkpoint against an independently selected identity, schema and observation cursor before invoking opt-in strategy restore. It does not provide durable publication, automatic runner integration or atomic callback recovery.

[Scoped Drift checkpoint codecs](2026-11-28-apexes-drift-state-codec-design.md) extend the versioned checkpoint contract with explicit scoped-only opt-in, exact bounded native indicator accumulators, state values, causal time gates and parameter state. No arbitrary interpreter globals or automatic runner restoration are claimed. Durable publication and warm-up remain separate slices.

[Durable checkpoint publication and recovery selection](2026-11-28-apexes-durable-checkpoint-design.md) uses the existing exclusive managed inventory lease to publish a validated head transactionally and select only an independently supplied exact receipt. A checkpoint receipt does not establish an atomic strategy/OMS boundary; runner integration and independently durable receipt selection remain separate work.

[Verified live runner restoration](2026-11-28-apexes-verified-runner-restore-design.md) connects independent receipt files to the existing live runner using a durable one-time claim restricted to an execution-history-free managed schema. This is a conservative first launch from a qualified checkpoint, not repeatable post-execution crash recovery. Atomic observation/execution/callback checkpoint publication and causal no-order warm-up remain open.

[Coherent stop checkpoint publication](2026-11-28-apexes-coherent-stop-checkpoint-design.md) adds atomic strategy-envelope and completed direct-Spot lifecycle-prefix evidence at an explicit quiescent stop, plus read-only exact journal verification. It does not yet authorize repeatable post-execution restart. Independently durable coherent receipt selection, authoritative reconciliation, ledger/risk/observation continuity and EMS callback recovery remain separate qualification work.

[Independent coherent receipt selection and recovery preview](2026-11-28-apexes-coherent-recovery-preview-design.md) preserves the independently selected original startup receipt and acknowledged coherent stop receipt in a durable file, verifies the exact bound journal, reconstructs owned Spot inventory against supplied wallet evidence, and validates isolated strategy restore without authorizing startup. Authoritative terminal execution re-verification and complete risk/ledger/observation continuity remain mandatory before any repeatable restart.

[Offline terminal execution evidence validation](2026-11-28-apexes-terminal-evidence-validation-design.md) compares independently supplied complete execution evidence against the selected coherent journal. Evidence acquisition and freshness are not established by this comparison, and restart remains prohibited.

[Supplied recovery evidence window](2026-11-28-apexes-recovery-evidence-window-design.md) validates asserted observation intervals and complete account-wide open-order coverage against a selected durable journal. It does not establish authoritative evidence acquisition or permit repeatable startup.

[Offline wallet continuity preview](2026-11-28-apexes-wallet-continuity-design.md) qualifies supplied wallet balances within the existing terminal/open-order evidence window and previews fee-aware owned Spot inventory. It does not prove actual exchange provenance or authorize a restart.

[Offline closed-account ledger continuity](2026-11-28-apexes-ledger-continuity-design.md) checks independently supplied opening and closing wallet evidence against exact durable Spot cash flows and fees without authorizing a restart. Full valuation, risk state, observation continuity and authoritative evidence provenance remain unqualified.

[Offline risk-state inspection contract](2026-11-28-apexes-risk-state-inspection-design.md) retains versioned accepted-order budget and circuit-breaker state evidence independently for comparison with the selected coherent checkpoint. Atomic risk capture, runnable restoration, observation continuity and authoritative evidence collection remain open.

[Offline observation receipt inspection](2026-11-28-apexes-observation-continuity-design.md) compares independently supplied ordered completed market records against retained cursor/scope/clock-bound digests and the exact selected checkpoint journal; actual runtime capture and gap-free source provenance remain unqualified.

[Actual completed observation capture](2026-11-28-apexes-observation-capture-design.md) retains bounded loop-local observation records and returns a validated receipt only after the existing coherent stop publication acknowledges success. Atomic durable observation/risk persistence and actual risk-monitor capture remain open.

[Actual registered risk-monitor inspection](2026-11-28-apexes-registered-risk-capture-design.md) captures supported registered slots with explicit unsupported coverage before coherent checkpoint publication. The acknowledged in-memory result is not an atomic durable or complete risk witness.

[Atomic durable observation and partial-risk evidence](2026-11-28-apexes-durable-capture-design.md) persists the actual opt-in capture in the same coherent checkpoint transaction, binds its digest to the independently selected receipt, and exposes read-only validation after reopening. Complete monitor coverage, external shared-state atomicity and restoration remain open.

[Additional registered monitor evidence](2026-11-28-apexes-monitor-coverage-design.md) retains list configuration, self-trade prevention version and margin-monitor threshold/trip state with explicit legacy and unsupported position coverage. Market-condition and margin-tier evidence remain open.

[Market-condition and margin-tier evidence](2026-11-28-apexes-market-risk-evidence-design.md) retains bounded actual volatility state and configured margin tables in the existing durable observation/risk attachment. Shared identity, atomicity and restoration remain unqualified.

[Shared built-in monitor identity and simultaneous inspection](2026-11-28-apexes-monitor-identity-design.md) captures actual alias topology with all distinct registered built-in shared monitor locks held together. Full runtime/ledger atomicity and restoration remain unqualified.

[Offline risk candidate compatibility](2026-11-28-apexes-offline-risk-contract-design.md) validates independently configured pristine candidates against retained evidence without applying state or changing startup authorization.

[Offline closing position evidence](2026-11-28-apexes-offline-ledger-contract-design.md) compares independently supplied strategy-owned Spot quantities and cost basis with the selected journal and verified cash-flow continuity preview, without ledger mutation or startup permission.

[Actual basic Spot ledger evidence](2026-11-28-apexes-ledger-capture-design.md) retains the loop-owned ledger scope, balances, positions and realized P&L in the existing durable attachment; no state is applied.

[Captured basic ledger reconciliation](2026-11-28-apexes-ledger-reconciliation-design.md) compares actual retained basic ledger balances and positions against qualified independently supplied evidence without state application or startup authority.

[Independent fee-free gross realized P&L reconciliation](2026-11-28-apexes-realized-pnl-evidence-design.md) checks the actual captured gross realized map against the exact selected restricted Spot journal, without modifying accounting state.

[Retained Spot fee-valuation evidence](2026-11-28-apexes-fee-valuation-evidence-design.md) captures actual bounded attribution aggregates and retained conversion windows, preserving missing-valuation counts without applying state.

[Independent direct Spot fee reconciliation](2026-11-28-apexes-direct-fee-reconciliation-design.md) verifies direct base/quote fee quantities and historical valuation subtotals against the exact selected journal; third-asset valuations remain unqualified.

[Independent per-fill third-asset valuation evidence](2026-11-28-apexes-third-asset-fee-evidence-design.md) compares the exact selected journal and supplied causal per-fill rates against retained fee totals and valuation subtotals; actual runtime conversion decisions and provenance remain unqualified.

[Actual per-fill valuation decision evidence](2026-11-28-apexes-per-fill-valuation-evidence-design.md) retains bounded actual attribution decisions and validates local aggregate consistency; independent per-fill reconciliation and external provenance remain open.

[Exact retained per-fill valuation reconciliation](2026-11-28-apexes-decision-reconciliation-design.md) compares the actual retained decisions with complete selected-journal fill identity and independently supplied conversion observations, refusing aggregate-only matches.

[Independent fee-bearing realized P&L](2026-11-28-apexes-fee-bearing-pnl-design.md) verifies owned cost basis and realized ledger entries separately from gross shadow attribution and execution-valued fee expense.

[Independent local external-fee classification](2026-11-28-apexes-external-fee-evidence-design.md) compares independently retained opening tracked asset allocation, actual per-fill local classification and tracked closing balances against the qualified account journal.

[Independent closing fee mark revaluation](2026-11-28-apexes-fee-mark-evidence-design.md) compares independently supplied closing fee marks and revaluation totals against exact retained price observations and qualified historical fees.

[Combined read-only fee evidence](2026-11-28-apexes-combined-fee-evidence-design.md) combines classification, historical decisions, realized P&L and closing marks without changing account or owned-position recovery restrictions. Nonzero external-fee end-to-end qualification remains open.

[Offline conversion-only scope evidence](2026-11-28-apexes-conversion-scope-evidence-design.md) compares a complete independently declared instrument classification with the exact retained journal and price/ledger footprint; no recovery allowlist or startup gate is changed.

[Retained conversion-price window provenance](2026-11-28-apexes-conversion-price-provenance-design.md) independently compares final price windows against receipt-bound completed observations. Fill-time availability, source authenticity and recovery authority remain unqualified.

[Offline fill observation-prefix comparison](2026-11-28-apexes-fill-observation-availability-design.md) checks conditional valuation consistency with independently supplied observation-prefix witnesses, not actual callback interleaving or recovery authority.

[Retained loop-local fill observation prefixes](2026-11-28-apexes-retained-fill-prefix-design.md) qualify actual successful fill application availability against the selected journal and independently selected completed observations, without callback provenance or recovery authority.

[Opening causal valuation history preview](2026-11-28-apexes-opening-valuation-preview-design.md) compares actual cold-start valuation decisions with independently selected pre-start observations and the same retained runtime prefixes; this is an offline counterfactual, not strategy warm-up or recovery authority.

[Isolated no-order scoped Drift warm-up](2026-11-28-apexes-isolated-no-order-warmup-design.md) qualifies exact checkpoint equality from independently selected opening records and a dedicated restricted-context callback, not runnable state or startup authorization.

[Isolated built-in risk state restoration](2026-11-28-apexes-isolated-risk-restoration-design.md) reconstructs and reinspects private built-ins with exact alias topology after independent pristine configuration qualification; returns no runnable checker or startup authorization.

[Isolated cold-start Spot ledger application](2026-11-28-apexes-isolated-ledger-application-design.md) applies an independently qualified exact journal at actual retained observation prefixes to a private ledger and compares all captured closing maps and fee attribution; no runnable state or startup authority is exposed.

[Durable offline transition witness](2026-11-28-apexes-offline-transition-witness-design.md) binds the exact selected coherent journal/capture and independently qualified accounting, observation and risk inputs; durable canonical historical evidence, not startup authority.

[Offline successor-boundary continuity](2026-11-29-apexes-offline-successor-boundary-design.md) independently requalifies consecutive historical boundaries and verifies flat-inventory accounting and disjoint execution identities without changing startup authority.

[Strict owner-bound Spot evidence collection](2026-11-29-apexes-spot-evidence-collection-design.md) qualifies read-only terminal, raw account-wide open-order and wallet observations against the exact selected journal, without startup authority.

[Durable Spot collection receipt](2026-11-29-apexes-spot-collection-receipt-design.md) binds complete historical query evidence to the exact independently selected journal, original inspection time and instrument metadata; reopening requires independent digest selection and cannot establish current freshness.

[Read-only opening wallet collection](2026-11-29-apexes-opening-wallet-collection-design.md) checks the unclaimed exact opening head, brackets full wallet observations with account-wide open-order checks and compares independently selected tracked amounts without inferring funding ownership.

[Durable opening collection receipt](2026-11-29-apexes-opening-collection-receipt-design.md) binds historical opening wallet, allocation and quiescence intervals to the exact original selection, and reinspects independently selected opening and closing receipts with ordered activity and exact cash-flow checks.

[Receipt-bound offline transition witness](2026-11-29-apexes-receipt-bound-transition-design.md) independently reinspects opening and closing collection receipts, derives all wallet and allocation inputs from them, reruns the full offline accounting, observation and risk qualification, and binds both selected receipt digests without granting startup authority.

[Receipt-bound successor continuity](2026-11-29-apexes-receipt-bound-successor-design.md) independently requalifies both linked historical runs and their receipt-bound witnesses before comparing exact wallets, flat tracked allocation, ordered complete collection intervals and disjoint execution identities. No startup authorization or risk carryover is inferred.

[Cross-boundary risk state continuity](2026-11-29-apexes-cross-boundary-risk-continuity-design.md) retains actual pre-event registered and separate market risk state and independently compares the successor opening to exact prior closing state within the selected collection chronology. No live carryover or restart authority is inferred.

[Durable risk-bound successor receipt](2026-11-29-apexes-risk-bound-successor-receipt-design.md) binds both complete historical checkpoint boundaries, independently selected receipt-bound transition witness digests and the exact opening risk snapshot digest and timestamp after full independent requalification. No startup authority is issued.

[Pre-event opening risk snapshot handoff](2026-11-29-apexes-opening-risk-handoff-design.md) binds the actual opening risk snapshot to the exact original checkpoint, owner and executor run scope in a separate durable file and delivers its digest at capture time before consuming events. No restart authority is inferred.

[Opening risk handoff-bound successor qualification](2026-11-29-apexes-risk-handoff-successor-design.md) derives opening risk from the independently selected capture-time handoff and binds its digest to the complete requalified risk-bound successor receipt, without granting restart authority.

[Independently retained closing risk handoff](2026-11-29-apexes-closing-risk-handoff-design.md) binds the original closing risk snapshot and timestamp to the actual acknowledged checkpoint and run scope, with separate digest retention and read-only reinspection. Post-commit handoff failure faults the gate without undoing the acknowledged boundary.

[Dual risk handoff-bound successor qualification](2026-11-29-apexes-dual-risk-handoff-successor-design.md) binds independently selected prior closing and successor opening risk handoffs with exact state and local chronology into a durable historical qualification, without granting restart authority.

[Nontrivial registered risk-state successor coverage](2026-11-29-apexes-nontrivial-risk-successor-design.md) qualifies matching nonzero historical risk state and refuses a pristine reset through actual handoffs and independent transition qualification, without production risk restoration or startup authority.

[Registered market-condition event dispatch](2026-11-29-apexes-registered-market-dispatch-design.md) advances actual registered market state before strategy evaluation, deduplicates shared event adapters by actual handle identity and preserves the existing separate de-risking policy and startup restrictions.

[Registered account-equity dispatch](2026-11-29-apexes-registered-equity-dispatch-design.md) samples local ledger equity at the existing immediate and event-time observation points, deduplicates shared handles and leaves the separate execution policy and startup restrictions unchanged.

[Causal equity observations](2026-11-29-apexes-causal-equity-observations-design.md) retain actual local ledger inputs and applied-fill prefix at the equity dispatch point, qualify canonical arithmetic and independent equality, and preserve explicit valuation/provenance and startup restrictions.

[Independent causal equity replay](2026-11-29-apexes-independent-equity-replay-design.md) reconstructs actual equity sample inputs from an isolated Spot ledger and causal marks after full offline transition qualification, without exchange valuation provenance or startup authority.

[Independent market-monitor replay](2026-11-29-apexes-independent-market-replay-design.md) reconstructs private registered and separate market monitors from the selected actual opening handoff and independently qualified causal equity inputs, comparing exact closing market state without nonmarket replay or startup authority.

[Causal order-acceptance and limit replay](2026-11-29-apexes-causal-order-acceptance-design.md) retains actual registered acceptance projections, binds direct accepted OMS identities, and compares daily limit progression from the selected opening handoff without live restoration or startup authority.

[Causal risk fill observations and circuit replay](2026-11-29-apexes-causal-risk-fill-replay-design.md) retains actual registered callback projections and independently reconstructs their ledger prefixes and closing circuit state, without live restoration or startup authority.

[Causal margin tick replay](2026-11-29-apexes-causal-margin-tick-replay-design.md) retains actual registered tick projections and independently compares supported Spot ledger prefixes and closing margin slots without live restoration or startup authority.

[Unified receipt-bound risk progression](2026-11-29-apexes-unified-risk-progression-design.md) composes the supported registered and separate monitor progression checks with exact wallet and risk handoffs into a distinct historical witness, without live restoration or startup authority.

[Progression-bound successor qualification](2026-11-29-apexes-progression-bound-successor-design.md) requalifies both independently selected progression witnesses and binds their exact digests to the complete dual-handoff successor result, without live restoration or startup authority.

[Nonzero direct Spot progression](2026-11-29-apexes-nonzero-spot-progression-design.md) exercises the unified risk progression witness on actual managed local order and fill callbacks with independently selected mock exchange evidence, without granting startup authority.

[Causal post-fill valuation and flat Spot round trip](2026-11-29-apexes-roundtrip-progression-design.md) exercises two managed direct fills and their causal equity samples and qualifies the flat closing ledger using independently selected mock exchange evidence. No startup authority changes.

[Executed flat-boundary progression successor](2026-11-29-apexes-executed-flat-successor-design.md) qualifies exact wallet and nonzero registered limit continuity across independently preserved managed runs, refuses a reset or changed opening allocation, and persists and requalifies the historical successor receipt without introducing startup authority.

[Registered risk successor qualification](2026-11-29-apexes-registered-risk-successor-design.md) extends executed flat-boundary succession to the supported registered limit, circuit, market and margin slots and their shared topology, including independent single-slot state mismatch refusals. Separate loop-local monitor restoration remains outside scope.

[Two executed flat boundaries](2026-11-29-apexes-two-executed-successors-design.md) exercises independently preserved successive managed Spot round trips, cumulative registered risk progression and exact cross-run identity disjointness, refusing separately qualified reused exchange trade or order identities. No production restart authority is introduced.

[Quote-fee-bearing flat successor](2026-11-29-apexes-fee-bearing-successor-design.md) exercises nonzero quote commission in two separately preserved managed Spot round trips, exact gross/net economics, causal equity and wallet continuity, and refuses fee-free mark evidence and gross allocation. No production restart authority is introduced.

[Base-fee net-inventory successor](2026-11-29-apexes-base-fee-successor-design.md) exercises exact-cost-basis base commission and net inventory liquidation, closing fee revaluation and net allocation continuity. Nonterminating cost-basis arithmetic remains fail-closed. No production restoration authority is introduced.

[Bounded repeating cost basis](2026-11-29-apexes-repeating-cost-basis-design.md) independently qualifies rounded basis and full-close realized P&L for the previously refused isolated base-fee acquisition and full liquidation, using integer rounding and an analytical residual bound. Unsupported accumulated rounding and rounded open inventory remain refused. Cash-flow and startup authority gates remain unchanged.

[Accumulated cost-basis rounding](2026-11-29-apexes-accumulated-cost-basis-design.md) extends the initially rounded owned base-fee cycle through multiple acquisitions and partial sales, with checked independent operation replay and exact accumulated residual reconciliation at a flat boundary. Gross shadow arithmetic remains exact and rounded open inventory remains refused.

[Managed accumulated-rounding successor](2026-11-29-apexes-managed-accumulated-successor-design.md) exercises two independently preserved four-fill managed Spot histories with accumulated rounded cost basis, exact net wallet reconciliation, causal risk/equity progression and durable successor receipt requalification. No production startup authority is introduced.

[Interleaved rounded reacquisition](2026-11-29-apexes-interleaved-rounding-design.md) qualifies a partial liquidation before reacquisition and final flat close in two separately preserved managed histories, including carried realized P&L, residual budget and causal risk/equity progression. No production arithmetic or admission changes.

[Rounded base sell commissions](2026-11-29-apexes-rounded-base-sell-fees-design.md) qualifies the separate rounded sale gain and native fee-cost loss, exact inventory debit and accumulated residual at a flat boundary. Existing runtime ledger and startup authority are unchanged.

[Managed native sell-fee successor](2026-11-29-apexes-managed-native-sell-fees-design.md) qualifies two independent rounded three-fill Spot cycles with conservative native sell-fee reservation, exact fee evidence and causal risk progression. No production startup authority is introduced.

[Rounded open inventory inspection](2026-11-29-apexes-rounded-open-inventory-design.md) reconciles remaining rounded book value and realized P&L against exact execution cash flows at open read-only boundaries. Flat-only successor admission is unchanged.

[Managed rounded open inventory](2026-11-29-apexes-managed-rounded-open-design.md) qualifies managed receipt-bound nonflat transition and risk progression, and explicitly refuses a separately qualified no-order transition as a successor. Opening mark provenance for the comparison run remains unqualified.

[Causal opening wallet marks](2026-11-29-apexes-causal-opening-marks-design.md) qualify independently selected fresh first-observation marks and exact opening risk equity, and independently qualified progression-bound successor histories still refuse nonflat inventory. No startup authority is introduced.

[Per-sample causal equity mark freshness](2026-11-29-apexes-equity-mark-freshness-design.md) qualifies bounded mark source age throughout independent equity replay, rejects source regression and conflicting equal-time updates, and accepts causal fresh replacement. Runtime risk and startup authority remain unchanged.

[Managed causal mark histories](2026-11-29-apexes-managed-mark-freshness-design.md) independently qualify fresh replacement and reject expired or reordered marks in managed receipt-bound risk progression; valid transition boundaries and existing startup gates remain unchanged.

[Multi-asset opening equity preview](2026-11-29-apexes-multi-asset-opening-equity-design.md) independently reconstructs exact counterfactual first equity from complete fresh pre-start marks and selected opening allocation. Actual cold capture and risk progression refusal remain separate; no startup authority is granted.

[Managed multi-asset opening equity preview](2026-11-29-apexes-managed-multi-asset-preview-design.md) independently requalifies the public preview on a managed no-order boundary, with exact wallet equity and explicit cold risk progression refusal; existing startup readiness and authority gates remain unchanged.

[Sealed pre-event opening mark receipts](2026-11-29-apexes-sealed-opening-marks-design.md) bind independently selected opening collection and mark history to exact isolated opening equity, retain source provenance and requalify against original evidence. No runtime initialization or admission authority is introduced.

[Receipt-bound seeded first equity](2026-11-29-apexes-seeded-first-equity-design.md) independently reconstructs the sealed opening projection and consumes only the actual retained first observation in isolation. The output binds selected receipt and actual transition digests, exact first inputs and mark provenance; actual cold progression and startup authority remain unchanged.

[Receipt-bound seeded no-order equity history](2026-11-29-apexes-seeded-equity-history-design.md) advances the independently requalified isolated opening projection for each retained no-order sample, rejects stale/reordered marks and unsupported execution prefixes, and preserves the actual cold samples separately. No runtime initialization or restoration authority is introduced.

[Managed seeded mark histories](2026-11-29-apexes-managed-seeded-mark-history-design.md) qualify the public seeded history API with fresh BNB replacement and explicitly refuse later expiry and BTC source regression. Actual cold progression, startup gates and acknowledged claims remain unchanged.

[Receipt-bound seeded execution equity](2026-11-29-apexes-seeded-execution-equity-design.md) reconstructs bounded native/quote-fee execution application prefixes against independently qualified sealed opening marks and the exact actual transition. Actual samples remain distinct; no startup authority or runnable state is issued.

[Managed seeded executions](2026-11-29-apexes-managed-seeded-executions-design.md) qualify the public seeded execution projection across independently collected multi-asset wallet evidence and native/quote fee application prefixes, preserving the actual cold samples and cold-risk refusal.

[Durable seeded execution receipt](2026-11-29-apexes-sealed-execution-history-design.md) seals the qualified execution equity history and fill prefixes, independently selected digests and coherent boundary. Reopening is integrity checking; fresh historical qualification is mandatory before comparison. No runtime state or startup authority is issued.

[Seeded registered market-risk projection](2026-11-29-apexes-seeded-market-risk-design.md) freshly qualifies the seeded execution receipt and independently selected actual opening/closing risk handoffs, replaying market slots privately with separate actual dispatched and counterfactual equity values. No non-market progression or runtime restoration authority is implied.

[Seeded loop-local market-risk projection](2026-11-29-apexes-seeded-local-market-risk-design.md) extends the receipt-bound market inspection to the separately configured loop-local monitor, verifying actual callback state independently and keeping registered and local projected/actual snapshots separate.

[Durable seeded market-risk witness](2026-11-29-apexes-sealed-market-risk-design.md) seals the independently qualified historical registered and local market snapshots with the selected execution and risk handoff digests. Reading establishes integrity only; fresh full qualification remains mandatory before comparison.

[Seeded circuit-risk projection](2026-11-29-apexes-seeded-circuit-risk-design.md) independently reconstructs retained fill callback prefixes, preserving actual unpriced-balance floor semantics and isolating hypothetical marked-equity floor progression. No callback wall-clock valuation or runnable risk state is claimed.

[Durable seeded circuit-risk witness](2026-11-29-apexes-sealed-circuit-risk-design.md) seals exact callback fill prefixes, retained positions/balances, logical marked equity and actual unpriced balance inputs, and separately qualified closing circuit slots. Reopening is integrity checking, not restoration authority.

[Combined seeded risk qualification](2026-11-29-apexes-combined-seeded-risk-design.md) requalifies the independently selected market and circuit receipts for one exact execution and actual risk boundary, compares the complete actual covered registration and reports the unprojected slots. No runtime restoration authority follows.

[Durable combined seeded-risk witness](2026-11-29-apexes-sealed-combined-risk-design.md) seals the independently selected full component receipts, common boundary and explicit registration coverage. Reading validates integrity and structure; independent complete combined qualification remains mandatory.

[Remaining actual risk qualification](2026-11-29-apexes-remaining-seeded-risk-design.md) independently qualifies limit-counter acceptance progression, Spot margin ticks and unchanged static checks alongside the selected aggregate. It preserves the distinction between actual callback progression and counterfactual risk and does not qualify cold causal equity or grant restoration authority.

[Durable remaining actual risk witness](2026-11-29-apexes-sealed-remaining-risk-design.md) seals the actual acceptance/tick chronology and remaining registered opening/closing snapshots alongside the selected complete aggregate, with independent fresh requalification required after reopening.

[Seeded-risk successor continuity](2026-11-29-apexes-seeded-risk-successor-design.md) independently requalifies two complete seeded-risk witnesses and links only the actual risk handoffs, exact flat inventory and ordered wallet evidence with disjoint executions. Counterfactual projections stay separate. No startup authority follows.

[Durable seeded-risk successor continuity witness](2026-11-29-apexes-sealed-seeded-successor-design.md) retains a compact canonical reference to both independently qualified complete risk witnesses, linked boundaries, actual handoffs and configuration. Fresh qualification with all original selections remains mandatory; no runtime restoration follows.

[Bounded multi-run seeded-risk continuity](2026-11-29-apexes-seeded-risk-sequence-design.md) freshly requalifies independently selected adjacent successor links with one shared run selection per boundary and globally disjoint execution identities, including nonadjacent runs. No startup authority follows.

[Durable seeded-risk sequence witness](2026-11-29-apexes-sealed-seeded-sequence-design.md) seals ordered successor references and canonical per-run execution identity commitments; independent original run and link selections and fresh global qualification remain mandatory.

[Opening-history overlap qualification](2026-11-29-apexes-opening-history-overlap-design.md) compares independently selected successor opening-mark histories with exact acknowledged prior observations across adjacent and nonadjacent retained ranges, without claiming completeness outside the overlap.

[Durable opening-history overlap witness](2026-11-29-apexes-sealed-opening-history-overlap-design.md) seals all expected retained intersections against independently selected successor or sequence receipts. Reopening proves only structure; fresh full qualification with original selections remains mandatory.

[Mutual opening-history agreement](2026-11-29-apexes-opening-history-agreement-design.md) checks all pairwise independently selected opening-history intersections, including pre-first-run observations. Agreement between supplied witnesses is not acknowledged capture equality or authoritative source provenance.

[Durable opening-history agreement witness](2026-11-29-apexes-sealed-history-agreement-design.md) seals all declared opening-history ranges and ordered pairwise agreements against the independently selected retained capture-overlap receipt, preserving the distinction between supplied-history agreement and authoritative provenance.

[Independent reference observation qualification](2026-11-29-apexes-reference-observation-history-design.md) compares the retained observation union to an independently selected supplied reference and identifies reference-only ranges without treating them as actual execution or authenticated source data.

[Durable reference-coverage witness](2026-11-29-apexes-sealed-reference-coverage-design.md) retains independently selected agreement and reference receipts, ordered coverage and exact union/complement arithmetic; fresh original evidence remains mandatory.

[Reference depth source qualification](2026-11-29-apexes-reference-depth-source-design.md) rechecks independently selected original collector journals and ordered manifests against an exact reference depth window, without treating supplied collector integrity as authenticated source provenance.

[Durable reference-depth source witness](2026-11-29-apexes-sealed-depth-source-design.md) seals the original selected coverage and exact collector identity mappings and classifications, requiring fresh original evidence without granting provenance or runtime authority.

[Opt-in periodic coherent candidates](2026-11-29-apexes-periodic-candidate-capture-design.md) inspect completed callback boundaries without publishing an authoritative intermediate checkpoint or consuming the existing one-time claim.

[Managed continued periodic execution qualification](2026-11-29-apexes-periodic-execution-design.md) exercises detached executed prefixes and terminal failure isolation with real PostgreSQL; exact whole-row commitments are required to qualify historical prefix extension before multi-boundary publication.

[Bounded historical periodic journal commitments](2026-11-29-apexes-periodic-row-commitments-design.md) retain exact row commitments under the existing locked inspection and bind the entire detached candidate with separately selected digest and fresh later-prefix qualification; no publication authority.

[Durable detached periodic candidate receipts](2026-11-29-apexes-durable-periodic-candidates-design.md) persist exact selected candidate evidence with bounded canonical framing and fresh later-execution qualification, including terminal rollback isolation; no startup or publication authority.

[Atomic multi-boundary acknowledgement qualification](2026-11-29-apexes-multi-boundary-qualification-design.md) defines the bounded ordered detached receipt proposal and fresh final execution inspection, with an isolated PostgreSQL acknowledgement model; the actual production write path and repeatable recovery remain disabled.

[Rollback-only multi-boundary staging qualification](2026-11-29-apexes-rollback-batch-staging-design.md) stages the exact selected chain against real OMS checkpoint locks and rows with mandatory rollback; no new persistent acknowledgement schema, commit path or recovery authority.

[Managed final-stop rollback staging](2026-11-29-apexes-managed-final-stop-staging-design.md) qualifies the exact actual quiesced final capture and durable selected periodic chain before ordinary publication, keeping diagnostic outcome and acknowledged checkpoint separate.

[Persistent batch acknowledgement schema and inspection](2026-11-29-apexes-persistent-batch-inspection-design.md) reserves the actual bounded batch/member schema, qualifies rollback-only staging and restart-safe exact independently selected inspection; production batch commit and repeatable startup remain disabled.

[Explicit atomic batch publication and outcome inspection](2026-11-30-apexes-atomic-batch-publication-design.md) adds the controlled library-only one-shot commit and independently selected read-only outcome resolution; no default engine wiring, fallback or repeatable startup authority.

[Atomic batch transport ambiguity and cancellation](2026-11-30-apexes-atomic-transport-faults-design.md) qualifies the actual managed atomic path through a test-only PostgreSQL protocol relay with before/after-COMMIT disconnection and synchronized cancellation during staging and acknowledgement. No production transport or repeatable claim authority is introduced.
