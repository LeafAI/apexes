# F04.05 successive risk and observation handoff qualification

## Status and scope

This specification records a narrow offline qualification boundary for linking two independently retained, executed strategy runs. It is not a production recovery permit and does not change the one-time startup claim restriction.

The implementation lives in `crates/apexes-live-trading/src/recovery_successor.rs`, primarily `inspect_seeded_risk_successor`. The selected runs are requalified independently against their own coherent checkpoint, EMS journal, retained execution evidence, risk receipts, and durable observation capture before continuity is considered.

The qualification answers only whether the evidence supplied for the two selected runs forms a consistent historical handoff. It does not authorize replay into a live strategy instance, re-enable order submission, prove exactly-once callback delivery, or prove that no external activity occurred between observations.

## Required evidence

Each run must provide:

1. A coherent checkpoint selection with a predecessor receipt, owner fingerprint, strategy parameters, distinct run scope, and monotonically advancing cursor.
2. Independently selected opening and closing wallet evidence for the same owner, venue, asset class, and complete account-wide asset set.
3. A retained closing-position snapshot and independently retained opening tracked-asset allocation.
4. A retained execution receipt and the complete seeded market/circuit/combined/remaining risk qualification receipts.
5. Separately retained opening and closing risk handoff receipts, each selected with its independently delivered digest.
6. A durable observation capture whose digest is bound to the coherent checkpoint boundary.
7. Complete opening-history evidence sufficient to compare the successor's prehistory and overlapping observations with the predecessor capture.

Missing legacy risk handoffs, absent durable capture, unsupported risk state, incomplete account-wide wallet evidence, or missing ledger evidence fail closed.

## Continuity invariants

### Checkpoint and run identity

- The successor predecessor checkpoint must equal the predecessor run's selected checkpoint, including its envelope digest and cursor.
- Both runs must retain the same owner fingerprint and initial strategy parameters.
- Run scopes must be distinct.
- Checkpoint ordinals must increase and observed timestamps must not regress.
- A receipt digest supplied independently by the caller must match the exact selected receipt; a digest copied from another run is not interchangeable.

### Wallet and execution interval

- The predecessor closing wallet observation must complete no later than the inspection boundary.
- The successor opening collection must begin no earlier than that boundary.
- Both wallet observations must be account-wide complete and agree on owner, venue, asset class, and every tracked asset balance.
- The successor collection must be ordered and complete; an empty, truncated, or stale collection is not a continuity proof.
- Client order IDs, exchange order IDs, and exchange trade IDs must be unique across the complete two-run union, not merely within adjacent pairs.
- The same fill identity cannot be reused by the successor even if each individual run is internally valid.

### Inventory and ledger

- The predecessor closing-position evidence must be flat.
- The independently retained predecessor ledger must also be flat; a missing position row in one evidence channel cannot override a non-flat row in another.
- Ledger balances must equal the successor's independently selected tracked-asset allocation exactly.
- The successor's own retained closing-position evidence and durable ledger must be flat before this cold-boundary qualification succeeds.
- Decimal quantities are compared exactly. Rounded or presentation-formatted values are not used to infer flatness.

### Risk-state handoff

- The predecessor closing risk receipt is independently selected and requalified against the predecessor's exact coherent boundary and owner.
- Its captured timestamp, registered risk checker state, market-condition monitor state, margin-tier configuration, and coverage flags must agree with the durable observation capture selected for that same boundary.
- A fresh durable-capture read performed during successor qualification is compared again with the independently retained closing snapshot. This closes the gap where the durable capture could change after the closing receipt was first inspected.
- The predecessor closing snapshot must be qualified: either market-monitor or margin-monitor unqualified flags cause refusal.
- The successor opening risk receipt is independently selected and requalified against the successor boundary.
- The successor's actual opening registered risk and market-monitor state must equal the predecessor's actual closing state. A pristine configured checker or a projected state is not a substitute for the observed opening state.
- The successor opening timestamp must be no earlier than the opening observation boundary and no later than the start of the successor terminal interval.
- Margin-tier configuration is compared between the predecessor durable capture and successor durable capture; a changed or missing tier table is not silently accepted.
- Missing opening snapshots and reset-to-pristine state fail closed.

### Observation history

- The predecessor durable capture is re-read from its coherent store and its ledger is selected independently.
- The successor durable capture must contain records strictly after its opening inspection boundary.
- The successor's opening-history overlap must be independently established against the predecessor capture, selected checkpoint, seed, and execution digest.
- When overlapping opening histories are available, the retained agreement must bind both opening marks and their common observation count.
- Suffix-only history, altered prehistory, reordered observations, or a digest selected from another execution fails qualification.

## Failure behavior

A failed identity, interval, wallet, inventory, execution, observation-history, or risk-state check returns a typed refusal. The check is read-only: it does not publish a checkpoint, mutate a risk checker, release a startup claim, modify the order store, or call an exchange gateway.

The caller must not reinterpret a refusal as a cold-start opportunity. A failed handoff is not permission to reset risk state, discard historical observations, or claim a new execution identity.

## Verification matrix

| Boundary | Positive evidence | Refusal evidence |
|---|---|---|
| Checkpoint identity | Exact predecessor receipt and same owner/configuration | Changed envelope, owner, params, cursor order, or reused run scope |
| Wallet | Complete equal asset maps and ordered observation windows | Missing asset, changed balance, incomplete account-wide snapshot, or interval overlap |
| Execution | Disjoint client/order/trade identities | Duplicate identity within or across the run union |
| Inventory | Flat closing positions and exact ledger/allocation balances | Non-flat position, non-flat ledger, or changed allocation |
| Closing risk | Exact timestamp and risk-state match with durable capture | Missing/changed timestamp, registered state, monitor state, tier table, or unqualified coverage |
| Opening risk | Independently selected actual state equal to prior closing state | Missing state, reset state, altered state, or invalid capture interval |
| Observation history | Independently verified overlap and opening-history agreement | Missing overlap, suffix-only replay, altered/reordered prehistory, or wrong execution digest |
| Authority | Offline qualification returns historical evidence only | No startup authority, no claim, and no live order activity are granted |

Unit tests exercise exact closing-capture binding and the independent opening/closing state comparisons. The isolated PostgreSQL integration test `seeded_risk_successor_qualifies_two_actual_flat_executions` exercises the complete two-run path, including actual retained receipts, durable captures, independent store inspection, and the complete opening-history overlap.

## Verification limits and follow-up

The isolated integration fixture uses a private socket-only PostgreSQL 17 instance and mocked exchange/market transports. It demonstrates consistency of the retained evidence and database readback, not exchange-source authenticity, external fee/funding completeness, physical-cluster attestation, or absence of unseen activity between wallet observations.

The broader F04.05 issue remains In Progress. Full production risk/ledger/observation continuity, runtime state application, and repeatable post-execution restart remain separate acceptance gates. External source authenticity/completeness and external fee/funding valuation also remain open. No change in this slice enables repeatable startup claims or live order activity.

## Persistence and compatibility notes

The closing-risk handoff is a separate create-new receipt. Its digest is delivered through an independent channel and is not inferred from a path or from the coherent checkpoint digest. The receipt binds the predecessor checkpoint, owner fingerprint, exact coherent boundary, closing snapshot, and post-acknowledgement retention time. Reopening the receipt checks the independently supplied digest and canonical encoding.

The durable observation capture is separately content-addressed by the coherent boundary. During qualification, the closing receipt is re-inspected against that durable capture. The successor check then reads the durable capture again and compares the newly selected risk fields to the previously selected closing snapshot. This repeated comparison is deliberate: a successful earlier receipt inspection must not be treated as a lease on mutable database state.

Legacy captures that do not carry the required opening or closing risk evidence remain readable only through their compatible historical paths. They do not qualify for this strict risk-successor API. The strict path does not synthesize missing state from launch configuration, default limits, or an empty monitor. A schema upgrade must add an explicit versioned receipt and corresponding tests rather than weakening this refusal.

## Review checklist

- [ ] Verify the predecessor and successor checkpoint receipts are independently selected and exact.
- [ ] Verify the same owner and initial strategy parameters are used for both runs.
- [ ] Verify both run scopes are distinct and cursor order is monotonic.
- [ ] Verify wallet evidence is complete, account-wide, and exact across every asset.
- [ ] Verify execution identity uniqueness over the union of all selected runs.
- [ ] Verify the retained ledger and closing-position evidence are both flat.
- [ ] Verify tracked allocation equals the durable predecessor ledger balances.
- [ ] Verify the closing-risk receipt matches the durable capture timestamp and every risk field.
- [ ] Verify both coverage flags are false in both the receipt and durable capture.
- [ ] Verify the successor opening snapshot equals the predecessor's actual closing state.
- [ ] Verify the successor opening snapshot timestamp lies within the observation interval.
- [ ] Verify retained observation overlap and opening-history agreement.
- [ ] Verify no path in the qualification mutates a checkpoint, risk checker, startup claim, or exchange order.
- [ ] Verify the isolated PostgreSQL fixture is socket-only and disposable.

## Typed refusal ownership

`Identity` covers predecessor linkage, owner/configuration identity, and run-scope separation. `Interval` covers checkpoint and observation ordering. `Wallet` covers account identity, completeness, and exact balance equality. `Inventory` covers non-flat position or ledger evidence and tracked-allocation mismatch. `ExecutionOverlap` covers duplicate client/order/trade/fill identities. `OpeningHistory` covers missing or inconsistent historical observation overlap. `RiskState` covers missing, reset, changed, or unqualified retained risk state. Receipt digest or canonical-encoding failures remain `StrategyRecoveryError::InvalidReceipt` rather than being reclassified as a continuity mismatch.

## Qualification sequence

1. Compare the two immutable recovery selections before doing expensive store inspection. Reject a different predecessor, owner, parameter set, run scope, or non-advancing cursor.
2. Independently inspect both runs' opening/closing wallet pairs and the predecessor/successor risk handoff receipts. Receipt selection is by the exact bytes plus caller-supplied digest; a receipt file path is not identity.
3. Requalify both complete seeded risk witnesses, including their market, circuit, combined, and remaining projections. The projections are retained as evidence but are never used as the actual handoff state.
4. Re-read both coherent durable captures from their own stores. The predecessor ledger and closing-position evidence must be flat and agree with the next run's tracked allocation; the successor must also end flat.
5. Compare the predecessor's independently retained closing snapshot against the freshly read predecessor capture, then compare that actual state with the independently selected successor opening snapshot and successor capture. Missing state or coverage flags fail closed.
6. Compare execution identities and the complete opening-history overlap. Only after every independent selection and comparison succeeds is a historical qualification DTO returned.

No intermediate result is persisted as a new startup receipt. The result is not a reusable authorization token, and re-running the inspection does not advance a claim counter or consume a recovery capability.

## Concurrency and mutation assumptions

The store may be inspected more than once during one qualification. A previous successful read is not assumed to make later reads immutable. In particular, the closing-risk receipt inspection and the later durable-capture inspection are independent reads. The explicit `compare_closing_capture` check binds the latter read to the exact risk snapshot that was selected and authenticated from the closing receipt. If the store changes between those reads, the qualification refuses rather than accepting a stale receipt alongside a newer capture.

The selected receipt files are expected to be private, create-new artifacts. Their independently supplied digests are treated as selection inputs, not as proof that the referenced database state is immutable. Database identity and coherent-boundary checks remain necessary on every store inspection.

## Explicitly out of scope

- Reconstructing or applying a live strategy state from the historical DTO.
- Granting a second or repeatable startup claim.
- Submitting, cancelling, replacing, or reconciling a live exchange order.
- Treating wallet equality at two observations as proof that no intervening activity occurred.
- Treating mocked market/exchange transports as independent source authenticity evidence.
- Claiming that external fee, funding, conversion, or valuation inputs are complete unless their own retained source evidence is qualified.
- Promoting F04.05 to Done; the parent issue remains open until all remaining acceptance criteria are independently satisfied.

A successful result is therefore a bounded statement about the selected evidence set and the exact historical boundaries inspected. It is not a statement about future account state, exchange completeness, runtime process health, or permission to resume execution. Those claims require separate independently sourced evidence and explicit acceptance work.

The qualification output should be retained as audit evidence only, alongside the original independently selected inputs and the test/CI run identifiers.
