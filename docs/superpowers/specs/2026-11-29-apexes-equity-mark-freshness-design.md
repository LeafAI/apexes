# F04.05 — Per-sample causal equity mark freshness

## Contract

Independent read-only equity replay maintains each actual consumed
MarkPrice value and its original source timestamp, keyed by the
scoped base asset. Only known instrument/venue marks with positive
bounded price and source time no later than completed availability
qualify. Reject source timestamp regression even if the consumer
cursor advances. Conflicting equal-source-time prices are ambiguous
and refuse; identical duplicates are allowed but do not renew age.

At each retained equity sample every nonzero nonquote balance must
have a causal mark at most five minutes old relative to that sample's
completed observation cursor. The five-minute inclusive bound extends
the opening mark rule. Zero balances need no valuation; the quote
of record remains unmarked. Do not substitute trade prints, tick
quotes, reporting price seeds or future observations. Require exact
replayed inputs, computed total and dispatched value as before.

Fresh replacement can qualify an equity sample after the prior
mark expires only if no earlier sampled equity relied on expired
evidence. Validate all consumed mark updates for causal source order
even when the corresponding balance is zero. This qualifies retained
selected histories, not exchange-data authenticity or wall-clock
acquisition. Do not alter the ordinary runtime mark map, margin
replay, risk dispatch, startup admission or restoration authority.

## Independent tests

Extend the actual-ledger equity replay fixture with independently
rehashed ConsumerUtc histories and arithmetically self-consistent
captured samples. Check:

- A tick at source age 300 seconds qualifies the retained mark;
  age 301 seconds refuses.
- A newly observed mark at the later sample qualifies fresh
  replacement.
- An identical duplicate at age 300 qualifies; at 301 refuses.
- Regressing source time and conflicting equal-time price refuse.
- A later replacement itself older than five minutes refuses.
- A quote-only opening followed by acquisition without a mark
  refuses the nonzero base balance at the next sample.

Existing first-sample freshness, changed wallet, future mark
substitution, missing mark and legacy evidence refusals remain.
All comparisons require exact selected receipt and replayed ledger.

## Verification and limits

All 266 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks passed with Rust 1.99.0 locked. The new expiration and
regression cases exercise independently rehashed captured histories
against the actual isolated ledger. Managed recovery regressions pass,
but an explicit managed stale/reordered mark comparison remains to
be qualified. Full workspace build/test, remote CI, independent
review and real-service qualification remain outstanding.

## Next

Exercise managed receipt-bound risk progression refusal of expired
and reordered marks and positive fresh replacement, with independently
selected observation history, exact equity inputs and durable witness
requalification. Preserve existing flat-only successor and startup gates.
