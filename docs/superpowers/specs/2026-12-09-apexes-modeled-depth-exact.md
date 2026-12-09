# F04.03  consistent exact modeled and live depth estimates

The strict historical simulator exposes a detached remaining-depth
snapshot with frozen modeled fees. The live path exposes independently
qualified depth and account commissions. Their source, freshness,
instrument and product admission checks remain separate.

Both admitted paths now call the same bounded best-to-worst depth walk.
Every taken quantity, remaining quantity, quote product, accumulated
notional, midpoint, crossing quote amount, scaled fee and combined cost
must be exactly representable. A nonzero rounded value is refused, not
just one rounded all the way to zero. VWAP and slippage ratios may round
for presentation; slippage is computed once using crossing notional
over exact midpoint notional. Known zero fees remain zero. The modeled
estimate retains its level count and does not consume simulated depth.

The shared walk assumes qualified level ordering and bounds; callers
retain their separate validation and provenance contracts. No changes
to matching, fill execution, account settlement, modeled fee policy,
order admission or live transport are made. The generic standalone
simulator fee estimate retains its existing multiplication semantics;
the shared hypothetical depth estimate explicitly uses exact scaled
quote costs. This may refuse previously rounded hypothetical amounts
or return exact amounts formerly lost to intermediate overflow.

Tests compare both paths against an independent integer oracle, verify
both sides, fractional quantities, tiny representable and
unrepresentable amounts, fee/total boundaries, exact 1000-level capacity
and source distinction. Real venue qualification remains outstanding.
