# F04.03 — Strategy trading-rule source labels

The native `InstrumentContext::rules_source()` and Drift `ctx.market.rules_source` distinguish three states:

- `SessionSupplied` / `session_supplied`: a rule snapshot from the session configuration. This does not establish effective exchange rules at the event time.
- `SimulatedBoundedSpotIoc` / `simulated_bounded_spot_ioc`: caller-configured Binance Spot IOC simulation constraints, read from the same matching engine that applies the modeled IOC policy. These do not represent authenticated exchange rules or all execution constraints.
- `None` / `null`: no rule snapshot is available. Unrestricted simulation and unsupported executors do not synthesize rules from instrument tick or lot sizes.

The shared event loop resolves the unique event instrument before reading the simulated policy. A session-supplied rule snapshot takes precedence; simulated constraints fill only the absent case. An ambiguous symbol, wrong venue or unsupported asset class cannot qualify for the modeled fallback. This read-only context does not change order conformity, validation, matching or risk decisions.

Native rules retain Decimal precision. Drift uses its existing numeric representation, and the source label does not confer admission authority. Historical rule effective intervals, independent source identities, retention and authentication remain outside this contract.

Verification uses actual replay and Drift callbacks for bounded and unrestricted simulations, with exact configured values, missing-source semantics, and session precedence. Probe intents are not submitted in the source-label replay fixture.
