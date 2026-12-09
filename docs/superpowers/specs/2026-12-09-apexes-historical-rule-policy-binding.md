# F04.03: historical IOC callback policy binding

An independently selected rule digest establishes consistency with supplied
local evidence; it does not authenticate an exchange or certify historical
upstream completeness. The replay executor retains the exact selected
symbol rule map and maximum reference age and attaches the context only
when the simulator uses the same complete execution policy.

At callback time the selected provenance is exposed only when the modeled
rule equals all five selected rule values, the bounded policy covers the
entire configured Spot inventory, the policy values are valid, and the
observation and decision timestamps are both inside the selected half-open
effective interval. A future observation is not covered. Bars are observed
at close, not open; malformed reversed intervals cannot qualify. V1
remains policy-only, V2 additionally requires exact instrument identity
and increments. The native metadata includes the selected rules and age;
Drift additionally exposes the selected rule count and reference age.
Session-supplied rule values keep precedence and failed qualification
leaves the ordinary modeled rule snapshot unchanged.

Historical event verification rejects explicit non-Spot depth and Futures
mark-price observations for both legacy and V2 selections. Unscoped depth
continues to rely on the selected local dataset rather than independent
product evidence. Legacy evidence serialization and digest commitments
remain unchanged; stricter event qualification can refuse an inconsistent
legacy replay. No trading admission, matching, or valuation changes.

Qualification covers each individual rule field, the complete rule map,
duplicate/missing keys, 128-instrument bounds, V1/V2 distinctions,
product ambiguity, causal observation and decision times, session
precedence, simulator-policy mismatch and native/Drift replay readback.
Actual exchange source attestation remains external.
