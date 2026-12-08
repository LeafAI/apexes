# Exact live fee identity and dual-clock expiry (F04.03 / #253)

The authenticated live fee observation now retains its exact selected
instrument, including market type, base and quote, venue, product,
multiplier, tick and lot metadata. An observation detached from the
adapter cannot be attached to a different contract or changed rules.
Explicit depth product identity must also match the selected instrument.
Spot uses the bounded canonical wallet-pair identity, and both Spot and
USD-M require positive tick and lot sizes. Frozen simulated fee schedules
retain their existing session scope and are not upgraded to authenticated
evidence or tied to mutable tick/lot rules.

The cache uses a nonblocking short write-lock on reads to sample both
wall and monotonic time consistently with publication. Every observation
expires if the source age exceeds five minutes on the wall clock, or
if the age at admission plus monotonic elapsed time exceeds five
minutes. Identical repeat responses do not extend that lifetime.
Expired evidence is no longer available; its timestamp and value remain
as the existing per-slot replay watermark.

An observed regression on either clock invalidates all selected slots
and fences the active refresh. Even after the clocks recover, that
generation cannot publish. A subsequent generation must present a
strictly newer source timestamp than the pre-regression wall watermark.
Superseded refreshes cannot affect the clock watermark. The existing
32-symbol bound, generation fencing, duplicate refusal and timeout
handling remain unchanged. Source ages are checked again at callback
attachment against decision time.

These changes do not establish venue reachability, authenticated
account identity, strategy allocation, executable liquidity, or
production qualification. No extra polling, order admission or
settlement behavior is added. Local evidence uses fixture schedules.
