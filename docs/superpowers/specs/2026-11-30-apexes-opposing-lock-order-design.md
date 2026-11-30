# F04.05 — Opposing lock acquisition and atomic stop refusal

## Qualification scope

The managed final-stop atomic writer remains opt-in. No production code,
startup authority, journal schema or runtime restoration behavior changes.

Extend the actual managed batch transport and contention integration fixture.
Two independent PostgreSQL transactions acquire the head before the claim,
or the batch member table before the order journal. Both locks remain held
while the owner-bound outcome inspector attempts its normal ordered reads.
Require bounded refusal, release only the earlier lock, require refusal again,
then release the remaining later lock and require the exact same independently
selected outcome. Exercise both acknowledged and original-unchanged cases.
No timeout of the test future is accepted as a successful refusal.

Separately exercise the actual managed atomic final-stop runner when an explicit
stop lacks an earlier candidate and when the sender closes without delivering a
stop. In both cases require the specific diagnostic refusal, engaged health gate,
no retained candidate or selected intent, the original head and sole startup
claim, and empty boundary, batch and member tables. Unlike rollback-only
staging, atomic diagnostic refusal must not fall back to ordinary publication.

## Verification and limits

Rust 1.99.0 locked targeted PostgreSQL integration tests passed locally:
atomic final-stop refusal, competing batch writers, and the five existing
transport interruption/cancellation scenarios with the new paired locks.
Hosted CI and independent review remain required. Reverse-order held locks
are not a proof of all live deadlock cycles; deliberately synchronized opposing
waits and additional cancellation/stop interleavings remain to be qualified.
Repeatable recovery authority and authoritative runtime application stay disabled.
