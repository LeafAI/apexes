# F04.02 — Consumer clock sample continuity

The live consumer observation clock retains its last accepted sample across cancelled notification-timer waits. Sampling does not dispatch a callback or advance the timer schedule. A regressing sample is refused even if the preceding sample came from a wait cancelled by a market or stop branch. The market timestamp and timer wake paths share this clock watermark.

A successful wake returns the observed UTC time rather than the nominal timer deadline. The existing schedule advance still determines due notifications. No synthetic market event is introduced. The public independent wait primitive retains its existing contract; checked sampling is internal to the consumer clock. Historical replay pacing is unchanged.

Paused-clock regressions qualify cancelled wait, regression refusal, equal timestamp acceptance, market transition, late wake and no duplicate timer consumption. These tests do not authenticate UTC, establish real-service timing accuracy or qualify production readiness.
