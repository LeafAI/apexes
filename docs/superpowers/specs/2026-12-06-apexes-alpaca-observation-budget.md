# Selected nominal observation budget support (#236)

The selected Alpaca campaign review distinguishes reserved epoch slots,
recorded admission refusals and admitted observation windows. The maximum
epoch count from the selected invocation reserves capacity; an early terminal
campaign may leave slots unstarted. No observations are invented for those
slots. A recorded admission refusal has no admitted observation window.

For each admitted window the selected requested duration is compared with
its recorded monotonic elapsed duration, preserving observed time below,
at or above the nominal limit. The report retains exact nonnegative
within-budget elapsed time, unused nominal duration and recorded overshoot.
The independently reviewed count limit likewise partitions recorded rows
(including repeats) and unused row capacity. A count-limited early stop
can leave nominal time unused; duration-limited windows cannot be early.
Overshoot is not treated as a source or scheduler fault.

The reviewer retains fixed-size per-epoch observations and exact integer
moments (count, sum, squared sum, extrema) across selected collections,
modes, stop reasons and symbol-support classes. Empty populations retain
null extrema, unlike admitted windows with recorded zero elapsed or rows.
Nominal capacity reconciles against the independently checked invocation;
the epoch identities, stops, recorded rows and elapsed durations reconcile
with independent admission and cadence summaries. Missing epoch capacity,
refusal capacity and unused admitted capacity are separate.

No time is inferred between epochs, no unstarted or refused epoch is
interpreted as a zero-row observation, and no requested duration is treated
as source coverage. The report does not estimate arrival rates, source loss,
causality or representative performance. The collector, receipt formats,
retry policy and qualification gates are unchanged. Genuine externally
selected evidence remains necessary to close #236.
