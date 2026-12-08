# Explicit fresh-paper timer capture (#252)

The existing paper runner uses historical event time and a stream-gated
stop. That path must not silently activate consumer-time strategy timers
or treat a stream close as an acknowledged stop. This change adds an
explicit fresh-paper library entry point:

    apexes_paper::run_paper_trading_with_timer_capture(
        config, &registry, selected_live_stream, strategy, stop_rx
    ).await

The caller supplies the direct fallible live stream and owns the explicit
stop sender. This is not a new source connector: the caller must select
the source, validate its identity, and apply any required freshness
policy. The direct path preserves stream failure/EOF instead of using
the broadcast bus, whose sender can outlive a disconnected upstream.
It validates that each observed instrument belongs to the configured
scope.

The strategy must explicitly opt into notification timers. The mode
selects ConsumerUtc, passes the stop signal independently of the
stream, and uses the same simulated matching, EMS, fee, risk and
instrument configuration as the existing paper runner. It refuses
control handles and configured or registry-provided artificial latency,
preserving the unified loop's existing restrictions. No checkpoint
or historical replay is admitted.

On successful acknowledged stop, the API returns the paper report and
a verified pending-timer capture. The caller may retain it using the
existing exclusive canonical evidence export. EOF, dropped stop sender,
foreign instrument, source error and callback failure return an error;
no capture is returned. The API does not itself publish storage or
resume a managed session.

The normal paper entry points retain the historical clock and existing
stop behavior. The main engine's monitoring/control-enabled paper
launch path remains unchanged. Integrating this restricted mode into a
standalone operator launch requires an explicit selection and a
compatible control design; do not bypass control semantics to enable
timers. Dedicated Futures demo admission is unchanged.

The paper crate tests exercise the real Drift interpreter and actual
paper runner, quiet wake, subsequent market decision and timer
rescheduling, pending capture and replay, source failure, scope
refusal, EOF/dropped stop, opt-in, control and latency rejection.
No production service or authenticated venue was contacted. This
qualifies a fresh simulated session, not real-service closed-bar
coverage, managed recovery or authenticated execution.
