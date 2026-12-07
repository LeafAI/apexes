# JetStream application replay after immediate broker process loss (#240)

The existing strict cursor-retention drills deliberately measure 500 ms
(single-node) or 1,000 ms (three-replica cluster) of quiescence. Do not
replace or relax those tests. A separate local trial with NATS 2.15.3
and `sync_interval: always` reproduced an acknowledged consumer floor
regressing from sequence 1 to 0 after immediate SIGKILL. An ACK response
is not a broker persistence barrier for consumer state.

This test qualifies a narrower, application-level property: exact
retained local inbox events can be replayed idempotently even if the
broker forgets its acknowledgement cursor. A confirmed application
receipt is the retained event itself, not an external trading effect.

## Selected fixture

The ignored Rust integration test uses the actual Apexes
`ProducerOutbox`, `ConsumerInbox`, `JetStreamPublisher`,
`JetStreamConsumer` and `InboxTail`, with the pinned local NATS server,
an ephemeral token, an isolated single-subject limits-retention stream,
bounded capacity and one explicit-ack pull durable. It uses a private
temporary store, `sync_interval: always`, and no external broker.

1. Publish three distinct canonical events through the outbox.
2. Commit and acknowledge the first; commit the second without ACK.
   Kill the original broker with no deliberate quiescence, client
   drain or graceful broker shutdown.
3. Reopen the original store; require the exact three original payloads,
   headers, sequence range, and original durable (no provisioning).
   Its acknowledgement floor may regress but cannot exceed the only
   confirmed ACK. Reopen both original application journals. An exact
   replay of either committed event must not append a second copy.
   The third must be appended exactly once after the outstanding second
   event is redelivered and acknowledged.
4. Kill directly after the third event's confirmed ACK, reopen the
   original store and both journals, publish event four through the
   outbox and use a fresh InboxTail for the selected four-event prefix.
   Every event must appear once, in order, in the local prefix, and
   the broker floor must converge to four. Verify original payloads
   and no outstanding producer record.
5. Separate negative fixtures deliberately introduce a producer gap
   and a conflicting repeated ID beyond the broker deduplication
   window. After abrupt restart, each must refuse the invalid event,
   leave the broker floor at the first valid message and preserve the
   exact original local prefix. No replacement consumer, retry
   through a failed tail, or automatic recovery is allowed.

Each trial is bounded by a test timeout. The test records actual
observed recovered floors and signal dispatch duration. It does not
force a particular amount of broker regression: a broker retaining
its ACK is also a valid observation. A missing original retained
message or durable is a failed test, not a reason to reconstruct
the broker state from the local journal.

## Running

CI invokes this real-server integration through the existing pinned
JetStream dependency check, with all three ignored cases selected.
For a trusted local copy of NATS 2.15.3:

```sh
APEXES_TEST_NATS_SERVER=/absolute/path/nats-server \
  cargo test -p apexes-message-bus --locked --test jetstream_immediate_recovery \
  -- --ignored --test-threads=1 --nocapture
```

No deliberate wait before a crash is not a zero-latency guarantee.
This test does not qualify power loss, simultaneous process or
filesystem failure, multi-machine operation, rollback of local
journals, arbitrary business effects, exactly-once external
processing, production durability, or deployment. It does not
change the strict cursor retention drill, broker storage policy for
production or existing transport admission rules. Physical multi-host
and power-loss qualification remain outstanding.
