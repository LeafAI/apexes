# Fresh replay consumer admission after complete outage (#240)

Version 3 of the isolated three-replica complete-outage receipt retains
the admission boundary of the independent replay consumer, in addition
to the version-2 terminal cursor and original durable/stream checks.

After recovering and acknowledging the original durable, require an
explicit consumer-not-found response (HTTP-style code 404, JetStream
error 10014) for the named replay consumer. A missing stream, timeout,
no responders, different API error or already existing consumer does
not authorize creation. Issue exactly one create request, with a
15-second request timeout distinct from the normal five-second
management request timeout. Require the acknowledgement to describe
the expected named consumer and configured filter, replication,
delivery and acknowledgement policy. An ambiguous timeout is fatal
to the drill: never retry the mutation or adopt a consumer that may
have been created by it.

Before binding or pulling, poll read-only consumer info for the
fully current three-replica consumer with four unconsumed messages,
zero stream and consumer ack floors and delivered sequences, zero
pending acknowledgements and zero redeliveries. Retain the actual
observed cursor, leader and followers. Only this admitted consumer
can proceed to the existing exact four-message replay and post-replay
checks. An unsuccessful observation cannot produce a successful
receipt. The existing overall drill deadline still applies.

The creation elapsed nanoseconds measure the successful request on
the isolated host, not the time to availability or completion of
replication. Timeout configuration is not an asserted wall-clock
upper bound on scheduler delays. The evidence is sequential and not
atomic, and assumes the isolated cluster has no competing writers.
There is no production availability SLO or failure probability claim.

The selected offline reviewer accepts versions 1, 2 and 3, requiring
the exact version-specific field inventory. Legacy receipts do not
acquire the new admission claim. Campaign and index review preserve
version-3 selection positions, exact initial-to-terminal named leader
counts, the matching terminal leader from post-replay coverage, and
creation elapsed count/sum/extrema. Missing legacy evidence remains
explicit. Names do not establish cross-execution host identity.
The selected synthetic suite preserves the corresponding distinction.

Regression tests refuse pre-existing consumers, wrong absence codes,
ambiguous creation failures, wrong configuration and nonempty initial
cursors, and verify version-specific selected-byte closure. Physical
multi-host, host power loss, independent execution, and production
qualification remain outside this evidence.

Run the offline tests and the isolated broker campaign using the
pinned NATS 2.15.3 / nats-py 2.17.0 toolchain:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*jetstream*.py'
python3 -B scripts/qualify_jetstream_outage_campaign.py --nats-server /path/to/nats-server --runs 2 --output /path/to/new-directory
```
