# Selected fleet delivery inventory review (#265)

The operator can independently inspect the exact selected fleet incident
history and its durable delivery outbox without attempting delivery,
reading service credentials, mutating either database, or contacting a
receiver. This is a local recorded-state review, not receiver attestation.

## Export

Supply the existing selected fleet configuration, delivery configuration
and retained history head. Retain the emitted inventory digest separately
from the file; the export does not supply independent custody.

```sh
python3 scripts/review_fleet_delivery.py \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite --head-sha256 "$HEAD" \
  --delivery-config selected-delivery.json --delivery-config-sha256 "$DELIVERY_PIN" \
  export --outbox /private/fleet/delivery/outbox.sqlite3 \
  --output /private/fleet/delivery-inventory.json
```

Export opens the existing outbox read-only in a single transaction. It
requires an exact selected history prefix, the original delivery config,
and the complete inventory of expected event bytes and idempotency keys
for that prefix. It refuses missing rows, unexpected schemas, foreign
or altered events and accepted events after pending ones. The canonical
receipt retains sequence numbers, immutable keys and body digests, plus
recorded acceptance states, but no delivery payloads, URLs, credentials
or financial values. Output is private and exclusive; existing files
are not replaced.

## Review

Transfer the receipt and independently retained digest to the reviewer.
The selected configurations and complete selected source history are
still needed; the source outbox and delivery credentials are not.

```sh
python3 scripts/review_fleet_delivery.py \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite --head-sha256 "$HEAD" \
  --delivery-config selected-delivery.json --delivery-config-sha256 "$DELIVERY_PIN" \
  review --receipt /private/fleet/delivery-inventory.json \
  --receipt-sha256 "$RECEIPT_PIN" --output /private/fleet/delivery-review.json
```

The verifier replays the selected history and reconstructs each expected
event key and body digest. It requires canonical exact receipt bytes,
an independently supplied digest, all selection pins, and the entire
expected prefix. Its report separately counts recorded accepted, pending,
and not-yet-enqueued events, and identifies the first pending and
not-yet-enqueued sequences. A lagging outbox may be reviewed, but is
not reported as covering the selected history head even if the later
history suffix has no incident changes. An empty event suffix is valid
and does not establish any receiver acceptance.

The receipt is limited to 4 MiB and the existing 4,096-sweep history
bound. Each review describes a selected historical inventory only.
Recorded acceptance is mutable local state, not a receiver signature;
even a pinned receipt does not prove actual notification, continuous
coverage, latest outbox state, acknowledgement, recovery or trading
authority. Cross-host and physical incident-response qualification remain
outstanding.
