# Selected-fleet incident webhook delivery (F07.02, #265)

The one-shot fleet delivery command uses the existing selected-session
incident history. It sends only exact observed health/snapshot changes
from an independently selected history suffix, not account values,
operator identities, source tokens, financial receipt preimages or
engine commands. It complements, rather than replaces, the existing
individual session alert relay and shared acknowledgement API.

## Independently select the history and recipient

Use the original fleet configuration and its independently retained
SHA-256. Select a known history head and choose a baseline head
explicitly. Normally use the current independently reviewed head as
the baseline to begin notifying about subsequent sweeps only. The
genesis digest (64 zeroes) explicitly selects the whole history,
including the initial state observations; it is not an implicit
default.

Create a separately reviewed delivery selection JSON:

    {
      "schema_version": 1,
      "fleet_config_sha256": "REVIEWED_FLEET_CONFIG_SHA256",
      "baseline_head_sha256": "REVIEWED_BASELINE_HEAD_SHA256",
      "webhook": "https://notifications.example.org/fleet"
    }

Select the actual delivery configuration file digest independently.
Use an authorized HTTPS destination with no URL user information,
query or fragment. Store its dedicated bearer token in the local
APEXES_FLEET_INCIDENT_WEBHOOK_TOKEN environment variable; never put
credentials in the config, argv, history, or report. No fleet viewer
credential or source connection is used by the delivery command.

## Preview without sending

    python3 -B scripts/deliver_fleet_incidents.py preview \
      --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
      --history /private/fleet/history/incidents.sqlite \
      --head-sha256 "$SELECTED_HEAD" \
      --delivery-config delivery.json --delivery-config-sha256 "$DELIVERY_PIN"

Preview replays and verifies the full selected history and exact
baseline, and emits selected sweep/event counts and immutable event
body digests and idempotency keys. It does not require a credential,
create a state directory, poll engines, or send anything.

## Explicit delivery

Use the same independent pins and a separate absolute private
state directory:

    python3 -B scripts/deliver_fleet_incidents.py deliver \
      --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
      --history /private/fleet/history/incidents.sqlite \
      --head-sha256 "$SELECTED_HEAD" \
      --delivery-config delivery.json --delivery-config-sha256 "$DELIVERY_PIN" \
      --state-dir /private/fleet/delivery \
      --confirm deliver-selected-fleet-incidents

The delivery state is bound to the exact configuration bytes,
including recipient and baseline, and the complete observed prefix.
Before any POST, one SQLite transaction commits the verified new
history suffix and all pending event bytes, including the selected
head if no state changed in the suffix. A private advisory lock
prevents overlapping cooperating delivery processes. A later invocation
must supply the same delivery selection and a verified identical or
extended history; rollback, missing/altered events and recipient
changes refuse. No pruning or silent reinitialization occurs. A new
recipient or baseline requires a separately reviewed configuration
and state directory; review the risk of duplicate notification before
doing so.

Each changed sweep produces one canonical event with exact observed
changes, sequence, source digests and observation interval. An
unchanged sweep produces no notification. An unavailable sample or
later observed state is never described as proven recovery. The
immutable idempotency key binds the delivery config digest and exact
body. The existing verified-TLS webhook transport disables redirects
and proxy discovery. No arbitrary source credential is configured.

Deliver at most eight events per invocation in chronological order.
Record only a successful 2xx response as accepted. After a failure,
leave that event pending and stop the batch. In the ambiguous case
of remote acceptance followed by a lost response or failed local
commit, the next explicit invocation sends the same key and bytes.
The receiver must independently deduplicate that key. An accepted
HTTP response is not proof of downstream notification or operator
acknowledgement. Keep the private SQLite state and independently
retained history intact; this is not externally tamper-proof custody.

Exit 0 means the selected events have no pending deliveries; exit 2
means delivery failed or pending work remains. Exit 1 means refusal
or local failure. The report does not assert continuous coverage,
recovery, acknowledgement or trading authority. No automatic
scheduler is configured; an operator may separately schedule
explicit invocations with independently selected advancing heads.

## Verification boundary

Tests exercise actual disposable fleet observations and private SQLite
state, immutable retry, committed-before-send behavior, retained-prefix
and no-change-suffix rollback refusal, corrupted event and acceptance
order refusal, independent baseline/head/recipient selection, bounded
batches, lock contention and actual HTTPS POST with a disposable
certificate. An untrusted certificate or redirect refuses, and a
subsequent successful response accepts the exact retained event.
Existing session delivery and fleet observation/history suites remain
in CI. No real external recipient, live multi-host incident response or
independent external custody is qualified by this local evidence.
