#!/usr/bin/env python3
"""Compare two pinned audit bundles around one committed pending-tail replay.

This is a restricted observation contract, not proof of restart, causality,
execution, durability, or authority to acknowledge an event.
"""
import argparse
from contextlib import ExitStack
import sys

import compare_jetstream_inbox_quiescent as quiescent
import jetstream_inbox_audit_bundle as bundles
import review_jetstream_inbox_audit as audit

require = audit.require


def pending(result):
    observation = result["review"]
    count = observation["checkpoint"]["count"]
    progress = observation["recorded_progress"]
    rows = observation["retained_rows"]
    require(observation["committed_high_water"] == count,
            "selected prefix does not cover committed snapshot")
    require(observation["staging_present"] is False,
            "uncertain staging present")
    require(progress["num_ack_pending"] == 1 and progress["num_pending"] == 0,
            "expected exactly one pending acknowledgement and no undelivered work")
    require(progress["delivered_stream_sequence"] == rows[-1]["stream_sequence"]
            and progress["delivered_consumer_sequence"] > progress["ack_floor_consumer_sequence"],
            "pending tail was not the last recorded delivery")
    if count == 1:
        require(observation["retained_floor_producer_sequence"] is None
                and observation["floor_within_independent_checkpoint"] is False
                and progress["ack_floor_stream_sequence"] == 0
                and progress["ack_floor_consumer_sequence"] == 0,
                "first event must have zero recorded floor")
    else:
        require(observation["retained_floor_producer_sequence"] == count - 1
                and observation["floor_within_independent_checkpoint"] is True
                and progress["ack_floor_stream_sequence"] == rows[-2]["stream_sequence"]
                and progress["ack_floor_consumer_sequence"] > 0,
                "floor is not the penultimate selected event")
    return observation


def compare(before, after, selected, policy, prior):
    with ExitStack() as stack:
        first, first_bundle = bundles.review_bundle_in_stack(stack, *before, selected, policy, prior)
        second, second_bundle = bundles.review_bundle_in_stack(stack, *after, selected, policy, prior)
        require(first_bundle.before[:2] != second_bundle.before[:2],
                "before and after use the same directory")
        first_ids = {leaf.before[:2] for leaf in first_bundle.leaves.values()}
        second_ids = {leaf.before[:2] for leaf in second_bundle.leaves.values()}
        require(first_ids.isdisjoint(second_ids), "shared bundle member identity")
        left, right = pending(first), quiescent.quiescent(second)
        require(right["staging_present"] is False, "uncertain staging present")
        for role in ("snapshot", "local"):
            require(left["selected_sha256"][role] == right["selected_sha256"][role],
                    "committed snapshot or local observation changed")
        require(left["retained_rows"] == right["retained_rows"],
                "retained payload mapping changed")
        previous, final = left["recorded_progress"], right["recorded_progress"]
        # Additional consumer deliveries are required; a higher ACK floor
        # alone would be compatible with an ACK of the original delivery.
        require(final["delivered_consumer_sequence"] > previous["delivered_consumer_sequence"],
                "no additional recorded consumer delivery")
        require(final["num_redelivered"] == 0, "redelivery remains outstanding")
        first_bundle.finish()
        second_bundle.finish()
        first_bundle.check()
        second_bundle.check()
        tail = left["retained_rows"][-1]
        return {
            "version": "apexes-inbox-pending-tail-comparison-v1",
            "before_manifest_sha256": first["manifest_sha256"],
            "after_manifest_sha256": second["manifest_sha256"],
            "identity": selected,
            "policy_sha256": policy,
            "checkpoint": prior,
            "snapshot_sha256": left["selected_sha256"]["snapshot"],
            "local_observation_sha256": left["selected_sha256"]["local"],
            "retained_rows": left["retained_rows"],
            "selected_tail": tail,
            "before_recorded_progress": previous,
            "after_recorded_progress": final,
            "additional_recorded_consumer_deliveries":
                final["delivered_consumer_sequence"] - previous["delivered_consumer_sequence"],
            "committed_snapshot_unchanged": True,
            "recorded_retained_mapping_unchanged": True,
            "recorded_pending_tail_to_acknowledged": True,
            "separate_directory_identities_verified": True,
            "independent_execution_verified": False,
            "restart_occurred_verified": False,
            "redelivery_identity_independently_verified": False,
            "causal_ack_verified": False,
            "broker_provenance_verified": False,
            "durable_ack_survival_verified": False,
            "atomic_snapshot_verified": False,
            "complete_stream_history_verified": False,
            "physical_multi_host_qualified": False,
            "cleanup_authorized": False,
            "resume_authorized": False,
            "deployment_authorized": False,
        }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for role in ("before", "after"):
        parser.add_argument("--" + role, nargs=2, required=True, metavar=("DIRECTORY", "SHA256"))
    bundles.add_selection(parser)
    args = parser.parse_args(argv)
    try:
        result = compare(args.before, args.after,
                         {key: getattr(args, key) for key in audit.IDENTITY},
                         args.policy_sha256,
                         {"count": args.checkpoint_count, "sha256": args.checkpoint_sha256})
        print(bundles.canonical(result).decode("utf-8"), end="")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("pending-tail inbox comparison refused", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
