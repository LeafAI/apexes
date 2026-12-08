#!/usr/bin/env python3
"""Compare independently selected, quiescent inbox audit bundles offline.

The two observations do not prove that a restart occurred. This strict
comparison is for a fully acknowledged, unchanged selected prefix, not for
active recovery or monotonic-but-changing delivery.
"""
import argparse
from contextlib import ExitStack
import sys

import jetstream_inbox_audit_bundle as bundles
import review_jetstream_inbox_audit as audit

require = audit.require


def quiescent(result):
    observation = result["review"]
    count = observation["checkpoint"]["count"]
    progress = observation["recorded_progress"]
    require(observation["committed_high_water"] == count,
            "selected prefix does not cover committed snapshot")
    require(observation["retained_floor_producer_sequence"] == count
            and observation["floor_within_independent_checkpoint"] is True,
            "selected prefix is not fully acknowledged")
    require(progress["num_ack_pending"] == 0 and progress["num_pending"] == 0,
            "recorded pending work")
    require(progress["ack_floor_consumer_sequence"] == progress["delivered_consumer_sequence"]
            and progress["ack_floor_stream_sequence"] == progress["delivered_stream_sequence"]
            and progress["ack_floor_stream_sequence"] ==
            observation["retained_rows"][-1]["stream_sequence"],
            "recorded floor does not cover delivered prefix")
    return observation


def compare(before, after, selected, policy, prior):
    """Keep both independently selected directories and leaves pinned."""
    with ExitStack() as stack:
        first, first_bundle = bundles.review_bundle_in_stack(stack, *before, selected, policy, prior)
        second, second_bundle = bundles.review_bundle_in_stack(stack, *after, selected, policy, prior)
        require(first_bundle.before[:2] != second_bundle.before[:2],
                "before and after use the same directory")
        first_ids = {leaf.before[:2] for leaf in first_bundle.leaves.values()}
        second_ids = {leaf.before[:2] for leaf in second_bundle.leaves.values()}
        require(first_ids.isdisjoint(second_ids), "shared bundle member identity")
        left, right = quiescent(first), quiescent(second)
        # Identical bytes are possible for two separately obtained
        # quiescent observations. Never require different hashes or infer
        # independent execution from different inode identities.
        require(left["selected_sha256"] == right["selected_sha256"],
                "recorded original observation bytes differ")
        require(left == right, "quiescent recorded observation differs")
        first_bundle.finish()
        second_bundle.finish()
        first_bundle.check()
        second_bundle.check()
        return {
            "version": "apexes-inbox-quiescent-comparison-v1",
            "before_manifest_sha256": first["manifest_sha256"],
            "after_manifest_sha256": second["manifest_sha256"],
            "identity": selected,
            "policy_sha256": policy,
            "checkpoint": prior,
            "committed_high_water": left["committed_high_water"],
            "staging_present": left["staging_present"],
            "recorded_progress": left["recorded_progress"],
            "retained_rows": left["retained_rows"],
            "selected_bytes_agree": True,
            "recorded_quiescent_prefix_agrees": True,
            "separate_directory_identities_verified": True,
            "independent_execution_verified": False,
            "restart_occurred_verified": False,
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
        print("quiescent inbox comparison refused", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
