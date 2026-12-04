#!/usr/bin/env python3
"""Review sampled recovery-point coverage from selected paired backup evidence.

Offline only: no restore, deletion, database connection or production RPO claim.
"""
import argparse
from pathlib import Path
import sys

import backup_inventory as b

MAX_HORIZON_SECONDS = 3650 * b.DAY
MAX_GAP_EXAMPLES = 64


def review_window(as_of, start, maximum_age):
    b.integer(as_of, 1, b.MAX_EPOCH)
    b.integer(start, max(1, as_of - MAX_HORIZON_SECONDS), as_of - 1)
    b.integer(maximum_age, 1, MAX_HORIZON_SECONDS)


def segment(point, start, end, maximum_age):
    # A previous point can anchor the review start. In its absence,
    # do not invent a point at the start or label the gap zero.
    if point is None:
        return {
            "start": start, "end": end, "previous_pair_id": None,
            "previous_capture_at": None, "age_at_start_seconds": None,
            "age_at_end_seconds": None, "uncovered_seconds": end-start,
            "reason": "no_preceding_recovery_point",
        }
    capture = point["captured_at"]
    age_start, age_end = start-capture, end-capture
    uncovered = max(0, end-max(start, capture+maximum_age))
    return {
        "start": start, "end": end, "previous_pair_id": point["id"],
        "previous_capture_at": capture, "age_at_start_seconds": age_start,
        "age_at_end_seconds": age_end, "uncovered_seconds": uncovered,
        "reason": "maximum_age_exceeded" if uncovered else None,
    }


def coverage(pairs, start, as_of, maximum_age):
    """Measure left-limit age immediately before each subsequent capture.

    Inputs are validated full pairs, each at the earlier engine capture
    instant. Capture timestamps are evidence proxies, not point-in-time
    database recovery timestamps. The previous point at start is selected
    inclusively. A point at as_of can reduce final age to zero but cannot
    retroactively cover an earlier interval.
    """
    ordered = sorted(pairs, key=lambda p: p["captured_at"])
    anchor = None
    later = []
    for p in ordered:
        if p["captured_at"] <= start:
            anchor = p
        else:
            later.append(p)
    latest = ordered[-1] if ordered else None
    preceding = anchor
    cursor = start
    covered = 0
    missing = 0
    overdue = 0
    violations = 0
    longest_known_age = None
    worst = None
    examples = []

    def observe(end):
        nonlocal covered, missing, overdue, violations, longest_known_age, worst
        if end == cursor:
            return
        row = segment(preceding, cursor, end, maximum_age)
        gap = row["uncovered_seconds"]
        covered += end-cursor-gap
        if preceding is None:
            missing += gap
        else:
            overdue += gap
            age = row["age_at_end_seconds"]
            if longest_known_age is None or age > longest_known_age:
                longest_known_age = age
        if row["reason"] is not None:
            violations += 1
            if len(examples) < MAX_GAP_EXAMPLES:
                examples.append(row)
            if worst is None or gap > worst["uncovered_seconds"]:
                worst = row

    for point in later:
        observe(point["captured_at"])
        cursor = point["captured_at"]
        preceding = point
    observe(as_of)
    final_age = as_of-latest["captured_at"] if latest else None
    # A final instant with no prior point is unknown even if a
    # zero-duration segment would otherwise disappear.
    ready = anchor is not None and missing == 0 and overdue == 0
    return {
        "eligible_pairs": len(ordered),
        "points_inside_window": sum(start <= p["captured_at"] <= as_of for p in ordered),
        "anchor_pair_id": anchor["id"] if anchor else None,
        "anchor_capture_at": anchor["captured_at"] if anchor else None,
        "latest_pair_id": latest["id"] if latest else None,
        "latest_capture_at": latest["captured_at"] if latest else None,
        "age_at_review_seconds": final_age,
        "maximum_observed_known_age_seconds": longest_known_age,
        "window_seconds": as_of-start,
        "covered_seconds": covered,
        "missing_predecessor_seconds": missing,
        "overdue_seconds": overdue,
        "violation_segments": violations,
        "worst_uncovered_segment": worst,
        "violation_examples": examples,
        "omitted_violation_examples": violations-len(examples),
        "capture_age_coverage_met": ready,
    }


def review(policy_path, policy_sha, inventory_path, inventory_sha, root,
           as_of, start, maximum_age):
    review_window(as_of, start, maximum_age)
    b.require(Path(policy_path).absolute() != Path(inventory_path).absolute(),
              "policy and inventory must be separate files")
    with b.pinned_metadata(policy_path, policy_sha) as policy, \
            b.pinned_metadata(inventory_path, inventory_sha) as inventory:
        policy = b.validate_policy(policy, as_of)
        pairs = b.validate_inventory(inventory, policy, as_of, root)
        fresh = [p for p in pairs if p["restore_fresh"]]
        retention = b.plan(pairs, policy, as_of)
        all_points = coverage(pairs, start, as_of, maximum_age)
        fresh_points = coverage(fresh, start, as_of, maximum_age)
        result = {
            "schema_version": 1,
            "kind": "offline_paired_recovery_capture_coverage",
            "deployment": policy["deployment"],
            "policy_sha256": policy_sha,
            "inventory_sha256": inventory_sha,
            "as_of": as_of,
            "window_start": start,
            "maximum_capture_age_seconds": maximum_age,
            "capture_time_convention": "earlier_engine_capture",
            "restore_freshness_convention": "evaluated_at_review_instant",
            "retention_inventory_ready": retention["inventory_ready"],
            "all_validated_pairs": all_points,
            "fresh_restore_pairs": fresh_points,
            "stale_restore_pair_count": len(pairs)-len(fresh),
            "review_thresholds_met": retention["inventory_ready"] and
                                     fresh_points["capture_age_coverage_met"],
            "artifact_bytes_verified": True,
            "atomic_database_consistency_verified": False,
            "point_in_time_recovery_verified": False,
            "historical_restore_availability_verified": False,
            "actual_rpo_verified": False,
            "actual_rto_verified": False,
            "production_qualified": False,
            "deletion_authorized": False,
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--policy-sha256", required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--artifact-root", type=Path, required=True)
    parser.add_argument("--as-of", type=int, required=True)
    parser.add_argument("--window-start", type=int, required=True)
    parser.add_argument("--maximum-capture-age-seconds", type=int, required=True)
    args = parser.parse_args()
    try:
        result = review(args.policy, args.policy_sha256, args.inventory,
                        args.inventory_sha256, args.artifact_root,
                        args.as_of, args.window_start, args.maximum_capture_age_seconds)
    except (ValueError, TypeError, OSError, RecursionError, OverflowError):
        print("Recovery coverage review refused; inspect selected evidence.", file=sys.stderr)
        return 2
    print(b.canonical(result).decode("ascii"), end="")
    return 0 if result["review_thresholds_met"] else 1


if __name__ == "__main__":
    sys.exit(main())
