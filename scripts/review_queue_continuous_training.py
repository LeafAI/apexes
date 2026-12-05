#!/usr/bin/env python3
"""Exact piecewise-linear training loss geometry, without selecting a new factor."""
import argparse
from collections import defaultdict
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import review_queue_calibration_numeric as numeric
from review_queue_fit_diagnostics import rational, exact_fit

ZERO, ONE = Fraction(0), Fraction(1)
require = numeric.require
BAND = 2*numeric.SCORE_TOLERANCE


def loss(sample, factor):
    """Algebraic relaxation only; no Rust Decimal rounding is simulated."""
    q, y, v, t = sample.quantity, sample.observed, sample.visible, sample.traded
    require(q > ZERO and v >= ZERO and ZERO <= y <= min(q, t)
            and ZERO <= factor <= ONE, "invalid continuous loss domain")
    return numeric.bounded(abs(min(q, max(ZERO, t-v*factor))-y)/q)


def knots(sample):
    q, y, v, t = sample.quantity, sample.observed, sample.visible, sample.traded
    require(q > ZERO and v >= ZERO and ZERO <= y <= min(q,t), "invalid training sample")
    points = {ZERO, ONE}
    if v:
        for numerator in (t-q, t-y, t):
            x = numeric.bounded(numerator/v)
            if ZERO < x < ONE:
                points.add(x)
    return sorted(points)


def accumulate(current, delta):
    return numeric.bounded(current+delta)


def sweep(rows):
    """Build exact aggregate derivative changes and sweep once in order."""
    require(0 < len(rows) <= numeric.MAX_GRID_WORK//5, "continuous work budget exceeded")
    changes = defaultdict(Fraction)
    initial = slope = ZERO
    for sample in rows:
        points = knots(sample)
        values = [loss(sample, x) for x in points]
        initial = accumulate(initial, values[0])
        slopes = [numeric.bounded((b-a)/(r-l))
                  for l,r,a,b in zip(points,points[1:],values,values[1:])]
        slope = accumulate(slope, slopes[0])
        for x, left, right in zip(points[1:-1], slopes, slopes[1:]):
            # Keep coincident breakpoints even if their changes cancel.
            changes[x] = accumulate(changes[x], right-left)
    require(len(changes) <= 3*len(rows), "continuous knot budget exceeded")
    points = [(ZERO, numeric.bounded(initial/len(rows)))]
    previous, value = ZERO, initial
    for x in sorted(changes)+[ONE]:
        value = accumulate(value, numeric.bounded(slope*(x-previous)))
        require(ZERO <= value <= len(rows), "continuous loss outside bounds")
        points.append((x,numeric.bounded(value/len(rows))))
        previous = x
        slope = accumulate(slope, changes.get(x,ZERO))
    endpoint = ZERO
    for row in rows:
        endpoint = accumulate(endpoint, loss(row, ONE))
    require(value == endpoint, "continuous endpoint mismatch")
    return points


def at(points, factor):
    """Interpolate the swept aggregate, including exact endpoint knots."""
    require(ZERO <= factor <= ONE, "factor outside domain")
    lo, hi = 0, len(points)-1
    while hi-lo > 1:
        mid = (lo+hi)//2
        if points[mid][0] <= factor:
            lo = mid
        else:
            hi = mid
    a, y = points[lo]
    b, z = points[hi]
    return numeric.bounded(y+(z-y)*(factor-a)/(b-a))


def sublevel(points, threshold):
    """Closed connected components of piecewise-linear loss <= threshold."""
    result = []
    for (a,y),(b,z) in zip(points,points[1:]):
        if y > threshold and z > threshold:
            continue
        if y <= threshold and z <= threshold:
            low, high = a,b
        else:
            cross = numeric.bounded(a+(threshold-y)*(b-a)/(z-y))
            low,high = (a,cross) if y <= threshold else (cross,b)
        if result and result[-1][1] == low:
            result[-1] = (result[-1][0],high)
        else:
            require(not result or result[-1][1] < low, "overlapping sublevel components")
            result.append((low,high))
    return result


def components_summary(components, selected):
    require(bool(components), "empty continuous minimum set")
    measure = ZERO
    for lo,hi in components:
        require(ZERO <= lo <= hi <= ONE, "invalid continuous component")
        measure = accumulate(measure,hi-lo)
    return {"components":len(components),
            "isolated_points":sum(lo == hi for lo,hi in components),
            "positive_width_components":sum(lo < hi for lo,hi in components),
            "total_factor_width":rational(measure),
            "lowest_factor_boundary":rational(components[0][0]),
            "highest_factor_boundary":rational(components[-1][1]),
            "selected_inside":any(lo <= selected <= hi for lo,hi in components)}


def geometry(rows, errors, selected):
    require(bool(errors) and selected in errors and
            len(rows)*len(errors) <= numeric.MAX_GRID_WORK, "invalid selected grid")
    points = sweep(rows)
    require(all(at(points,factor) == error for factor,error in errors.items()),
            "continuous sweep and selected grid disagree")
    minimum = min(y for _,y in points)
    grid_min = min(errors.values())
    selected_loss = errors[selected]
    require(minimum <= grid_min <= selected_loss <= ONE, "loss decomposition mismatch")
    exact = sublevel(points,minimum)
    near = sublevel(points,min(ONE,minimum+BAND))
    # Each independently invertible label contributes zero individual loss.
    # The sum of individual attainable minima is a lower bound, not a
    # fitted model: each sample may attain its own minimum at another factor.
    per_row_floor = ZERO
    no_fit = 0
    for row in rows:
        best = min(loss(row,x) for x in knots(row))
        require((best == ZERO) == (exact_fit(row) is not None), "individual fit mismatch")
        no_fit += int(best > ZERO)
        per_row_floor = accumulate(per_row_floor,best)
    per_row_floor = numeric.bounded(per_row_floor/len(rows))
    require(per_row_floor <= minimum, "individual loss floor exceeds common minimum")
    parts = (per_row_floor, minimum-per_row_floor, grid_min-minimum, selected_loss-grid_min)
    require(sum(parts,ZERO) == selected_loss and all(p >= ZERO for p in parts),
            "loss decomposition does not reconcile")
    directions = {"rising":0,"falling":0,"flat":0}
    for (_,y),(_,z) in zip(points,points[1:]):
        directions["rising" if z>y else "falling" if z<y else "flat"] += 1
    return {"training_samples":len(rows),"configured_grid_factors":len(errors),
            "interior_knots":len(points)-2,"linear_segments":len(points)-1,
            "segment_direction_counts":directions,
            "individually_unattainable_labels":no_fit,
            "continuous_minimum_mean_absolute_error":rational(minimum),
            "configured_grid_minimum_mean_absolute_error":rational(grid_min),
            "selected_mean_absolute_error":rational(selected_loss),
            "selected_factor":rational(selected),
            "selected_loss_decomposition":{
                "individual_attainability_floor":rational(parts[0]),
                "additional_common_factor_loss":rational(parts[1]),
                "additional_configured_grid_loss":rational(parts[2]),
                "additional_selected_factor_loss":rational(parts[3])},
            "exact_minimum_set":components_summary(exact,selected),
            "continuous_rounding_band_set":components_summary(near,selected),
            "rounding_band_absolute":rational(BAND),
            "loss_at_domain_endpoints":{"zero":rational(points[0][1]),
                                        "one":rational(points[-1][1])}}


def diagnostics(inputs, report):
    grid = numeric.review_details(inputs,report)
    return geometry(grid.training,grid.errors,grid.selected)


def review(root, selected):
    with numeric.selected_inputs(root,selected) as (marker,inputs,report):
        result = diagnostics(inputs,report)
        return {"schema_version":1,"kind":"queue_continuous_training_geometry",
                "selection_sha256":selected,"input_sha256":marker["input_sha256"],
                "report_sha256":marker["report_sha256"],"binary_sha256":marker["binary_sha256"],
                "evidence":marker["evidence"],**result,
                "selected_bytes_verified":True,"numeric_comparison_performed":True,
                "continuous_loss_is_algebraic_only":True,
                "holdout_used_for_factor_selection":False,
                "new_production_factor_selected":False,"calibration_reexecuted":False,
                "statistical_confidence_established":False,"independent_provenance_verified":False,
                "empirical_calibration_qualified":False,"deployment_authorized":False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,ArithmeticError,RecursionError,
            evidence.AcquisitionError):
        print("Queue continuous training review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
