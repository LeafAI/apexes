# F03.02 — Continuous training loss geometry

Part of #247. The isolated queue calibration selects a factor on a
finite configured grid by training mean absolute fill-fraction error.
The existing fit and deletion diagnostics check individual exact
attainability, joint zero-loss feasibility, and sensitivity within that
grid. They do not separate the additional loss imposed by a shared
factor from the loss imposed by the finite grid's resolution.

## Selected evidence and command

```sh
python3 -B scripts/review_queue_continuous_training.py evidence/queue \
  --sha256 "$EXPECTED_SELECTION_DIGEST"
```

The existing descriptor-pinned selection and independent numeric
review are required. The complete original report, including its
holdout predictions at the original selected factor, must validate
before the new diagnostic runs. Only the training observations and
validated training grid enter the geometry calculation. No alternative
holdout predictions, collector invocation or calibration execution
are introduced.

## Algebraic training loss

For a training order with quantity q, observed filled quantity y,
visible ahead v, eligible traded quantity t and factor f in [0,1],
the relaxed fill is min(q,max(0,t-v*f)). The loss is the absolute
difference between that fill and y, divided by q. The mean weights
each training order equally, not by quantity. This continuous rational
relaxation is not the executable Rust Decimal domain.

Each individual loss is piecewise linear. Its only possible interior
knots are (t-q)/v, (t-y)/v and t/v when v is positive. Zero visible
quantity gives a constant loss. Clip the knot domain to [0,1], retain
coincident knots only once, evaluate individual endpoint losses and
accumulate changes in the slope. Sweep the ordered union of knots
exactly, starting from the summed loss at zero. The reconstructed
aggregate must agree with a separate evaluation at one and with every
independently validated grid score. No assumption of convexity is made.

The continuous minimum is the smallest swept endpoint loss. Flat
minimum segments and disconnected minimum components are allowed.
Compute connected closed sublevel components both at the exact
minimum and within the existing absolute two-score rounding band.
Report component counts, isolated points, positive-width components,
total factor width, extreme boundaries and selected-factor membership.
Extreme boundaries alone do not imply that every intervening factor
is a minimizer. The rounding band is a numeric diagnostic, not a
confidence interval.

## Exact decomposition

The selected factor's training error is the sum of four nonnegative
terms:

1. The mean minimum attainable loss of each training observation
   considered independently (the individual attainability floor).
2. The additional minimum loss from requiring one shared continuous
   factor rather than permitting separate per-observation factors.
3. The additional loss of the best configured grid factor compared
   with the continuous shared-factor minimum.
4. The additional loss of the reported selected factor compared
   with the exact configured-grid minimum.

The four terms must reconcile exactly. The first two terms are
model-relative diagnostics, not statistical irreducible noise or
evidence of actual queue behavior. The final term can reflect an
admitted rounding near-tie. Report only aggregate geometry and losses;
do not choose a new executable factor, report individual order IDs,
or enumerate hypothetical holdout fits.

## Resource bounds and verification

Each training row contributes at most three interior knots. The
sweep requires linear sample evaluations, sorting of the knot union
and logarithmic interpolation per configured grid point, not a
quadratic refit or a retained sample-by-knot matrix. The existing
grid-work and rational-bit ceilings are retained, and the additional
knot work is explicitly bounded. The output is fixed-size aggregate
geometry rather than an unbounded list of intervals or candidates.

Fifteen new tests cover between-grid minima, individually unattainable
labels, shared-factor conflict, disjoint minima, plateaus, exact
sublevel crossings, exhaustive small-sample comparisons, linear
sample-evaluation work, inconsistent grid refusal, bounded work,
holdout isolation, pinned-byte selection and redacted CLI refusal.
CI includes the new reviewer. Independent empirical maker-fill and
production depth qualification are still necessary before closing
#247; no deployment authority or empirical confidence is claimed.
