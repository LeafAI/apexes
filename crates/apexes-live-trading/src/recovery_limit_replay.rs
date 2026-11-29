//! F04.05 — qualify registered acceptance callbacks against the exact
//! accepted direct OMS journal. No submission or restore authority.
use apexes_backtest::observation_receipt::{
    AcceptedRiskOrder, CapturedObservations, ObservationError,
};
use apexes_oms::CoherentRecoverySnapshot;
use apexes_risk::RegisteredRiskSnapshot;
use rust_decimal::Decimal;
use std::collections::HashMap;

pub(crate) fn compare_limit_callbacks(
    capture: &CapturedObservations,
    journal: &CoherentRecoverySnapshot,
    opening: &RegisteredRiskSnapshot,
    pristine: &RegisteredRiskSnapshot,
) -> Result<(), ObservationError> {
    use ObservationError::Mismatch as E;
    let closing = capture.registered_risk.as_ref().ok_or(E)?;
    let accepted = capture.order_acceptances.as_deref().ok_or(E)?;
    capture.qualify_order_acceptances(accepted)?;
    let equity = capture.equity_observations.as_deref().ok_or(E)?;
    let prefixes = capture.fill_observation_prefixes.as_deref().ok_or(E)?;
    let ordinals: HashMap<_, _> = journal.accepted_intents.iter().copied().collect();
    let orders: HashMap<_, _> = journal.orders.iter().map(|o| (o.id.0, o)).collect();
    let fills: HashMap<_, _> = journal.fills.iter().map(|f| (f.id, f.order_id)).collect();
    if ordinals.len() != journal.accepted_intents.len()
        || accepted.len() != ordinals.len()
        || orders.len() != journal.orders.len()
        || fills.len() != journal.fills.len()
        || fills.len() != prefixes.len()
    {
        return Err(E);
    }
    // Acceptance must precede the first actual application of its fill.
    let mut first_fill = HashMap::new();
    for (index, prefix) in prefixes.iter().enumerate() {
        let order = fills.get(&prefix.fill_id.0).ok_or(E)?;
        first_fill.entry(*order).or_insert(index);
    }
    for a in accepted {
        let AcceptedRiskOrder::Direct(id) = a.returned else {
            return Err(E);
        };
        let o = orders.get(&id.0).ok_or(E)?;
        let sample = equity
            .get(a.observation.checked_sub(1).ok_or(E)?)
            .ok_or(E)?;
        if ordinals.get(&id.0) != Some(&Decimal::from(a.intent_ordinal))
            || o.venue != a.venue
            || o.symbol != a.symbol
            || o.asset_class != a.asset_class
            || o.side != a.side
            || o.quantity != a.quantity
            || a.applied_fills < sample.applied_fills
            || first_fill.get(&id.0).is_some_and(|i| *i < a.applied_fills)
        {
            return Err(E);
        }
    }
    let inputs = accepted
        .iter()
        .map(|a| (a.at, a.quantity))
        .collect::<Vec<_>>();
    opening
        .qualify_limit_counter_replay(closing, pristine, &inputs)
        .map_err(|_| E)
}
