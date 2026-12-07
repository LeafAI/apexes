//! Stable local admission classifications. No gateway or database error
//! string is copied into the managed refusal journal.
use crate::OmsError;

macro_rules! refusals {
    ($($variant:ident => ($code:literal, $detail:literal)),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum ManagedRefusal { $($variant),+ }
        impl ManagedRefusal {
            pub(crate) fn code(self) -> &'static str {
                match self { $(Self::$variant => $code),+ }
            }
            pub(crate) fn detail(self) -> &'static str {
                match self { $(Self::$variant => $detail),+ }
            }
            pub(crate) fn from_code(code: &str) -> Option<Self> {
                match code { $($code => Some(Self::$variant),)+ _ => None }
            }
            #[cfg(test)]
            pub(crate) const ALL: &'static [Self] = &[$(Self::$variant),+];
        }
    };
}

refusals! {
    InvalidIntent => ("managed_spot_invalid_intent", "invalid managed spot order"),
    OutsideScope => ("managed_spot_outside_scope", "symbol is outside managed inventory scope"),
    UnverifiedWorkingReservation => ("managed_spot_unverified_working_reservation", "working order lacks a verified reservation; reconcile before trading"),
    UnresolvedSubmission => ("managed_spot_unresolved_submission", "unresolved submission prevents managed trading"),
    PreflightTimeout => ("managed_spot_preflight_timeout", "spot preflight timed out"),
    InvalidPreflight => ("managed_spot_invalid_preflight", "invalid spot preflight evidence or instrument identity"),
    NonpassiveConformance => ("managed_spot_nonpassive_conformance", "exchange preflight attempted non-passive conformance"),
    MarketBuyCap => ("managed_spot_market_buy_cap", "missing or invalid exchange-enforceable market-buy cap"),
    CommissionEvidence => ("managed_spot_commission_evidence", "missing, invalid or stale Spot commission evidence"),
    DiscountAssetScope => ("managed_spot_discount_asset_scope", "discount fee asset belongs to another managed inventory; disable discount or reconcile scope"),
    SellPriceBound => ("managed_spot_sell_price_bound", "third-asset fee on Spot sells requires a post-only LimitMaker maximum execution-price bound"),
    DiscountBalanceMissing => ("managed_spot_discount_balance_missing", "third-asset discount fee requires fresh balance and quote conversion"),
    DiscountBalanceInvalid => ("managed_spot_discount_balance_invalid", "missing, invalid or stale third-asset fee evidence"),
    FeeNotionalOverflow => ("managed_spot_fee_notional_overflow", "third-asset fee notional overflow"),
    FeeConversionOverflow => ("managed_spot_fee_conversion_overflow", "third-asset fee conversion overflow"),
    DiscountBalanceInsufficient => ("managed_spot_discount_balance_insufficient", "insufficient free third-asset balance for fee reservation"),
    UnexpectedDiscountEvidence => ("managed_spot_unexpected_discount_evidence", "unexpected third-asset fee evidence"),
    NegativeInventory => ("managed_spot_negative_inventory", "negative durable spot inventory; reconcile before trading"),
    WorkingReduction => ("managed_spot_working_reduction", "working orders prevent verified spot reduction"),
    InventoryDiscrepancy => ("managed_spot_inventory_discrepancy", "spot inventory discrepancy; reconcile before trading"),
    FeeReservationOverflow => ("managed_spot_fee_reservation_overflow", "spot fee reservation overflow"),
    OwnedInventoryInsufficient => ("managed_spot_owned_inventory_insufficient", "sale and possible base fee exceed strategy-owned inventory"),
    ReservationOverflow => ("managed_spot_reservation_overflow", "spot reservation amount overflow"),
    WorkingAssetConflict => ("managed_spot_working_asset_conflict", "spend asset reserved or awaiting receipt from a working order"),
    FreeBalanceInsufficient => ("managed_spot_free_balance_insufficient", "insufficient exchange free balance for spot reservation"),
    PreflightUnavailable => ("managed_spot_preflight_unavailable", "managed Spot preflight unavailable or refused"),
    InventoryReadUnavailable => ("managed_spot_inventory_read_unavailable", "managed Spot inventory read unavailable"),
    HealthBlocked => ("managed_spot_health_blocked", "managed trading halted by session health or operator gate"),
    FillDeliveryBlocked => ("managed_spot_fill_delivery_blocked", "managed execution delivery requires recovery"),
    ReservationBreached => ("managed_spot_reservation_breached", "managed reservation breach requires reconciliation"),
    ParentHealthBlocked => ("managed_spot_parent_health_blocked", "managed EMS parent requires reconciled healthy inventory"),
    ParentRouting => ("managed_spot_parent_routing", "managed EMS requires fixed routing"),
    ParentConformance => ("managed_spot_parent_conformance", "managed EMS parent quantity must conform"),
    ChildConformance => ("managed_spot_child_conformance", "managed EMS child quantity must conform"),
    ParentAssetsConflict => ("managed_spot_parent_assets_conflict", "managed EMS parent conflicts with working order assets"),
    ParentCapitalRefused => ("managed_spot_parent_capital_refused", "managed parent capital check or reservation refused"),
    LeaseUnavailable => ("managed_spot_lease_unavailable", "managed inventory lease unavailable"),
}

impl ManagedRefusal {
    pub(crate) fn rejection(self) -> ManagedAdmissionFailure {
        ManagedAdmissionFailure {
            code: self,
            error: OmsError::OrderRejected {
                reason: self.detail().into(),
            },
        }
    }

    pub(crate) fn with_error(self, error: OmsError) -> ManagedAdmissionFailure {
        ManagedAdmissionFailure { code: self, error }
    }
}

/// Preserve the original caller-visible error while retaining only the
/// stable code and fixed local detail. Do not infer causes from error text.
pub(crate) struct ManagedAdmissionFailure {
    pub(crate) code: ManagedRefusal,
    pub(crate) error: OmsError,
}

impl From<OmsError> for ManagedAdmissionFailure {
    fn from(error: OmsError) -> Self {
        ManagedRefusal::InventoryReadUnavailable.with_error(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_codes_are_unique_and_roundtrip_with_fixed_details() {
        let mut codes = std::collections::BTreeSet::new();
        for &code in ManagedRefusal::ALL {
            assert!(codes.insert(code.code()));
            assert!(code.code().starts_with("managed_spot_"));
            assert_eq!(ManagedRefusal::from_code(code.code()), Some(code));
            assert!(!code.detail().is_empty());
            assert!(
                matches!(code.rejection().error, OmsError::OrderRejected { reason } if reason == code.detail())
            );
        }
        assert!(ManagedRefusal::from_code("unknown").is_none());
    }

    #[test]
    fn upstream_errors_are_not_used_as_journal_details() {
        let failure = ManagedRefusal::PreflightUnavailable.with_error(OmsError::OrderRejected {
            reason: "secret upstream message".into(),
        });
        assert_eq!(failure.code, ManagedRefusal::PreflightUnavailable);
        assert!(!failure.code.detail().contains("secret"));
        assert!(
            matches!(failure.error, OmsError::OrderRejected { reason } if reason == "secret upstream message")
        );
    }
}
