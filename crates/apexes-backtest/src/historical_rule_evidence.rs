//! Caller-supplied rule evidence for a fixed simulated IOC policy.
//! No assertion of exchange authenticity or upstream completeness.
use crate::SimulatedExecution;
use apexes_core::{Instrument, MarketEvent};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRuleEvidence {
    pub source_id: String,
    /// Caller-declared publication time; not independently attested.
    pub published_at: DateTime<Utc>,
    pub effective_from: DateTime<Utc>,
    pub effective_until_exclusive: DateTime<Utc>,
    pub execution: SimulatedExecution,
}

impl HistoricalRuleEvidence {
    /// The selected policy must match exactly, not just the rule keys.
    pub fn verify_scope(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<(), String> {
        if self.source_id.is_empty()
            || self.source_id.len() > 256
            || self.source_id.trim() != self.source_id
            || self.source_id.chars().any(char::is_control)
        {
            return Err("invalid historical rule source identifier".into());
        }
        if self.published_at > self.effective_from
            || self.effective_from >= self.effective_until_exclusive
        {
            return Err("invalid historical rule publication or effective interval".into());
        }
        if instruments.is_empty()
            || instruments.len() > 128
            || !self.execution.bounded()
            || &self.execution != execution
        {
            return Err("invalid or mismatched historical rule policy".into());
        }
        let mut symbols = std::collections::BTreeSet::new();
        if instruments.iter().any(|i| {
            i.symbol.is_empty()
                || i.symbol.len() > 128
                || i.symbol.chars().any(char::is_control)
                || !symbols.insert(&i.symbol)
        }) {
            return Err("invalid or ambiguous historical rule instrument scope".into());
        }
        self.execution.validate(instruments)
    }

    /// Checks the supplied observation timeline, not the absence of upstream gaps.
    pub fn verify_events(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
        events: &[MarketEvent],
    ) -> Result<(), String> {
        self.verify_scope(instruments, execution)?;
        if events.is_empty() {
            return Err("historical rule evidence requires nonempty event history".into());
        }
        for event in events {
            let observed = crate::market_data_source::observation_timestamp(event);
            if observed < self.effective_from
                || observed >= self.effective_until_exclusive
                || !instruments
                    .iter()
                    .any(|i| i.symbol == event.symbol() && i.venue == event.venue())
            {
                return Err("event outside historical rule scope or effective interval".into());
            }
        }
        Ok(())
    }

    /// Stable commitment to this supplied evidence, not source authentication.
    pub fn selected_sha256(
        &self,
        instruments: &[Instrument],
        execution: &SimulatedExecution,
    ) -> Result<String, String> {
        self.verify_scope(instruments, execution)?;
        let mut digest = Sha256::new();
        digest.update(b"apexes-historical-rule-evidence-v1\0");
        digest.update(serde_json::to_vec(self).map_err(|e| e.to_string())?);
        Ok(format!("{:x}", digest.finalize()))
    }
}
