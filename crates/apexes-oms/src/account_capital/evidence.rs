//! Offline integrity verification of a selected cooperating-account journal.
use super::{
    AccountCapitalState, MAX_REPORT_OPERATIONS, PostTradeReport,
    persistence::{account_id, invalid, replay_snapshot},
};
use crate::OmsError;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use uuid::Uuid;

pub(super) const MAX_JOURNAL_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_JOURNAL_WIRE_BYTES: usize = 128 * 1024 * 1024;

/// Retain this identity separately from the candidate export. It is not an
/// exchange signature, freshness claim, or proof of external completeness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalSelection {
    pub account: String,
    pub sequence: i64,
    pub journal_sha256: String,
}

impl JournalSelection {
    pub fn validate(&self) -> Result<(), OmsError> {
        account_id(&self.account)?;
        if !(0..=MAX_REPORT_OPERATIONS).contains(&self.sequence)
            || self.journal_sha256.len() != 64
            || !self
                .journal_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("invalid journal selection"));
        }
        Ok(())
    }
}

/// Exact stored genesis, closing state and ordered raw command/outcome bytes.
/// Does not contain credentials or grant authority to restore or trade.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalJournalEvidence {
    pub(super) schema_version: u32,
    pub(super) account: String,
    pub(super) sequence: i64,
    pub(super) genesis: String,
    pub(super) stored: String,
    pub(super) journal: Vec<(i64, Uuid, String, String)>,
}

struct BoundedWriter {
    bytes: Vec<u8>,
}
impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_JOURNAL_WIRE_BYTES.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("journal wire capacity exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CapitalJournalEvidence {
    /// Independently reconstruct the report from the exact selected prefix.
    /// No database, account mutation, or exchange connection is required.
    pub fn verify(&self, selected: &JournalSelection) -> Result<PostTradeReport, OmsError> {
        self.verified_snapshot(selected).map(|(_, report)| report)
    }

    pub(super) fn verified_snapshot(
        &self,
        selected: &JournalSelection,
    ) -> Result<(AccountCapitalState, PostTradeReport), OmsError> {
        selected.validate()?;
        if self.schema_version != 1
            || self.account != selected.account
            || self.sequence != selected.sequence
            || i64::try_from(self.journal.len()).ok() != Some(self.sequence)
        {
            return Err(invalid("journal selection or schema mismatch"));
        }
        let mut bytes = self.genesis.len().saturating_add(self.stored.len());
        for (_, _, command, outcome) in &self.journal {
            bytes = bytes
                .saturating_add(command.len())
                .saturating_add(outcome.len());
        }
        if bytes > MAX_JOURNAL_BYTES {
            return Err(invalid("journal evidence exceeds byte bound"));
        }
        let (state, report) = replay_snapshot(
            &self.account,
            &self.genesis,
            &self.stored,
            self.sequence,
            &self.journal,
            true,
        )?;
        let report = report.ok_or_else(|| invalid("missing offline report"))?;
        if report.journal_sha256 != selected.journal_sha256 {
            return Err(invalid("journal digest mismatch"));
        }
        Ok((state, report))
    }

    pub fn encode(&self, selected: &JournalSelection) -> Result<Vec<u8>, OmsError> {
        self.verify(selected)?;
        let mut writer = BoundedWriter { bytes: Vec::new() };
        serde_json::to_writer(&mut writer, self).map_err(|error| invalid(error.to_string()))?;
        Ok(writer.bytes)
    }

    pub fn decode(reader: impl Read, selected: &JournalSelection) -> Result<Self, OmsError> {
        selected.validate()?;
        let mut bytes = Vec::new();
        reader
            .take(MAX_JOURNAL_WIRE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| invalid(error.to_string()))?;
        if bytes.len() > MAX_JOURNAL_WIRE_BYTES {
            return Err(invalid("journal wire capacity exceeded"));
        }
        let evidence: Self =
            serde_json::from_slice(&bytes).map_err(|error| invalid(error.to_string()))?;
        evidence.verify(selected)?;
        Ok(evidence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_capital::{AccountCapitalState, Amounts, CapitalCommand, ExecutionDebit};
    use rust_decimal::Decimal;

    fn fixture() -> (CapitalJournalEvidence, JournalSelection) {
        let mut state =
            AccountCapitalState::new(Amounts::from([("USDT".into(), Decimal::from(100))])).unwrap();
        let genesis = serde_json::to_string(&state).unwrap();
        let order = Uuid::from_u128(9);
        let commands = [
            CapitalCommand::Reserve {
                order,
                strategy: "fixture".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), Decimal::from(10))]),
            },
            CapitalCommand::FillBatch {
                order,
                strategy: "fixture".into(),
                executions: vec![ExecutionDebit {
                    fill_id: "venue/BTCUSDT/fixture".into(),
                    spent: Decimal::from(2),
                    received: Decimal::ONE,
                    fees: Amounts::from([("USDT".into(), Decimal::new(1, 1))]),
                }],
            },
            CapitalCommand::RequestCancel {
                order,
                strategy: "fixture".into(),
            },
        ];
        let journal = commands
            .iter()
            .enumerate()
            .map(|(index, command)| {
                (
                    (index + 1) as i64,
                    Uuid::from_u128((index + 1) as u128),
                    serde_json::to_string(command).unwrap(),
                    serde_json::to_string(&state.apply(command)).unwrap(),
                )
            })
            .collect();
        let evidence = CapitalJournalEvidence {
            schema_version: 1,
            account: "offline-fixture".into(),
            sequence: 3,
            genesis,
            stored: serde_json::to_string(&state).unwrap(),
            journal,
        };
        let (_, report) = replay_snapshot(
            &evidence.account,
            &evidence.genesis,
            &evidence.stored,
            evidence.sequence,
            &evidence.journal,
            true,
        )
        .unwrap();
        let selected = JournalSelection {
            account: evidence.account.clone(),
            sequence: evidence.sequence,
            journal_sha256: report.unwrap().journal_sha256,
        };
        (evidence, selected)
    }

    #[test]
    fn offline_report_round_trip_and_selected_identity() {
        let (evidence, selected) = fixture();
        let report = evidence.verify(&selected).unwrap();
        assert_eq!(report.sequence, 3);
        assert_eq!(report.working_orders, 1);
        assert_eq!(report.applied, 3);
        assert_eq!(report.unique_fills, 1);
        assert_eq!(report.gross_spent["USDT"], Decimal::from(2));
        assert_eq!(report.fees["USDT"], Decimal::new(1, 1));
        assert_eq!(report.closing["USDT"], Decimal::new(979, 1));
        assert_eq!(report.closing["BTC"], Decimal::ONE);
        let raw = evidence.encode(&selected).unwrap();
        let decoded = CapitalJournalEvidence::decode(raw.as_slice(), &selected).unwrap();
        assert_eq!(decoded.verify(&selected).unwrap(), report);
        let wrong = JournalSelection {
            journal_sha256: "0".repeat(64),
            ..selected.clone()
        };
        assert!(CapitalJournalEvidence::decode(raw.as_slice(), &wrong).is_err());
        let wrong = JournalSelection {
            account: "another-account".into(),
            ..selected.clone()
        };
        assert!(evidence.verify(&wrong).is_err());
    }

    #[test]
    fn offline_report_recomputes_refusal_codes_and_never_guesses_frozen_causes() {
        let mut state =
            AccountCapitalState::new(Amounts::from([("USDT".into(), Decimal::from(100))])).unwrap();
        let genesis = serde_json::to_string(&state).unwrap();
        let commands = [
            CapitalCommand::Reserve {
                order: Uuid::from_u128(71),
                strategy: "alpha".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), Decimal::from(80))]),
            },
            CapitalCommand::Reserve {
                order: Uuid::from_u128(72),
                strategy: "beta".into(),
                spend_asset: "USDT".into(),
                receive_asset: "ETH".into(),
                budget: Amounts::from([("USDT".into(), Decimal::from(30))]),
            },
            CapitalCommand::Fill {
                order: Uuid::from_u128(999),
                strategy: "unknown".into(),
                execution: ExecutionDebit {
                    fill_id: "venue/BTCUSDT/orphan".into(),
                    spent: Decimal::ONE,
                    received: Decimal::ONE,
                    fees: Amounts::new(),
                },
            },
        ];
        let journal: Vec<_> = commands
            .iter()
            .enumerate()
            .map(|(index, command)| {
                (
                    (index + 1) as i64,
                    Uuid::from_u128((index + 1) as u128),
                    serde_json::to_string(command).unwrap(),
                    serde_json::to_string(&state.apply(command)).unwrap(),
                )
            })
            .collect();
        let evidence = CapitalJournalEvidence {
            schema_version: 1,
            account: "refusal-fixture".into(),
            sequence: 3,
            genesis,
            stored: serde_json::to_string(&state).unwrap(),
            journal,
        };
        let (_, report) = replay_snapshot(
            &evidence.account,
            &evidence.genesis,
            &evidence.stored,
            evidence.sequence,
            &evidence.journal,
            true,
        )
        .unwrap();
        let report = report.unwrap();
        assert_eq!(report.schema_version, 2);
        assert_eq!(report.exceptions.len(), 2);
        assert_eq!(
            report.exceptions[0].refusal_reason,
            Some(crate::account_capital::CapitalRefusalReason::InsufficientAvailableBalance)
        );
        assert_eq!(
            report.exceptions[1].outcome,
            crate::account_capital::CapitalOutcome::Frozen
        );
        assert_eq!(report.exceptions[1].refusal_reason, None);
        let selected = JournalSelection {
            account: evidence.account.clone(),
            sequence: evidence.sequence,
            journal_sha256: report.journal_sha256.clone(),
        };
        let raw = evidence.encode(&selected).unwrap();
        let decoded = CapitalJournalEvidence::decode(raw.as_slice(), &selected).unwrap();
        assert_eq!(decoded.verify(&selected).unwrap(), report);
    }

    #[test]
    fn offline_verifier_refuses_mutated_and_incomplete_journal() {
        let (evidence, selected) = fixture();
        let original = serde_json::to_value(evidence).unwrap();
        for changed in [
            ("sequence", serde_json::json!(1)),
            ("schema_version", serde_json::json!(2)),
            ("stored", original["genesis"].clone()),
            ("genesis", serde_json::json!("{}")),
        ] {
            let mut value = original.clone();
            value[changed.0] = changed.1;
            assert!(
                CapitalJournalEvidence::decode(
                    serde_json::to_vec(&value).unwrap().as_slice(),
                    &selected
                )
                .is_err()
            );
        }
        for mutation in 0..5 {
            let mut value = original.clone();
            let journal = value["journal"].as_array_mut().unwrap();
            match mutation {
                0 => {
                    journal.pop();
                }
                1 => journal.swap(0, 1),
                2 => journal[1][1] = journal[0][1].clone(),
                3 => journal[0][3] = serde_json::json!("\"Refused\""),
                _ => {
                    let command = journal[0][2].as_str().unwrap();
                    journal[0][2] = serde_json::json!(format!("{command} "));
                }
            }
            assert!(
                CapitalJournalEvidence::decode(
                    serde_json::to_vec(&value).unwrap().as_slice(),
                    &selected
                )
                .is_err()
            );
        }
    }
}
