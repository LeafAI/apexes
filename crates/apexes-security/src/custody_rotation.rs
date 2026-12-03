//! Durable two-person public-key rotation journal.
//!
//! The journal never stores private keys. Approval keys and the current head
//! receipt are independently selected by the caller and must be retained
//! outside this file to detect rollback.
use crate::custody::{KeyBinding, Purpose, Refusal};
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Mutex,
};

const DOMAIN_PROPOSAL: &[u8] = b"apexes-custody-rotation-proposal-v1\0";
const DOMAIN_RECORD: &[u8] = b"apexes-custody-rotation-record-v1\0";
const DOMAIN_APPROVAL: &[u8] = b"apexes-custody-rotation-approval-v1\0";
const MAX_JOURNAL_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORD_BYTES: usize = 16 * 1024;
const MAX_RECORDS: usize = 4096;
const MAX_APPROVERS: usize = 16;

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn decode_digest(value: &str) -> Result<[u8; 32], Refusal> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Refusal::JournalCorrupt);
    }
    hex::decode(value)
        .map_err(|_| Refusal::JournalCorrupt)?
        .try_into()
        .map_err(|_| Refusal::JournalCorrupt)
}

fn purpose_from_code(code: u8) -> Result<Purpose, Refusal> {
    match code {
        1 => Ok(Purpose::BinanceSubscription),
        2 => Ok(Purpose::SolanaMessage),
        _ => Err(Refusal::JournalCorrupt),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalKey {
    id: String,
    public_key: [u8; 32],
}

impl ApprovalKey {
    pub fn new(id: String, public_key: [u8; 32]) -> Result<Self, Refusal> {
        if !valid_id(&id) || public_key == [0; 32] {
            return Err(Refusal::InvalidBinding);
        }
        Ok(Self { id, public_key })
    }
}

#[derive(Clone)]
pub struct RotationPolicy {
    approvers: Vec<ApprovalKey>,
}

impl RotationPolicy {
    pub fn new(approvers: Vec<ApprovalKey>) -> Result<Self, Refusal> {
        if !(2..=MAX_APPROVERS).contains(&approvers.len()) {
            return Err(Refusal::InvalidBinding);
        }
        let mut ids = HashSet::new();
        let mut keys = HashSet::new();
        for approver in &approvers {
            if !ids.insert(approver.id.clone()) || !keys.insert(approver.public_key) {
                return Err(Refusal::InvalidBinding);
            }
        }
        Ok(Self { approvers })
    }

    fn key(&self, id: &str) -> Option<&ApprovalKey> {
        self.approvers.iter().find(|approver| approver.id == id)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct RotationHead {
    generation: u64,
    binding: KeyBinding,
    digest: [u8; 32],
}

impl std::fmt::Debug for RotationHead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotationHead")
            .field("generation", &self.generation)
            .field("purpose", &self.binding.purpose())
            .finish_non_exhaustive()
    }
}

impl RotationHead {
    pub fn genesis(binding: KeyBinding) -> Self {
        Self {
            generation: 0,
            binding,
            digest: [0; 32],
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn binding(&self) -> &KeyBinding {
        &self.binding
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Export the head receipt for independent retention outside the journal.
    pub fn encode(&self) -> Result<Vec<u8>, Refusal> {
        let wire = HeadWire {
            schema_version: 1,
            generation: self.generation,
            binding: BindingWire::from_binding(&self.binding),
            digest: hex::encode(self.digest),
        };
        serde_json::to_vec(&wire).map_err(|_| Refusal::JournalUnavailable)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Refusal> {
        if bytes.is_empty() || bytes.len() > 4096 {
            return Err(Refusal::JournalCorrupt);
        }
        let wire: HeadWire = serde_json::from_slice(bytes).map_err(|_| Refusal::JournalCorrupt)?;
        if wire.schema_version != 1
            || serde_json::to_vec(&wire).map_err(|_| Refusal::JournalCorrupt)? != bytes
        {
            return Err(Refusal::JournalCorrupt);
        }
        let digest = decode_digest(&wire.digest)?;
        if (wire.generation == 0 && digest != [0; 32]) || (wire.generation > 0 && digest == [0; 32])
        {
            return Err(Refusal::JournalCorrupt);
        }
        Ok(Self {
            generation: wire.generation,
            binding: wire.binding.to_binding()?,
            digest,
        })
    }
}

#[derive(Clone)]
pub struct RotationApproval {
    approver_id: String,
    signature: [u8; 64],
}

impl std::fmt::Debug for RotationApproval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotationApproval")
            .field("approver_id", &self.approver_id)
            .finish_non_exhaustive()
    }
}

impl RotationApproval {
    pub fn new(approver_id: String, signature: [u8; 64]) -> Result<Self, Refusal> {
        if !valid_id(&approver_id) {
            return Err(Refusal::InvalidApproval);
        }
        Ok(Self {
            approver_id,
            signature,
        })
    }
}

#[derive(Clone)]
pub struct RotationProposal {
    operation_id: String,
    expected_head: RotationHead,
    next: KeyBinding,
}

impl RotationProposal {
    pub fn new(
        operation_id: String,
        expected_head: RotationHead,
        next: KeyBinding,
    ) -> Result<Self, Refusal> {
        if !valid_id(&operation_id) {
            return Err(Refusal::InvalidBinding);
        }
        expected_head
            .binding
            .rotate(&expected_head.binding, next.clone())?;
        expected_head
            .generation
            .checked_add(1)
            .ok_or(Refusal::RotationConflict)?;
        Ok(Self {
            operation_id,
            expected_head,
            next,
        })
    }

    /// Exact domain-separated bytes for an independently enrolled approver.
    pub fn approval_message(&self, approver_id: &str) -> Result<Vec<u8>, Refusal> {
        if !valid_id(approver_id) {
            return Err(Refusal::InvalidApproval);
        }
        let proposal = proposal_wire(&self.operation_id, &self.expected_head, &self.next)?;
        let digest = proposal_digest(&proposal)?;
        let mut message = DOMAIN_APPROVAL.to_vec();
        message.extend_from_slice(&digest);
        message.push(approver_id.len() as u8);
        message.extend_from_slice(approver_id.as_bytes());
        Ok(message)
    }

    pub fn authorize(
        self,
        mut approvals: Vec<RotationApproval>,
    ) -> Result<RotationCommand, Refusal> {
        if approvals.len() != 2 {
            return Err(Refusal::InvalidApproval);
        }
        approvals.sort_by(|left, right| left.approver_id.cmp(&right.approver_id));
        if approvals[0].approver_id == approvals[1].approver_id {
            return Err(Refusal::InvalidApproval);
        }
        Ok(RotationCommand {
            operation_id: self.operation_id,
            expected_head: self.expected_head,
            next: self.next,
            approvals,
        })
    }
}

#[derive(Clone)]
pub struct RotationCommand {
    operation_id: String,
    expected_head: RotationHead,
    next: KeyBinding,
    approvals: Vec<RotationApproval>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct BindingWire {
    version: String,
    public_key: String,
    purpose: u8,
}

impl BindingWire {
    fn from_binding(binding: &KeyBinding) -> Self {
        Self {
            version: binding.version().to_owned(),
            public_key: hex::encode(binding.public_key()),
            purpose: binding.purpose().code(),
        }
    }

    fn to_binding(&self) -> Result<KeyBinding, Refusal> {
        let public_key: [u8; 32] = hex::decode(&self.public_key)
            .map_err(|_| Refusal::JournalCorrupt)?
            .try_into()
            .map_err(|_| Refusal::JournalCorrupt)?;
        if hex::encode(public_key) != self.public_key {
            return Err(Refusal::JournalCorrupt);
        }
        KeyBinding::new(
            self.version.clone(),
            public_key,
            purpose_from_code(self.purpose)?,
        )
        .map_err(|_| Refusal::JournalCorrupt)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ApprovalWire {
    approver_id: String,
    signature: String,
}

impl ApprovalWire {
    fn from_approval(approval: &RotationApproval) -> Self {
        Self {
            approver_id: approval.approver_id.clone(),
            signature: hex::encode(approval.signature),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeadWire {
    schema_version: u32,
    generation: u64,
    binding: BindingWire,
    digest: String,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct StoredRecord {
    schema_version: u32,
    generation: u64,
    operation_id: String,
    prior: BindingWire,
    next: BindingWire,
    previous_digest: String,
    approvals: Vec<ApprovalWire>,
    digest: String,
}

#[derive(Serialize)]
struct ProposalWire {
    schema_version: u32,
    generation: u64,
    operation_id: String,
    prior: BindingWire,
    next: BindingWire,
    previous_digest: String,
}

#[derive(Serialize)]
struct RecordPayload<'a> {
    schema_version: u32,
    generation: u64,
    operation_id: &'a str,
    prior: &'a BindingWire,
    next: &'a BindingWire,
    previous_digest: &'a str,
    approvals: &'a [ApprovalWire],
}

fn proposal_wire(
    operation_id: &str,
    expected_head: &RotationHead,
    next: &KeyBinding,
) -> Result<ProposalWire, Refusal> {
    Ok(ProposalWire {
        schema_version: 1,
        generation: expected_head
            .generation
            .checked_add(1)
            .ok_or(Refusal::RotationConflict)?,
        operation_id: operation_id.to_owned(),
        prior: BindingWire::from_binding(&expected_head.binding),
        next: BindingWire::from_binding(next),
        previous_digest: hex::encode(expected_head.digest),
    })
}

fn proposal_digest(proposal: &ProposalWire) -> Result<[u8; 32], Refusal> {
    let bytes = serde_json::to_vec(proposal).map_err(|_| Refusal::JournalUnavailable)?;
    let mut hash = Sha256::new();
    hash.update(DOMAIN_PROPOSAL);
    hash.update(bytes);
    Ok(hash.finalize().into())
}

fn record_digest(record: &StoredRecord) -> Result<[u8; 32], Refusal> {
    let payload = RecordPayload {
        schema_version: record.schema_version,
        generation: record.generation,
        operation_id: &record.operation_id,
        prior: &record.prior,
        next: &record.next,
        previous_digest: &record.previous_digest,
        approvals: &record.approvals,
    };
    let bytes = serde_json::to_vec(&payload).map_err(|_| Refusal::JournalUnavailable)?;
    let mut hash = Sha256::new();
    hash.update(DOMAIN_RECORD);
    hash.update(bytes);
    Ok(hash.finalize().into())
}

fn verify_approvals(
    policy: &RotationPolicy,
    approvals: &[ApprovalWire],
    proposal_digest: &[u8; 32],
    prior: &BindingWire,
    next: &BindingWire,
    forbidden_keys: &HashSet<[u8; 32]>,
) -> Result<(), Refusal> {
    if approvals.len() != 2 || approvals[0].approver_id >= approvals[1].approver_id {
        return Err(Refusal::InvalidApproval);
    }
    let prior = prior.to_binding()?;
    let next = next.to_binding()?;
    let mut keys = HashSet::new();
    let mut forbidden = forbidden_keys.clone();
    forbidden.insert(*prior.public_key());
    forbidden.insert(*next.public_key());
    for approval in approvals {
        let trusted = policy
            .key(&approval.approver_id)
            .ok_or(Refusal::InvalidApproval)?;
        if forbidden.contains(&trusted.public_key) || !keys.insert(trusted.public_key) {
            return Err(Refusal::InvalidApproval);
        }
        let signature: [u8; 64] = hex::decode(&approval.signature)
            .map_err(|_| Refusal::InvalidApproval)?
            .try_into()
            .map_err(|_| Refusal::InvalidApproval)?;
        if hex::encode(signature) != approval.signature {
            return Err(Refusal::InvalidApproval);
        }
        let mut message = DOMAIN_APPROVAL.to_vec();
        message.extend_from_slice(proposal_digest);
        message.push(approval.approver_id.len() as u8);
        message.extend_from_slice(approval.approver_id.as_bytes());
        UnparsedPublicKey::new(&ED25519, trusted.public_key)
            .verify(&message, &signature)
            .map_err(|_| Refusal::InvalidApproval)?;
    }
    Ok(())
}

struct FileLock(File);

impl FileLock {
    fn acquire(file: &File) -> Result<Self, Refusal> {
        let locked = file.try_clone().map_err(|_| Refusal::JournalUnavailable)?;
        rustix::fs::flock(&locked, rustix::fs::FlockOperation::LockExclusive)
            .map_err(|_| Refusal::JournalUnavailable)?;
        Ok(Self(locked))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self.0, rustix::fs::FlockOperation::Unlock);
    }
}

pub struct RotationJournal {
    path: PathBuf,
    genesis: RotationHead,
    policy: RotationPolicy,
    file: Mutex<File>,
}

impl RotationJournal {
    pub fn open(path: &Path, genesis: KeyBinding, policy: RotationPolicy) -> Result<Self, Refusal> {
        use rustix::fs::{Mode, OFlags};
        if !path.is_absolute()
            || path
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(Refusal::JournalUnavailable);
        }
        let path = std::path::absolute(path).map_err(|_| Refusal::JournalUnavailable)?;
        let parent = path.parent().ok_or(Refusal::JournalUnavailable)?;
        let parent_meta =
            std::fs::symlink_metadata(parent).map_err(|_| Refusal::JournalUnavailable)?;
        if !parent_meta.is_dir()
            || parent_meta.uid() != rustix::process::geteuid().as_raw()
            || parent_meta.mode() & 0o077 != 0
        {
            return Err(Refusal::JournalUnavailable);
        }
        let existed = match std::fs::symlink_metadata(&path) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => return Err(Refusal::JournalUnavailable),
        };
        let fd = rustix::fs::open(
            &path,
            OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(|_| Refusal::JournalUnavailable)?;
        let file = File::from(fd);
        validate_file_identity(&file, &path)?;
        if !existed {
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(|_| Refusal::JournalUnavailable)?;
        }
        Ok(Self {
            path,
            genesis: RotationHead::genesis(genesis),
            policy,
            file: Mutex::new(file),
        })
    }

    pub fn verify(&self, expected_head: &RotationHead) -> Result<RotationHead, Refusal> {
        let mut file = self.file.lock().map_err(|_| Refusal::JournalUnavailable)?;
        let _lock = FileLock::acquire(&file)?;
        let (head, _) = self.read_state(&mut file)?;
        if &head != expected_head {
            return Err(Refusal::RotationConflict);
        }
        Ok(head)
    }

    pub fn append(&self, command: &RotationCommand) -> Result<RotationHead, Refusal> {
        let mut file = self.file.lock().map_err(|_| Refusal::JournalUnavailable)?;
        let _lock = FileLock::acquire(&file)?;
        let (head, history) = self.read_state(&mut file)?;
        for (record, historical_head) in &history {
            if record.operation_id == command.operation_id {
                if command_matches(record, command)? {
                    return Ok(historical_head.clone());
                }
                return Err(Refusal::RotationConflict);
            }
        }
        if head != command.expected_head {
            return Err(Refusal::RotationConflict);
        }
        if history.len() >= MAX_RECORDS {
            return Err(Refusal::JournalUnavailable);
        }
        let mut seen_versions = HashSet::from([self.genesis.binding.version().to_owned()]);
        let mut seen_keys = HashSet::from([*self.genesis.binding.public_key()]);
        for (record, _) in &history {
            seen_versions.insert(record.next.version.clone());
            seen_keys.insert(record.next.to_binding()?.public_key().to_owned());
        }
        if !seen_versions.insert(command.next.version().to_owned())
            || !seen_keys.insert(*command.next.public_key())
        {
            return Err(Refusal::RotationConflict);
        }
        head.binding.rotate(&head.binding, command.next.clone())?;
        let prior = BindingWire::from_binding(&head.binding);
        let next = BindingWire::from_binding(&command.next);
        let previous_digest = hex::encode(head.digest);
        let proposal = ProposalWire {
            schema_version: 1,
            generation: head
                .generation
                .checked_add(1)
                .ok_or(Refusal::RotationConflict)?,
            operation_id: command.operation_id.clone(),
            prior: prior.clone(),
            next: next.clone(),
            previous_digest: previous_digest.clone(),
        };
        let proposal_digest = proposal_digest(&proposal)?;
        let approvals: Vec<ApprovalWire> = command
            .approvals
            .iter()
            .map(|a| ApprovalWire {
                approver_id: a.approver_id.clone(),
                signature: hex::encode(a.signature),
            })
            .collect();
        verify_approvals(
            &self.policy,
            &approvals,
            &proposal_digest,
            &prior,
            &next,
            &seen_keys,
        )?;
        let mut record = StoredRecord {
            schema_version: 1,
            generation: proposal.generation,
            operation_id: command.operation_id.clone(),
            prior,
            next,
            previous_digest,
            approvals,
            digest: String::new(),
        };
        record.digest = hex::encode(record_digest(&record)?);
        let mut line = serde_json::to_vec(&record).map_err(|_| Refusal::JournalUnavailable)?;
        if line.len() > MAX_RECORD_BYTES {
            return Err(Refusal::JournalUnavailable);
        }
        line.push(b'\n');
        let current_len = file
            .metadata()
            .map_err(|_| Refusal::JournalUnavailable)?
            .len() as usize;
        if current_len.saturating_add(line.len()) > MAX_JOURNAL_BYTES {
            return Err(Refusal::JournalUnavailable);
        }
        validate_file_identity(&file, &self.path)?;
        file.seek(SeekFrom::End(0))
            .map_err(|_| Refusal::JournalUnavailable)?;
        file.write_all(&line)
            .map_err(|_| Refusal::JournalUnavailable)?;
        file.sync_data().map_err(|_| Refusal::JournalUnavailable)?;
        validate_file_identity(&file, &self.path)?;
        Ok(RotationHead {
            generation: record.generation,
            binding: command.next.clone(),
            digest: decode_digest(&record.digest)?,
        })
    }

    fn read_state(
        &self,
        file: &mut File,
    ) -> Result<(RotationHead, Vec<(StoredRecord, RotationHead)>), Refusal> {
        validate_file_identity(file, &self.path)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|_| Refusal::JournalUnavailable)?;
        let mut bytes = Vec::new();
        file.take((MAX_JOURNAL_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| Refusal::JournalUnavailable)?;
        if bytes.len() > MAX_JOURNAL_BYTES || (!bytes.is_empty() && !bytes.ends_with(b"\n")) {
            return Err(Refusal::JournalCorrupt);
        }
        let mut head = self.genesis.clone();
        let mut history = Vec::new();
        let mut operation_ids = HashSet::new();
        let mut seen_versions = HashSet::from([self.genesis.binding.version().to_owned()]);
        let mut seen_keys = HashSet::from([*self.genesis.binding.public_key()]);
        if !bytes.is_empty() {
            for line in bytes[..bytes.len() - 1].split(|byte| *byte == b'\n') {
                if line.is_empty() || line.len() > MAX_RECORD_BYTES || history.len() >= MAX_RECORDS
                {
                    return Err(Refusal::JournalCorrupt);
                }
                let record: StoredRecord =
                    serde_json::from_slice(line).map_err(|_| Refusal::JournalCorrupt)?;
                if serde_json::to_vec(&record).map_err(|_| Refusal::JournalCorrupt)? != line
                    || record.schema_version != 1
                    || !valid_id(&record.operation_id)
                    || !operation_ids.insert(record.operation_id.clone())
                    || record.generation
                        != head
                            .generation
                            .checked_add(1)
                            .ok_or(Refusal::JournalCorrupt)?
                {
                    return Err(Refusal::JournalCorrupt);
                }
                let prior = record.prior.to_binding()?;
                let next = record.next.to_binding()?;
                if prior != head.binding || decode_digest(&record.previous_digest)? != head.digest {
                    return Err(Refusal::JournalCorrupt);
                }
                head.binding
                    .rotate(&head.binding, next.clone())
                    .map_err(|_| Refusal::JournalCorrupt)?;
                if !seen_versions.insert(next.version().to_owned())
                    || !seen_keys.insert(*next.public_key())
                {
                    return Err(Refusal::JournalCorrupt);
                }
                let proposal = ProposalWire {
                    schema_version: 1,
                    generation: record.generation,
                    operation_id: record.operation_id.clone(),
                    prior: record.prior.clone(),
                    next: record.next.clone(),
                    previous_digest: record.previous_digest.clone(),
                };
                let proposal_digest =
                    proposal_digest(&proposal).map_err(|_| Refusal::JournalCorrupt)?;
                verify_approvals(
                    &self.policy,
                    &record.approvals,
                    &proposal_digest,
                    &record.prior,
                    &record.next,
                    &seen_keys,
                )
                .map_err(|_| Refusal::JournalCorrupt)?;
                let digest = decode_digest(&record.digest)?;
                if digest != record_digest(&record).map_err(|_| Refusal::JournalCorrupt)? {
                    return Err(Refusal::JournalCorrupt);
                }
                head = RotationHead {
                    generation: record.generation,
                    binding: next,
                    digest,
                };
                history.push((record, head.clone()));
            }
        }
        validate_file_identity(file, &self.path)?;
        file.seek(SeekFrom::End(0))
            .map_err(|_| Refusal::JournalUnavailable)?;
        Ok((head, history))
    }
}

fn command_matches(record: &StoredRecord, command: &RotationCommand) -> Result<bool, Refusal> {
    let expected_generation = command
        .expected_head
        .generation
        .checked_add(1)
        .ok_or(Refusal::RotationConflict)?;
    Ok(record.generation == expected_generation
        && record.operation_id == command.operation_id
        && record.prior == BindingWire::from_binding(&command.expected_head.binding)
        && record.next == BindingWire::from_binding(&command.next)
        && decode_digest(&record.previous_digest)? == command.expected_head.digest
        && record.approvals
            == command
                .approvals
                .iter()
                .map(ApprovalWire::from_approval)
                .collect::<Vec<_>>())
}

fn validate_file_identity(file: &File, path: &Path) -> Result<(), Refusal> {
    let held = file.metadata().map_err(|_| Refusal::JournalUnavailable)?;
    let named = std::fs::symlink_metadata(path).map_err(|_| Refusal::JournalUnavailable)?;
    for metadata in [&held, &named] {
        if !metadata.is_file()
            || metadata.nlink() != 1
            || metadata.uid() != rustix::process::geteuid().as_raw()
            || metadata.mode() & 0o7777 != 0o600
        {
            return Err(Refusal::JournalUnavailable);
        }
    }
    if (held.dev(), held.ino()) != (named.dev(), named.ino()) {
        return Err(Refusal::JournalUnavailable);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::os::unix::fs::PermissionsExt;

    fn private_tempdir() -> tempfile::TempDir {
        let directory = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        assert_eq!(directory.path().metadata().unwrap().mode() & 0o7777, 0o700);
        directory
    }

    struct Fixtures {
        approval_a: Ed25519KeyPair,
        approval_b: Ed25519KeyPair,
        genesis: KeyBinding,
        genesis_pair: Ed25519KeyPair,
        next: KeyBinding,
        policy: RotationPolicy,
    }

    impl Fixtures {
        fn new() -> Self {
            let approval_a = Ed25519KeyPair::from_seed_unchecked(&[1; 32]).unwrap();
            let approval_b = Ed25519KeyPair::from_seed_unchecked(&[2; 32]).unwrap();
            let genesis_pair = Ed25519KeyPair::from_seed_unchecked(&[3; 32]).unwrap();
            let next_pair = Ed25519KeyPair::from_seed_unchecked(&[4; 32]).unwrap();
            let binding = |version: &str, pair: &Ed25519KeyPair| {
                KeyBinding::new(
                    version.into(),
                    pair.public_key().as_ref().try_into().unwrap(),
                    Purpose::SolanaMessage,
                )
                .unwrap()
            };
            let policy = RotationPolicy::new(vec![
                ApprovalKey::new(
                    "approver-a".into(),
                    approval_a.public_key().as_ref().try_into().unwrap(),
                )
                .unwrap(),
                ApprovalKey::new(
                    "approver-b".into(),
                    approval_b.public_key().as_ref().try_into().unwrap(),
                )
                .unwrap(),
            ])
            .unwrap();
            Self {
                approval_a,
                approval_b,
                genesis: binding("wallet-v1", &genesis_pair),
                genesis_pair,
                next: binding("wallet-v2", &next_pair),
                policy,
            }
        }

        fn command(
            &self,
            head: RotationHead,
            operation_id: &str,
            next: KeyBinding,
        ) -> RotationCommand {
            let proposal = RotationProposal::new(operation_id.into(), head, next).unwrap();
            let message_a = proposal.approval_message("approver-a").unwrap();
            let message_b = proposal.approval_message("approver-b").unwrap();
            proposal
                .authorize(vec![
                    RotationApproval::new(
                        "approver-a".into(),
                        self.approval_a
                            .sign(&message_a)
                            .as_ref()
                            .try_into()
                            .unwrap(),
                    )
                    .unwrap(),
                    RotationApproval::new(
                        "approver-b".into(),
                        self.approval_b
                            .sign(&message_b)
                            .as_ref()
                            .try_into()
                            .unwrap(),
                    )
                    .unwrap(),
                ])
                .unwrap()
        }
    }

    #[test]
    fn two_approver_key_rotation_is_durable_and_exact_retries_are_idempotent() {
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let path = directory.path().join("rotation.jsonl");
        let journal =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let genesis = RotationHead::genesis(fixtures.genesis.clone());
        assert_eq!(journal.verify(&genesis).unwrap(), genesis);
        let command = fixtures.command(genesis.clone(), "rotation-1", fixtures.next.clone());
        let head = journal.append(&command).unwrap();
        assert_eq!(head.generation(), 1);
        assert_eq!(head.binding(), &fixtures.next);
        assert_eq!(RotationHead::decode(&head.encode().unwrap()).unwrap(), head);
        assert_eq!(journal.append(&command).unwrap(), head);
        let third_pair = Ed25519KeyPair::from_seed_unchecked(&[5; 32]).unwrap();
        let third_binding = KeyBinding::new(
            "wallet-v3".into(),
            third_pair.public_key().as_ref().try_into().unwrap(),
            Purpose::SolanaMessage,
        )
        .unwrap();
        let second_command = fixtures.command(head.clone(), "rotation-2", third_binding);
        let second_head = journal.append(&second_command).unwrap();
        assert_eq!(second_head.generation(), 2);
        assert_eq!(journal.append(&command).unwrap(), head);
        assert_eq!(journal.verify(&second_head).unwrap(), second_head);
        let reopened =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        assert_eq!(reopened.verify(&second_head).unwrap(), second_head);
        assert_eq!(reopened.append(&command).unwrap(), head);
    }

    #[test]
    fn stale_head_tampered_retry_and_unapproved_signatures_refuse() {
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let path = directory.path().join("rotation.jsonl");
        let journal =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let genesis = RotationHead::genesis(fixtures.genesis.clone());
        let command = fixtures.command(genesis.clone(), "rotation-1", fixtures.next.clone());
        let head = journal.append(&command).unwrap();
        let wrong_next_pair = Ed25519KeyPair::from_seed_unchecked(&[5; 32]).unwrap();
        let wrong_next = KeyBinding::new(
            "wallet-v3".into(),
            wrong_next_pair.public_key().as_ref().try_into().unwrap(),
            Purpose::SolanaMessage,
        )
        .unwrap();
        let changed = fixtures.command(genesis.clone(), "rotation-1", wrong_next);
        assert_eq!(journal.append(&changed), Err(Refusal::RotationConflict));
        let stale = fixtures.command(
            genesis,
            "rotation-2",
            KeyBinding::new(
                "wallet-v3".into(),
                wrong_next_pair.public_key().as_ref().try_into().unwrap(),
                Purpose::SolanaMessage,
            )
            .unwrap(),
        );
        assert_eq!(journal.append(&stale), Err(Refusal::RotationConflict));
        let reused_version = KeyBinding::new(
            "wallet-v1".into(),
            wrong_next_pair.public_key().as_ref().try_into().unwrap(),
            Purpose::SolanaMessage,
        )
        .unwrap();
        let reuse = fixtures.command(head.clone(), "rotation-reuse-version", reused_version);
        assert_eq!(journal.append(&reuse), Err(Refusal::RotationConflict));
        let reused_key = KeyBinding::new(
            "wallet-v3".into(),
            *fixtures.genesis.public_key(),
            Purpose::SolanaMessage,
        )
        .unwrap();
        let reuse = fixtures.command(head.clone(), "rotation-reuse-key", reused_key);
        assert_eq!(journal.append(&reuse), Err(Refusal::RotationConflict));

        let untrusted = Ed25519KeyPair::from_seed_unchecked(&[9; 32]).unwrap();
        let proposal = RotationProposal::new(
            "rotation-3".into(),
            head.clone(),
            KeyBinding::new(
                "wallet-v3".into(),
                wrong_next_pair.public_key().as_ref().try_into().unwrap(),
                Purpose::SolanaMessage,
            )
            .unwrap(),
        )
        .unwrap();
        let message_a = proposal.approval_message("approver-a").unwrap();
        let message_b = proposal.approval_message("approver-b").unwrap();
        let forged = proposal
            .authorize(vec![
                RotationApproval::new(
                    "approver-a".into(),
                    untrusted.sign(&message_a).as_ref().try_into().unwrap(),
                )
                .unwrap(),
                RotationApproval::new(
                    "approver-b".into(),
                    untrusted.sign(&message_b).as_ref().try_into().unwrap(),
                )
                .unwrap(),
            ])
            .unwrap();
        assert_eq!(journal.append(&forged), Err(Refusal::InvalidApproval));

        let self_approval_policy = RotationPolicy::new(vec![
            ApprovalKey::new(
                "custody-key".into(),
                fixtures.genesis.public_key().to_owned(),
            )
            .unwrap(),
            ApprovalKey::new(
                "approver-b".into(),
                fixtures
                    .approval_b
                    .public_key()
                    .as_ref()
                    .try_into()
                    .unwrap(),
            )
            .unwrap(),
        ])
        .unwrap();
        let self_path = directory.path().join("self-approval.jsonl");
        let self_journal =
            RotationJournal::open(&self_path, fixtures.genesis.clone(), self_approval_policy)
                .unwrap();
        let self_proposal = RotationProposal::new(
            "rotation-self".into(),
            RotationHead::genesis(fixtures.genesis.clone()),
            fixtures.next.clone(),
        )
        .unwrap();
        let self_message = self_proposal.approval_message("custody-key").unwrap();
        let other_message = self_proposal.approval_message("approver-b").unwrap();
        let self_command = self_proposal
            .authorize(vec![
                RotationApproval::new(
                    "custody-key".into(),
                    fixtures
                        .genesis_pair
                        .sign(&self_message)
                        .as_ref()
                        .try_into()
                        .unwrap(),
                )
                .unwrap(),
                RotationApproval::new(
                    "approver-b".into(),
                    fixtures
                        .approval_b
                        .sign(&other_message)
                        .as_ref()
                        .try_into()
                        .unwrap(),
                )
                .unwrap(),
            ])
            .unwrap();
        assert_eq!(
            self_journal.append(&self_command),
            Err(Refusal::InvalidApproval)
        );
        assert_eq!(journal.verify(&head), Ok(head));
    }

    #[test]
    fn external_head_detects_rollback_and_corrupt_or_partial_records_are_not_repaired() {
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let path = directory.path().join("rotation.jsonl");
        let journal =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let genesis = RotationHead::genesis(fixtures.genesis.clone());
        let command = fixtures.command(genesis.clone(), "rotation-1", fixtures.next.clone());
        let head = journal.append(&command).unwrap();
        drop(journal);
        std::fs::write(&path, b"").unwrap();
        let rolled_back =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        assert_eq!(rolled_back.verify(&head), Err(Refusal::RotationConflict));
        drop(rolled_back);
        std::fs::write(&path, b"{\"partial\":true}").unwrap();
        let corrupt =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        assert_eq!(corrupt.verify(&genesis), Err(Refusal::JournalCorrupt));
    }

    #[test]
    fn concurrent_handles_have_exactly_one_compare_and_swap_winner() {
        use std::sync::{Arc, Barrier};
        use std::thread;
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let path = directory.path().join("rotation.jsonl");
        let genesis = RotationHead::genesis(fixtures.genesis.clone());
        let journal_a =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let journal_b =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let pair_a = Ed25519KeyPair::from_seed_unchecked(&[5; 32]).unwrap();
        let pair_b = Ed25519KeyPair::from_seed_unchecked(&[6; 32]).unwrap();
        let binding = |version: &str, pair: &Ed25519KeyPair| {
            KeyBinding::new(
                version.into(),
                pair.public_key().as_ref().try_into().unwrap(),
                Purpose::SolanaMessage,
            )
            .unwrap()
        };
        let command_a =
            fixtures.command(genesis.clone(), "rotation-a", binding("wallet-a", &pair_a));
        let command_b =
            fixtures.command(genesis.clone(), "rotation-b", binding("wallet-b", &pair_b));
        let barrier = Arc::new(Barrier::new(2));
        let left_barrier = barrier.clone();
        let left = thread::spawn(move || {
            left_barrier.wait();
            journal_a.append(&command_a)
        });
        let right = thread::spawn(move || {
            barrier.wait();
            journal_b.append(&command_b)
        });
        let left = left.join().unwrap();
        let right = right.join().unwrap();
        assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
        let winner = left.ok().or_else(|| right.ok()).unwrap();
        let verify =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        assert_eq!(verify.verify(&winner).unwrap(), winner);
    }

    #[test]
    fn tampered_record_digest_and_invalid_genesis_receipt_refuse() {
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let path = directory.path().join("rotation.jsonl");
        let journal =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        let genesis = RotationHead::genesis(fixtures.genesis.clone());
        let command = fixtures.command(genesis.clone(), "rotation-1", fixtures.next.clone());
        let head = journal.append(&command).unwrap();
        drop(journal);
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("wallet-v2"));
        std::fs::write(&path, text.replace("wallet-v2", "wallet-v3")).unwrap();
        let corrupt =
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .unwrap();
        assert_eq!(corrupt.verify(&head), Err(Refusal::JournalCorrupt));
        let mut invalid_genesis: serde_json::Value =
            serde_json::from_slice(&genesis.encode().unwrap()).unwrap();
        invalid_genesis["digest"] = serde_json::json!("1".repeat(64));
        assert_eq!(
            RotationHead::decode(&serde_json::to_vec(&invalid_genesis).unwrap()),
            Err(Refusal::JournalCorrupt)
        );
    }

    #[test]
    fn unsafe_leaf_and_parent_are_refused() {
        use std::os::unix::fs::symlink;
        let fixtures = Fixtures::new();
        let directory = private_tempdir();
        let target = directory.path().join("target");
        std::fs::write(&target, b"").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        let alias = directory.path().join("alias");
        symlink(&target, &alias).unwrap();
        assert!(
            RotationJournal::open(&alias, fixtures.genesis.clone(), fixtures.policy.clone())
                .is_err()
        );
        std::fs::remove_file(&alias).unwrap();
        assert!(
            RotationJournal::open(
                Path::new("relative-rotation.jsonl"),
                fixtures.genesis.clone(),
                fixtures.policy.clone()
            )
            .is_err()
        );
        let hardlink = directory.path().join("hardlink");
        std::fs::hard_link(&target, &hardlink).unwrap();
        assert!(
            RotationJournal::open(&hardlink, fixtures.genesis.clone(), fixtures.policy.clone())
                .is_err()
        );
        std::fs::remove_file(&hardlink).unwrap();
        assert!(
            RotationJournal::open(&target, fixtures.genesis.clone(), fixtures.policy.clone())
                .is_ok()
        );
        let path = directory.path().join("rotation.jsonl");
        std::fs::write(&path, b"").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            RotationJournal::open(&path, fixtures.genesis.clone(), fixtures.policy.clone())
                .is_err()
        );
        let unsafe_parent = directory.path().join("unsafe-parent");
        std::fs::create_dir(&unsafe_parent).unwrap();
        std::fs::set_permissions(&unsafe_parent, std::fs::Permissions::from_mode(0o770)).unwrap();
        assert!(
            RotationJournal::open(
                &unsafe_parent.join("rotation.jsonl"),
                fixtures.genesis,
                fixtures.policy
            )
            .is_err()
        );
        std::fs::set_permissions(&unsafe_parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}
