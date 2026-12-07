//! Authentication and audit primitives for Apexes' network control
//! surfaces (engine `/session/ws`, market-data gateway `/market`).
//!
//! - [`BearerToken`]: shared-secret `Authorization: Bearer <token>` check
//!   with a constant-time comparison.
//! - [`require_bearer`]: ready-made axum middleware for it.
//! - [`AuditLog`]: append-only JSON-lines record of who did what, synced
//!   to disk per record (control commands are rare and each matters).

use std::fs::File;
#[cfg(not(unix))]
use std::fs::OpenOptions;
use std::io::{self, Write};
mod audit_admission;
pub use audit_admission::MAX_AUDIT_RECORD_BYTES;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};

mod bearer_admission;
use bearer_admission::presented_token;
pub use bearer_admission::{
    MAX_ACTOR_NAME_LEN, MAX_TOKEN_ENTRIES, MAX_TOKEN_LEN, validate_config_token,
};

/// A shared-secret bearer token. Only its SHA-256 digest is retained.
#[derive(Clone)]
pub struct BearerToken {
    digest: [u8; 32],
}

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BearerToken({})", self.fingerprint())
    }
}

impl BearerToken {
    pub fn new(token: &str) -> Self {
        Self {
            digest: Sha256::digest(token.as_bytes()).into(),
        }
    }

    /// Reads a configured token. Only an absent variable disables auth;
    /// a present invalid value must be handled as a configuration error.
    pub fn from_env(var: &str) -> Result<Option<Self>, String> {
        Self::from_env_value(std::env::var(var))
    }

    /// Pure configuration admission for callers/tests with an explicit lookup.
    pub fn from_env_value(
        value: Result<String, std::env::VarError>,
    ) -> Result<Option<Self>, String> {
        match value {
            Ok(value) => {
                let token = value.trim();
                validate_config_token(token)?;
                Ok(Some(Self::new(token)))
            }
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err("bearer token configuration is not valid Unicode".into())
            }
        }
    }

    /// Short non-reversible id for logs/audit ("who", without the secret).
    pub fn fingerprint(&self) -> String {
        hex::encode(&self.digest[..4])
    }

    /// Constant-time check of a presented raw token.
    pub fn verify(&self, presented: &str) -> bool {
        let other: [u8; 32] = Sha256::digest(presented.as_bytes()).into();
        self.digest
            .iter()
            .zip(other.iter())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }

    /// Checks an `Authorization: Bearer <token>` header.
    pub fn check_headers(&self, headers: &HeaderMap) -> bool {
        presented_token(headers).is_some_and(|presented| self.verify(presented))
    }
}

/// What an authenticated caller may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// Read-only: may connect, watch snapshots and scrape metrics, but every
    /// control command is refused.
    Viewer,
    /// May additionally send control commands (halt, flatten, stop, tune...).
    Operator,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Viewer => "viewer",
            Role::Operator => "operator",
        }
    }

    pub fn can_command(self) -> bool {
        self == Role::Operator
    }
}

/// An authenticated caller: who (for the audit trail) and what they may do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub name: String,
    pub role: Role,
}

/// Name given to the legacy single shared token.
pub const SHARED_IDENTITY: &str = "shared";

/// Shortest token accepted from configuration.
pub const MIN_TOKEN_LEN: usize = 16;

fn configured_env_value(
    value: Result<String, std::env::VarError>,
) -> Result<Option<String>, String> {
    match value {
        Ok(value) => {
            let trimmed = value.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("control token configuration is not valid Unicode".into())
        }
    }
}

/// A set of named bearer tokens. Only SHA-256 digests are retained.
#[derive(Clone)]
pub struct TokenSet {
    entries: Vec<(Identity, [u8; 32])>,
}

impl std::fmt::Debug for TokenSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<_> = self.entries.iter().map(|(i, _)| i.name.as_str()).collect();
        write!(f, "TokenSet({names:?})")
    }
}

impl TokenSet {
    /// A single shared operator token (the legacy `APEXES_CONTROL_TOKEN`).
    /// No length check: use [`TokenSet::from_env`] for configuration.
    pub fn single(token: &str) -> Self {
        Self {
            entries: vec![(
                Identity {
                    name: SHARED_IDENTITY.to_string(),
                    role: Role::Operator,
                },
                Sha256::digest(token.as_bytes()).into(),
            )],
        }
    }

    /// Parses `name:role:token[,name:role:token...]`, role being `operator`
    /// or `viewer`. Rejects empty/duplicate/oddly-named entries, unknown
    /// roles, duplicate credentials and tokens shorter than [`MIN_TOKEN_LEN`]
    /// or not composed of visible ASCII excluding commas (a token may itself contain `:`).
    /// Named identities and total entries are bounded to fit audit review.
    pub fn from_spec(spec: &str) -> Result<Self, String> {
        // Bound the whole input, including ignored whitespace and empty entries.
        const MAX_SPEC_LEN: usize = MAX_TOKEN_ENTRIES * (MAX_ACTOR_NAME_LEN + MAX_TOKEN_LEN + 16);
        if spec.len() > MAX_SPEC_LEN {
            return Err("control token specification exceeds size limit".into());
        }
        let mut entries: Vec<(Identity, [u8; 32])> = Vec::new();
        for (index, item) in spec
            .split(',')
            .map(str::trim)
            .filter(|i| !i.is_empty())
            .enumerate()
        {
            let entry = index + 1;
            if entry > MAX_TOKEN_ENTRIES {
                return Err("too many configured control token entries".into());
            }
            let mut parts = item.splitn(3, ':');
            let (Some(name), Some(role), Some(token)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(format!(
                    "token entry {entry} must look like name:role:token"
                ));
            };
            if name.is_empty()
                || name.len() > MAX_ACTOR_NAME_LEN
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            {
                return Err(format!(
                    "invalid name in token entry {entry}: use letters, digits, '.', '_' or '-'"
                ));
            }
            if matches!(name, SHARED_IDENTITY | "anonymous" | "unauthenticated") {
                return Err("reserved control token identity".into());
            }
            let role = match role {
                "operator" => Role::Operator,
                "viewer" => Role::Viewer,
                _ => {
                    return Err(format!(
                        "unknown role in token entry {entry}: use operator or viewer"
                    ));
                }
            };
            validate_config_token(token)?;
            if entries.iter().any(|(i, _)| i.name == name) {
                return Err(format!("duplicate name in token entry {entry}"));
            }
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            if entries.iter().any(|(_, previous)| previous == &digest) {
                return Err(format!("duplicate credential in token entry {entry}"));
            }
            entries.push((
                Identity {
                    name: name.to_string(),
                    role,
                },
                digest,
            ));
        }
        if entries.is_empty() {
            return Err("no token entries".to_string());
        }
        Ok(Self { entries })
    }

    /// Combines the named tokens in `multi_var` with the legacy single token
    /// in `single_var`. `Ok(None)`: neither is set. A malformed or too-short
    /// token is an error, never silently ignored.
    pub fn from_env(single_var: &str, multi_var: &str) -> Result<Option<Self>, String> {
        let get = |var: &str| {
            configured_env_value(std::env::var(var))
                .map_err(|error| format!("{error} (from {var})"))
        };
        let single = get(single_var)?;
        let multi = get(multi_var)?;
        Self::from_values(single.as_deref(), multi.as_deref())
            .map_err(|e| format!("{e} (from {single_var}/{multi_var})"))
    }

    /// Pure core of [`TokenSet::from_env`].
    pub fn from_values(single: Option<&str>, multi: Option<&str>) -> Result<Option<Self>, String> {
        let mut set: Option<Self> = None;
        if let Some(spec) = multi {
            set = Some(Self::from_spec(spec)?);
        }
        if let Some(token) = single {
            validate_config_token(token)?;
            let single = Self::single(token);
            match &mut set {
                Some(existing) => {
                    if existing.entries.len() >= MAX_TOKEN_ENTRIES {
                        return Err("too many configured control token entries".into());
                    }
                    if existing
                        .entries
                        .iter()
                        .any(|(_, digest)| digest == &single.entries[0].1)
                    {
                        return Err(
                            "duplicate credential between named and shared control tokens".into(),
                        );
                    }
                    existing.entries.extend(single.entries);
                }
                None => set = Some(single),
            }
        }
        Ok(set)
    }

    /// Adds one explicitly selected overlapping replacement per existing named
    /// actor. Roles are inherited, never independently selected. The legacy
    /// shared actor is not eligible. The original set is not modified.
    pub fn with_rotation_spec(mut self, spec: &str) -> Result<Self, String> {
        // The input and combined credentials have the same bounds as the
        // primary configuration. Reject an empty explicit rotation setting.
        const MAX_SPEC_LEN: usize = MAX_TOKEN_ENTRIES * (MAX_ACTOR_NAME_LEN + MAX_TOKEN_LEN + 1);
        if spec.is_empty() || spec.len() > MAX_SPEC_LEN {
            return Err("invalid control token rotation specification size".into());
        }
        let original_count = self.entries.len();
        let mut additions = Vec::new();
        let mut selected_names = std::collections::HashSet::new();
        for (index, raw) in spec.split(',').enumerate() {
            let entry = index + 1;
            if original_count + additions.len() >= MAX_TOKEN_ENTRIES {
                return Err("too many configured control token entries including rotations".into());
            }
            let (name, token) = raw
                .split_once(':')
                .ok_or_else(|| format!("invalid rotation entry {entry}: expected name:token"))?;
            // Only match existing canonical named identities. No whitespace
            // normalization or implicit identity/role creation.
            if name == SHARED_IDENTITY {
                return Err("shared control identity cannot overlap rotations".into());
            }
            let mut actors = self.entries[..original_count]
                .iter()
                .filter(|(identity, _)| identity.name == name);
            let (identity, _) = actors
                .next()
                .ok_or_else(|| format!("unknown named actor in rotation entry {entry}"))?;
            if actors.next().is_some() || !selected_names.insert(name) {
                return Err(format!("multiple overlapping rotations in entry {entry}"));
            }
            validate_config_token(token)?;
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            if self.entries.iter().any(|(_, previous)| previous == &digest)
                || additions.iter().any(|(_, previous)| previous == &digest)
            {
                return Err(format!("duplicate credential in rotation entry {entry}"));
            }
            additions.push((identity.clone(), digest));
        }
        self.entries.extend(additions);
        Ok(self)
    }

    /// Pure startup admission. An explicitly present rotation spec requires
    /// an existing named primary identity and cannot enable anonymous access.
    pub fn from_values_with_rotation(
        single: Option<&str>,
        multi: Option<&str>,
        rotation: Option<&str>,
    ) -> Result<Option<Self>, String> {
        let primary = Self::from_values(single, multi)?;
        match rotation {
            None => Ok(primary),
            Some(spec) => {
                let set = primary.ok_or("rotation requires primary named control tokens")?;
                set.with_rotation_spec(spec).map(Some)
            }
        }
    }

    /// Startup-only overlap configuration. Existing from_env callers and the
    /// shared-token configuration contract remain unchanged. An explicit
    /// empty/non-Unicode rotation is an error, not an absent setting.
    pub fn from_env_with_rotation(
        single_var: &str,
        multi_var: &str,
        rotation_var: &str,
    ) -> Result<Option<Self>, String> {
        let get = |var: &str| {
            configured_env_value(std::env::var(var))
                .map_err(|error| format!("{error} (from {var})"))
        };
        let single = get(single_var)?;
        let multi = get(multi_var)?;
        let rotation = match std::env::var(rotation_var) {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(format!(
                    "invalid rotation environment (from {rotation_var})"
                ));
            }
        };
        Self::from_values_with_rotation(single.as_deref(), multi.as_deref(), rotation.as_deref())
            .map_err(|error| format!("{error} (from {single_var}/{multi_var}/{rotation_var})"))
    }

    /// Looks up a presented raw token. Compares against EVERY entry (no early
    /// exit) so timing does not reveal which entry, if any, matched.
    pub fn identify(&self, presented: &str) -> Option<&Identity> {
        let other: [u8; 32] = Sha256::digest(presented.as_bytes()).into();
        let mut found: Option<&Identity> = None;
        let mut matches = 0usize;
        for (identity, digest) in &self.entries {
            let diff = digest
                .iter()
                .zip(other.iter())
                .fold(0u8, |acc, (a, b)| acc | (a ^ b));
            if diff == 0 {
                found = Some(identity);
                matches += 1;
            }
        }
        if matches == 1 { found } else { None }
    }

    /// Identifies the caller from an `Authorization: Bearer <token>` header.
    pub fn identify_headers(&self, headers: &HeaderMap) -> Option<&Identity> {
        presented_token(headers).and_then(|presented| self.identify(presented))
    }

    /// Number of admitted credentials (overlap counts twice for one actor).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Builds an `Authorization` header value for clients.
pub fn bearer_header_value(token: &str) -> String {
    format!("Bearer {token}")
}

pub fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        "unauthorized\n",
    )
        .into_response()
}

/// axum middleware: rejects requests without a valid bearer token.
/// Use with `axum::middleware::from_fn_with_state(Arc<BearerToken>, require_bearer)`.
pub async fn require_bearer(
    State(token): State<Arc<BearerToken>>,
    request: Request,
    next: Next,
) -> Response {
    if token.check_headers(request.headers()) {
        next.run(request).await
    } else {
        tracing::warn!(path = %request.uri().path(), "rejected request: missing/invalid bearer token");
        unauthorized()
    }
}

/// Append-only JSON-lines audit trail.
pub struct AuditLog {
    file: Mutex<AuditState>,
    #[cfg(unix)]
    path: std::path::PathBuf,
}

/// Acknowledgment of one synced JSONL append and its exact byte range.
/// The digest includes the final LF. It is not a signature, a proof of
/// history integrity, or an acknowledgment of the audited action itself.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AuditAppendReceipt {
    pub start_offset: u64,
    pub end_offset_exclusive: u64,
    pub record_sha256: String,
}

struct AuditState {
    file: File,
    failed: bool,
    expected_len: u64,
    expected_tail: Vec<u8>,
}

impl Drop for AuditState {
    fn drop(&mut self) {
        // Closing only our descriptor may leave the open description alive
        // briefly in a concurrent fork before exec, retaining its flock.
        // Release the cooperative ownership explicitly at teardown.
        if let Err(error) = self.file.unlock() {
            tracing::warn!(target: "audit", kind = ?error.kind(), "could not explicitly unlock audit writer");
        }
    }
}

#[cfg(unix)]
fn validate_audit_identity(file: &File, path: &Path) -> io::Result<()> {
    let held = file.metadata()?;
    let named = std::fs::symlink_metadata(path)?;
    for meta in [&held, &named] {
        if !meta.is_file()
            || meta.nlink() != 1
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.mode() & 0o7037 != 0
        {
            return Err(io::Error::other(
                "unsafe audit file identity or permissions",
            ));
        }
    }
    if (held.dev(), held.ino()) != (named.dev(), named.ino()) {
        return Err(io::Error::other("audit file identity changed"));
    }
    Ok(())
}

impl AuditLog {
    /// Opens for append, creating parent directories as needed.
    /// New Unix files have mode 0600 (subject to umask); existing modes
    /// are unchanged; Unix rejects unsafe identities and permissions.
    /// Requires read/append access, an exclusive cooperative file lock and
    /// an empty file or a complete, bounded final JSON record. No repair.
    pub fn open(path: &Path) -> std::io::Result<Self> {
        #[cfg(unix)]
        let absolute = std::path::absolute(path)?;
        #[cfg(unix)]
        let path = absolute.as_path();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        let file = {
            use rustix::fs::{Mode, OFlags};
            let fd = rustix::fs::open(
                path,
                OFlags::RDWR
                    | OFlags::APPEND
                    | OFlags::CREATE
                    | OFlags::NOFOLLOW
                    | OFlags::NONBLOCK
                    | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?;
            let file = File::from(fd);
            validate_audit_identity(&file, path)?;
            file
        };
        #[cfg(not(unix))]
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        // Cooperative exclusive ownership for the lifetime of this open
        // description. Never wait for or steal another writer's lock.
        file.try_lock()
            .map_err(|_| io::Error::other("audit writer already active or lock unavailable"))?;
        // Establish the drop guard immediately, including on a refused
        // startup tail/identity check.
        let mut state = AuditState {
            file,
            failed: false,
            expected_len: 0,
            expected_tail: Vec::new(),
        };
        #[cfg(unix)]
        validate_audit_identity(&state.file, path)?;
        (state.expected_len, state.expected_tail) = audit_admission::validate_tail(&state.file)?;
        #[cfg(unix)]
        validate_audit_identity(&state.file, path)?;
        Ok(Self {
            file: Mutex::new(state),
            #[cfg(unix)]
            path: absolute,
        })
    }

    /// Records one event. Failures are logged, never panic: an action
    /// that already happened must not be turned into a crash by auditing.
    pub fn record(&self, actor: &str, action: &str, detail: serde_json::Value) {
        match self.try_record(actor, action, &detail) {
            Ok(()) => tracing::info!(target: "audit", actor, action, %detail, "audit"),
            Err(error) => {
                tracing::error!(target: "audit", kind = ?error.kind(), "FAILED to write audit record")
            }
        }
    }

    /// Appends one JSON line and syncs its data. An error means durability
    /// was not acknowledged; a partial append may already have occurred.
    pub fn try_record(
        &self,
        actor: &str,
        action: &str,
        detail: &serde_json::Value,
    ) -> io::Result<()> {
        self.try_record_with_receipt(actor, action, detail)
            .map(|_| ())
    }

    /// Append, sync and verify the new record and the preceding bounded
    /// tail before acknowledging exact byte offsets. Failed acknowledgments
    /// may leave bytes on disk; no automatic rollback or retry is performed.
    pub fn try_record_with_receipt(
        &self,
        actor: &str,
        action: &str,
        detail: &serde_json::Value,
    ) -> io::Result<AuditAppendReceipt> {
        let bytes = audit_admission::encode(actor, action, detail)?;
        let mut state = self
            .file
            .lock()
            .map_err(|_| io::Error::other("audit log lock poisoned"))?;
        if state.failed {
            return Err(io::Error::other("audit sink requires reconciliation"));
        }
        let result: io::Result<AuditAppendReceipt> = (|| {
            #[cfg(unix)]
            validate_audit_identity(&state.file, &self.path)?;
            let start = state.expected_len;
            audit_admission::require_tail_at(&state.file, start, start, &state.expected_tail)?;
            let next_len = state
                .expected_len
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| io::Error::other("audit length overflow"))?;
            state.file.write_all(&bytes)?;
            state.file.sync_data()?;
            #[cfg(unix)]
            validate_audit_identity(&state.file, &self.path)?;
            audit_admission::require_tail_at(&state.file, next_len, start, &state.expected_tail)?;
            audit_admission::require_tail_at(&state.file, next_len, next_len, &bytes)?;
            // The path must still identify the checked descriptor after read-back.
            #[cfg(unix)]
            validate_audit_identity(&state.file, &self.path)?;
            audit_admission::require_length(&state.file, next_len)?;
            let receipt = AuditAppendReceipt {
                start_offset: start,
                end_offset_exclusive: next_len,
                record_sha256: format!("{:x}", Sha256::digest(&bytes)),
            };
            state.expected_len = next_len;
            state.expected_tail = bytes;
            Ok(receipt)
        })();
        if result.is_err() {
            state.failed = true;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::routing::get;
    use tower::ServiceExt;

    #[test]
    fn verify_accepts_only_the_exact_token() {
        let t = BearerToken::new("s3cret");
        assert!(t.verify("s3cret"));
        assert!(!t.verify("s3cret "));
        assert!(!t.verify(""));
        assert!(!t.verify("S3CRET"));
        assert_eq!(t.fingerprint().len(), 8);
        assert!(!format!("{t:?}").contains("s3cret"));
    }

    #[test]
    fn header_parsing() {
        let t = BearerToken::new("abc");
        let mut h = HeaderMap::new();
        assert!(!t.check_headers(&h));
        h.insert(header::AUTHORIZATION, "Bearer abc".parse().unwrap());
        assert!(t.check_headers(&h));
        h.insert(header::AUTHORIZATION, "Basic abc".parse().unwrap());
        assert!(!t.check_headers(&h));
        h.insert(header::AUTHORIZATION, "Bearer nope".parse().unwrap());
        assert!(!t.check_headers(&h));
    }

    #[tokio::test]
    async fn middleware_gates_routes() {
        let token = Arc::new(BearerToken::new("tok"));
        let app = Router::new()
            .route("/x", get(|| async { "ok" }))
            .route_layer(axum::middleware::from_fn_with_state(token, require_bearer));

        let no_auth = app
            .clone()
            .oneshot(Request::get("/x").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(no_auth.status(), StatusCode::UNAUTHORIZED);
        assert!(no_auth.headers().contains_key(header::WWW_AUTHENTICATE));

        let ok = app
            .oneshot(
                Request::get("/x")
                    .header(header::AUTHORIZATION, "Bearer tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
    }

    #[test]
    fn audit_log_appends_json_lines_across_reopen() {
        let dir = std::env::temp_dir().join(format!("apexes-audit-test-{}", std::process::id()));
        let path = dir.join("nested").join("audit.jsonl");
        {
            let log = AuditLog::open(&path).unwrap();
            log.record("token:abcd1234", "halt", serde_json::json!({"reason": "x"}));
        }
        {
            let log = AuditLog::open(&path).unwrap();
            log.record("anonymous", "unauthorized", serde_json::json!({}));
        }
        let lines: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["action"], "halt");
        assert_eq!(lines[0]["detail"]["reason"], "x");
        assert_eq!(lines[1]["actor"], "anonymous");
        assert!(lines[0]["ts"].is_string());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn audit_new_file_is_private_and_existing_mode_is_preserved() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("apexes-audit-mode-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        drop(AuditLog::open(&path).unwrap());
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        drop(AuditLog::open(&path).unwrap());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn audit_rejects_unsafe_leaf_without_modifying_target() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let alias = dir.path().join("alias");
        drop(AuditLog::open(&path).unwrap());
        symlink(&path, &alias).unwrap();
        assert!(AuditLog::open(&alias).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(AuditLog::open(&path).is_err());
        std::fs::remove_file(&alias).unwrap();
        // rustix intentionally omits mkfifoat on Apple targets.
        #[cfg(not(target_vendor = "apple"))]
        {
            rustix::fs::mkfifoat(
                rustix::fs::CWD,
                &alias,
                rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            )
            .unwrap();
            assert!(AuditLog::open(&alias).is_err());
        }
        for mode in [0o660, 0o644, 0o670, 0o4600] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(AuditLog::open(&path).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"");
    }

    #[cfg(unix)]
    #[test]
    fn audit_replacement_latches_refusal_even_after_path_restored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let old = dir.path().join("old.jsonl");
        let log = AuditLog::open(&path).unwrap();
        log.try_record("alice", "first", &serde_json::json!({}))
            .unwrap();
        let retained = std::fs::read(&path).unwrap();
        std::fs::rename(&path, &old).unwrap();
        drop(AuditLog::open(&path).unwrap());
        assert!(
            log.try_record("alice", "second", &serde_json::json!({}))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"");
        assert_eq!(std::fs::read(&old).unwrap(), retained);
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(&old, &path).unwrap();
        assert!(
            log.try_record("alice", "third", &serde_json::json!({}))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), retained);
    }

    #[test]
    fn audit_write_failure_is_reported_without_panicking() {
        let dir = std::env::temp_dir().join(format!("apexes-audit-failure-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        std::fs::write(&path, b"existing\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let log = AuditLog {
            file: Mutex::new(AuditState {
                file: File::open(&path).unwrap(),
                failed: false,
                expected_len: 9,
                expected_tail: b"existing\n".to_vec(),
            }),
            #[cfg(unix)]
            path: path.clone(),
        };
        assert!(
            log.try_record("alice", "halt", &serde_json::json!({}))
                .is_err()
        );
        log.record("alice", "halt", serde_json::json!({}));
        assert!(log.file.lock().unwrap().failed);
        assert_eq!(std::fs::read(&path).unwrap(), b"existing\n");
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn audit_drop_unlocks_even_with_retained_open_description() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let log = AuditLog::open(&path).unwrap();
        let inherited = log.file.lock().unwrap().file.try_clone().unwrap();
        assert!(AuditLog::open(&path).is_err());
        drop(log);
        // Simulate a concurrent fork's inherited descriptor. The original
        // open description remains alive, but ownership has been released.
        let next = AuditLog::open(&path).unwrap();
        next.try_record("alice", "restart", &serde_json::json!({}))
            .unwrap();
        drop(inherited);
        drop(next);
        assert!(AuditLog::open(&path).is_ok());
    }

    #[test]
    fn audit_poisoned_lock_returns_error() {
        let dir = std::env::temp_dir().join(format!("apexes-audit-poison-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let log = AuditLog::open(&dir.join("audit.jsonl")).unwrap();
        std::thread::scope(|scope| {
            let result = scope
                .spawn(|| {
                    let _guard = log.file.lock().unwrap();
                    panic!("test-only audit lock poison");
                })
                .join();
            assert!(result.is_err());
        });
        assert!(
            log.try_record("alice", "halt", &serde_json::json!({}))
                .is_err()
        );
        log.record("alice", "halt", serde_json::json!({}));
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn audit_concurrent_records_are_complete_json_lines() {
        let dir =
            std::env::temp_dir().join(format!("apexes-audit-concurrent-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        let log = AuditLog::open(&path).unwrap();
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let log = &log;
                scope.spawn(move || {
                    for sequence in 0..8 {
                        log.try_record(
                            "alice",
                            "test",
                            &serde_json::json!({
                                "worker": worker, "sequence": sequence, "text": "line\nbreak"
                            }),
                        )
                        .unwrap();
                    }
                });
            }
        });
        drop(log);
        let contents = std::fs::read_to_string(&path).unwrap();
        let mut observed = std::collections::BTreeSet::new();
        for line in contents.lines() {
            let record: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(record["actor"], "alice");
            assert_eq!(record["action"], "test");
            assert_eq!(record["detail"]["text"], "line\nbreak");
            assert!(observed.insert((
                record["detail"]["worker"].as_u64().unwrap(),
                record["detail"]["sequence"].as_u64().unwrap(),
            )));
        }
        assert_eq!(
            observed,
            (0_u64..4)
                .flat_map(|w| (0_u64..8).map(move |s| (w, s)))
                .collect::<std::collections::BTreeSet<_>>()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn token_set_parses_names_roles_and_tokens_with_colons() {
        let set = TokenSet::from_spec(
            "alice:operator:aaaaaaaaaaaaaaaa, bob:viewer:bbbbbbbb:bbbbbbbb:bb ,",
        )
        .unwrap();
        assert_eq!(set.len(), 2);
        let alice = set.identify("aaaaaaaaaaaaaaaa").unwrap();
        assert_eq!((alice.name.as_str(), alice.role), ("alice", Role::Operator));
        let bob = set.identify("bbbbbbbb:bbbbbbbb:bb").unwrap();
        assert_eq!((bob.name.as_str(), bob.role), ("bob", Role::Viewer));
        assert!(!bob.role.can_command() && alice.role.can_command());
        assert!(set.identify("nope").is_none());
        assert!(set.identify("").is_none());
    }

    #[test]
    fn token_set_rejects_bad_specs() {
        let ok = "x".repeat(16);
        for (spec, why) in [
            ("".to_string(), "empty"),
            ("alice".to_string(), "missing fields"),
            (format!("alice:boss:{ok}"), "unknown role"),
            ("alice:operator:short".to_string(), "short token"),
            (format!("al ice:operator:{ok}"), "bad name"),
            (format!("shared:operator:{ok}"), "reserved name"),
            (format!("a:operator:{ok},a:viewer:{ok}y"), "duplicate name"),
        ] {
            assert!(TokenSet::from_spec(&spec).is_err(), "{why}: {spec}");
        }
    }

    #[test]
    fn token_set_combines_legacy_shared_token_with_named_ones() {
        let long = "s".repeat(20);
        let none = TokenSet::from_values(None, None).unwrap();
        assert!(none.is_none());

        let only_shared = TokenSet::from_values(Some(&long), None).unwrap().unwrap();
        let id = only_shared.identify(&long).unwrap();
        assert_eq!(
            (id.name.as_str(), id.role),
            (SHARED_IDENTITY, Role::Operator)
        );

        let both = TokenSet::from_values(
            Some(&long),
            Some(&format!("carol:viewer:{}", "c".repeat(16))),
        )
        .unwrap()
        .unwrap();
        assert_eq!(both.len(), 2);
        assert_eq!(both.identify(&long).unwrap().name, SHARED_IDENTITY);
        assert_eq!(both.identify(&"c".repeat(16)).unwrap().name, "carol");

        assert!(TokenSet::from_values(Some("short"), None).is_err());
    }

    #[test]
    fn token_set_identifies_from_headers_and_never_prints_secrets() {
        let set = TokenSet::from_spec(&format!("dave:operator:{}", "d".repeat(16))).unwrap();
        let mut h = HeaderMap::new();
        assert!(set.identify_headers(&h).is_none());
        h.insert(
            header::AUTHORIZATION,
            format!("Bearer {}", "d".repeat(16)).parse().unwrap(),
        );
        assert_eq!(set.identify_headers(&h).unwrap().name, "dave");
        h.insert(header::AUTHORIZATION, "Basic abc".parse().unwrap());
        assert!(set.identify_headers(&h).is_none());
        let shown = format!("{set:?}");
        assert!(shown.contains("dave") && !shown.contains(&"d".repeat(16)));
    }
}

#[cfg(test)]
mod credential_identity_tests {
    use super::*;

    #[test]
    fn duplicate_credentials_are_refused_for_all_role_orders() {
        let token = "credential-unique-123";
        for (a, b) in [
            ("viewer", "operator"),
            ("operator", "viewer"),
            ("operator", "operator"),
            ("viewer", "viewer"),
        ] {
            let spec = format!("alice:{a}:{token},bob:{b}:{token}");
            let error = TokenSet::from_spec(&spec).unwrap_err();
            assert!(error.contains("duplicate credential"));
            assert!(!error.contains(token));
        }
        let error =
            TokenSet::from_values(Some(token), Some(&format!("alice:viewer:{token}"))).unwrap_err();
        assert!(error.contains("duplicate credential"));
        assert!(!error.contains(token));
    }

    #[test]
    fn ambiguous_internal_identity_fails_closed() {
        let token = "credential-unique-123";
        let mut set = TokenSet::single(token);
        set.entries.push((
            Identity {
                name: "viewer".into(),
                role: Role::Viewer,
            },
            set.entries[0].1,
        ));
        assert!(set.identify(token).is_none());
    }

    #[test]
    fn invalid_fields_never_echo_credential_material() {
        let secret = "sensitive-token-material-123";
        for spec in [
            secret.to_string(),
            format!("{secret}:not-a-role"),
            format!("alice:{secret}:valid-looking-token"),
            format!("{secret} invalid:viewer:valid-looking-token"),
            format!("alice:viewer:{secret}\tmore"),
            format!("alice:viewer:{secret}é"),
        ] {
            let error = TokenSet::from_spec(&spec).unwrap_err();
            assert!(!error.contains(secret));
        }
        assert!(TokenSet::from_values(Some("secret with whitespace"), None).is_err());
        assert!(TokenSet::from_values(Some("nonascii-credential-é"), None).is_err());
    }

    #[test]
    fn environment_lookup_distinguishes_absent_empty_and_invalid_encoding() {
        use std::env::VarError;
        use std::ffi::OsString;
        assert_eq!(
            configured_env_value(Err(VarError::NotPresent)).unwrap(),
            None
        );
        assert_eq!(configured_env_value(Ok("  ".into())).unwrap(), None);
        assert_eq!(
            configured_env_value(Ok(" token ".into()))
                .unwrap()
                .as_deref(),
            Some("token")
        );
        let error =
            configured_env_value(Err(VarError::NotUnicode(OsString::from("secret-material"))))
                .unwrap_err();
        assert!(!error.contains("secret-material"));
    }

    #[test]
    fn distinct_credentials_preserve_exact_roles() {
        let viewer = "viewer-token:unique";
        let operator = "operator-token:unique";
        let legacy = "legacy-token:unique";
        let set = TokenSet::from_values(
            Some(legacy),
            Some(&format!("alice:viewer:{viewer},bob:operator:{operator}")),
        )
        .unwrap()
        .unwrap();
        assert_eq!(set.identify(viewer).unwrap().role, Role::Viewer);
        assert_eq!(set.identify(operator).unwrap().role, Role::Operator);
        assert_eq!(set.identify(legacy).unwrap().name, SHARED_IDENTITY);
        assert!(set.identify("unrecognized").is_none());
    }
}

pub mod custody;
#[cfg(unix)]
pub mod custody_rotation;
