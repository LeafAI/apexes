//! Explicit, bounded connection policy shared by the durable companions.
use std::{path::PathBuf, time::Duration};

/// The only endpoints a finite companion is allowed to try. All remote
/// endpoints must be TLS, with one credential for the explicitly trusted pool.
pub struct ConnectionConfig {
    servers: Vec<async_nats::ServerAddr>,
    auth: Authentication,
    tls: bool,
    ca: Option<PathBuf>,
    client_identity: Option<(PathBuf, PathBuf)>,
}

enum Authentication {
    Token(String),
    User { name: String, password: String },
}

fn valid_secret(secret: &str) -> bool {
    (16..=4096).contains(&secret.len()) && secret.bytes().all(|b| b.is_ascii_graphic())
}

fn safe_public_file(path: &std::path::Path) -> bool {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    if !path.is_absolute() {
        return false;
    }
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    metadata.file_type().is_file() && metadata.len() > 0 && {
        #[cfg(unix)]
        {
            metadata.nlink() == 1
        }
        #[cfg(not(unix))]
        {
            true
        }
    }
}

#[cfg(unix)]
fn safe_private_key(path: &std::path::Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    if !path.is_absolute() {
        return false;
    }
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    metadata.file_type().is_file()
        && metadata.nlink() == 1
        && metadata.uid() == rustix::process::geteuid().as_raw()
        && matches!(metadata.mode() & 0o7777, 0o400 | 0o600)
        && metadata.len() > 0
}

#[cfg(not(unix))]
fn safe_private_key(path: &std::path::Path) -> bool {
    safe_public_file(path)
}

fn client_identity_settings(
    certificate: Option<String>,
    private_key: Option<String>,
) -> Result<Option<(PathBuf, PathBuf)>, String> {
    match (certificate, private_key) {
        (Some(cert), Some(key)) => Ok(Some((cert.into(), key.into()))),
        (None, None) => Ok(None),
        _ => Err("configure both NATS client certificate and private key".into()),
    }
}

fn optional_setting(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err("invalid NATS credential environment".into()),
    }
}

impl ConnectionConfig {
    pub fn new(endpoints: &str, token: String, ca: Option<PathBuf>) -> Result<Self, String> {
        Self::with_credentials(endpoints, Some(token), None, None, ca)
    }

    /// Explicit, scoped broker user; the username also namespaces replies.
    pub fn new_user(
        endpoints: &str,
        name: String,
        password: String,
        ca: Option<PathBuf>,
    ) -> Result<Self, String> {
        Self::with_credentials(endpoints, None, Some(name), Some(password), ca)
    }

    fn with_credentials(
        endpoints: &str,
        token: Option<String>,
        user: Option<String>,
        password: Option<String>,
        ca: Option<PathBuf>,
    ) -> Result<Self, String> {
        let auth = match (token, user, password) {
            (Some(token), None, None) if valid_secret(&token) => Authentication::Token(token),
            (None, Some(name), Some(password))
                if (1..=64).contains(&name.len())
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    && valid_secret(&password) =>
            {
                Authentication::User { name, password }
            }
            _ => {
                return Err(
                    "configure either NATS token or complete user/password credentials".into(),
                );
            }
        };
        if endpoints.len() > 2048 {
            return Err("invalid NATS endpoint list".into());
        }
        let tls = endpoints.starts_with("tls://");
        let mut servers = Vec::<async_nats::ServerAddr>::new();
        for endpoint in endpoints.split(',') {
            if servers.len() == 3
                || !endpoint.bytes().all(|b| b.is_ascii_graphic())
                || endpoint.contains(['@', '?', '#', '%', '\\'])
            {
                return Err("invalid NATS endpoint list".into());
            }
            let authority = if tls {
                endpoint.strip_prefix("tls://")
            } else if servers.is_empty() {
                endpoint.strip_prefix("nats://127.0.0.1:")
            } else {
                None
            }
            .ok_or("NATS endpoints must all be TLS or a single IPv4 loopback address")?;
            if authority.is_empty() || authority.contains('/') {
                return Err("invalid NATS endpoint authority".into());
            }
            if !tls && !authority.parse::<u16>().is_ok_and(|n| n > 0) {
                return Err("invalid NATS loopback port".into());
            }
            let server: async_nats::ServerAddr =
                endpoint.parse().map_err(|_| "invalid NATS endpoint")?;
            if server.host().is_empty()
                || server.port() == 0
                || servers.iter().any(|s| {
                    s.host().eq_ignore_ascii_case(server.host()) && s.port() == server.port()
                })
            {
                return Err("empty or duplicate NATS endpoint".into());
            }
            servers.push(server);
        }
        if let Some(path) = &ca
            && (!tls || !safe_public_file(path))
        {
            return Err("NATS CA must be an existing absolute file for TLS endpoints".into());
        }
        Ok(Self {
            servers,
            auth,
            tls,
            ca,
            client_identity: None,
        })
    }

    /// Add a direct-issued client identity for broker-side mutual TLS.
    /// The private key must be a private, single-link file owned by this process.
    pub fn with_client_certificate(
        mut self,
        certificate: PathBuf,
        private_key: PathBuf,
    ) -> Result<Self, String> {
        if !self.tls || !safe_public_file(&certificate) || !safe_private_key(&private_key) {
            return Err("invalid NATS client identity files".into());
        }
        self.client_identity = Some((certificate, private_key));
        Ok(self)
    }

    /// Load explicit settings; absent CA uses the client's default trust store.
    /// A present but invalid CA path fails closed. Client certificate and key
    /// must be supplied together using the same prefix.
    pub fn from_env(prefix: &str) -> Result<Self, String> {
        let endpoints =
            std::env::var(format!("{prefix}_URL")).map_err(|_| "missing explicit NATS endpoint")?;
        let ca = std::env::var_os(format!("{prefix}_CA")).map(PathBuf::from);
        let client_identity = client_identity_settings(
            optional_setting(&format!("{prefix}_CLIENT_CERT"))?,
            optional_setting(&format!("{prefix}_CLIENT_KEY"))?,
        )?;
        let config = Self::with_credentials(
            &endpoints,
            optional_setting(&format!("{prefix}_TOKEN"))?,
            optional_setting(&format!("{prefix}_USER"))?,
            optional_setting(&format!("{prefix}_PASSWORD"))?,
            ca,
        )?;
        match client_identity {
            Some((certificate, private_key)) => {
                config.with_client_certificate(certificate, private_key)
            }
            None => Ok(config),
        }
    }

    /// Bound initial connection and reconnect attempts. Never trust discovery
    /// or automatically retry an ambiguous application-level publication.
    pub async fn connect(self) -> Result<async_nats::Client, String> {
        let options = match self.auth {
            Authentication::Token(token) => async_nats::ConnectOptions::with_token(token),
            Authentication::User { name, password } => {
                let prefix = format!("_INBOX.apexes.{name}");
                async_nats::ConnectOptions::with_user_and_password(name, password)
                    .custom_inbox_prefix(prefix)
            }
        };
        let mut options = options
            .require_tls(self.tls)
            .connection_timeout(Duration::from_secs(3))
            .ping_interval(Duration::from_secs(2))
            .max_reconnects(self.servers.len())
            .retain_servers_order()
            .ignore_discovered_servers();
        if let Some(ca) = self.ca {
            options = options.add_root_certificates(ca);
        }
        if let Some((certificate, private_key)) = self.client_identity {
            options = options.add_client_certificate(certificate, private_key);
        }
        tokio::time::timeout(Duration::from_secs(10), options.connect(self.servers))
            .await
            .map_err(|_| "NATS connection deadline elapsed".into())
            .and_then(|r| r.map_err(|_| "NATS connection failed".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_pool_refuses_ambiguous_or_insecure_endpoints() {
        let token = "test-token-0123456789";
        for endpoint in [
            "",
            "nats://remote.example:4222",
            "nats://127.0.0.1:0",
            "nats://127.0.0.1:4222,nats://127.0.0.1:4223",
            "tls://broker:4222,nats://127.0.0.1:4222",
            "tls://broker:4222,tls://BROKER:4222",
            "tls://broker:4222,tls://broker",
            "tls://secret@broker:4222",
            "tls://broker/path",
            "tls://broker?secret",
            "tls://broker#secret",
            "tls://broker:0",
            "tls://",
            "tls://a, tls://b",
            "tls://a,tls://b,tls://c,tls://d",
            "tls://a,",
        ] {
            assert!(
                ConnectionConfig::new(endpoint, token.into(), None).is_err(),
                "{endpoint}"
            );
        }
        for endpoint in [
            "nats://127.0.0.1:4222",
            "tls://broker",
            "tls://a:4222,tls://b:4222,tls://c:4222",
        ] {
            assert!(ConnectionConfig::new(endpoint, token.into(), None).is_ok());
        }
        assert!(ConnectionConfig::new("tls://a", "short".into(), None).is_err());
        assert!(
            ConnectionConfig::new("tls://a", token.into(), Some("relative.pem".into())).is_err()
        );
        let ca = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(ca.path(), b"trusted CA certificate").unwrap();
        assert!(
            ConnectionConfig::new(
                "nats://127.0.0.1:4222",
                token.into(),
                Some(ca.path().into())
            )
            .is_err()
        );
        assert!(ConnectionConfig::new("tls://a", token.into(), Some(ca.path().into())).is_ok());
        use std::os::unix::fs::symlink;
        let ca_alias = ca.path().with_extension("ca-link");
        symlink(ca.path(), &ca_alias).unwrap();
        assert!(ConnectionConfig::new("tls://a", token.into(), Some(ca_alias.clone())).is_err());
        std::fs::remove_file(ca_alias).unwrap();
        let ca_hardlink = ca.path().with_extension("ca-hardlink");
        std::fs::hard_link(ca.path(), &ca_hardlink).unwrap();
        assert!(ConnectionConfig::new("tls://a", token.into(), Some(ca.path().into())).is_err());
        std::fs::remove_file(ca_hardlink).unwrap();
    }

    #[test]
    fn client_identity_environment_requires_a_complete_pair() {
        assert!(client_identity_settings(None, None).unwrap().is_none());
        assert!(client_identity_settings(Some("cert.pem".into()), Some("key.pem".into())).is_ok());
        assert!(client_identity_settings(Some("cert.pem".into()), None).is_err());
        assert!(client_identity_settings(None, Some("key.pem".into())).is_err());
    }

    #[test]
    fn client_identity_requires_tls_pair_and_private_owned_key() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let certificate = tempfile::NamedTempFile::new().unwrap();
        let private_key = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(certificate.path(), b"certificate").unwrap();
        std::fs::write(private_key.path(), b"private key").unwrap();
        std::fs::set_permissions(private_key.path(), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        let valid = || {
            ConnectionConfig::new("tls://broker:4222", "test-token-0123456789".into(), None)
                .unwrap()
        };
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), private_key.path().into())
                .is_ok()
        );
        std::fs::set_permissions(private_key.path(), std::fs::Permissions::from_mode(0o400))
            .unwrap();
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), private_key.path().into())
                .is_ok()
        );
        std::fs::set_permissions(private_key.path(), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        let cert_alias = private_key.path().with_extension("cert-link");
        symlink(certificate.path(), &cert_alias).unwrap();
        assert!(
            valid()
                .with_client_certificate(cert_alias.clone(), private_key.path().into())
                .is_err()
        );
        std::fs::remove_file(cert_alias).unwrap();
        let key_alias = private_key.path().with_extension("key-link");
        symlink(private_key.path(), &key_alias).unwrap();
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), key_alias.clone())
                .is_err()
        );
        std::fs::remove_file(key_alias).unwrap();
        let hardlink = private_key.path().with_extension("key-hardlink");
        std::fs::hard_link(private_key.path(), &hardlink).unwrap();
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), private_key.path().into())
                .is_err()
        );
        std::fs::remove_file(hardlink).unwrap();
        assert!(
            ConnectionConfig::new(
                "nats://127.0.0.1:4222",
                "test-token-0123456789".into(),
                None
            )
            .unwrap()
            .with_client_certificate(certificate.path().into(), private_key.path().into())
            .is_err()
        );
        assert!(
            valid()
                .with_client_certificate("relative.crt".into(), private_key.path().into())
                .is_err()
        );
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), "relative.key".into())
                .is_err()
        );
        std::fs::set_permissions(private_key.path(), std::fs::Permissions::from_mode(0o644))
            .unwrap();
        assert!(
            valid()
                .with_client_certificate(certificate.path().into(), private_key.path().into())
                .is_err()
        );
    }

    #[test]
    fn scoped_credentials_are_exclusive_and_validate_reply_namespace() {
        let endpoint = "tls://broker:4222";
        let secret = "valid-test-secret-123";
        for name in ["", "bad.name", "bad.*", "bad.>", "bad name", "user@host"] {
            assert!(
                ConnectionConfig::new_user(endpoint, name.into(), secret.into(), None).is_err()
            );
        }
        assert!(
            ConnectionConfig::new_user(endpoint, "capture_testnet-1".into(), secret.into(), None)
                .is_ok()
        );
        assert!(
            ConnectionConfig::new_user(endpoint, "capture".into(), "short".into(), None).is_err()
        );
        for (token, user, password) in [
            (None, None, None),
            (Some(secret), Some("capture"), Some(secret)),
            (Some(secret), Some("capture"), None),
            (None, Some("capture"), None),
            (None, None, Some(secret)),
        ] {
            assert!(
                ConnectionConfig::with_credentials(
                    endpoint,
                    token.map(str::to_owned),
                    user.map(str::to_owned),
                    password.map(str::to_owned),
                    None,
                )
                .is_err()
            );
        }
    }
}
