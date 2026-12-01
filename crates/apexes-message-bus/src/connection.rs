//! Explicit, bounded connection policy shared by the durable companions.
use std::{path::PathBuf, time::Duration};

/// The only endpoints a finite companion is allowed to try. All remote
/// endpoints must be TLS, with one credential for the explicitly trusted pool.
pub struct ConnectionConfig {
    servers: Vec<async_nats::ServerAddr>,
    token: String,
    tls: bool,
    ca: Option<PathBuf>,
}

impl ConnectionConfig {
    pub fn new(endpoints: &str, token: String, ca: Option<PathBuf>) -> Result<Self, String> {
        if endpoints.len() > 2048
            || token.len() < 16
            || token.len() > 4096
            || !token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err("invalid NATS endpoint list or token".into());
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
        if let Some(path) = &ca {
            if !tls || !path.is_absolute() || !path.is_file() {
                return Err("NATS CA must be an existing absolute file for TLS endpoints".into());
            }
        }
        Ok(Self {
            servers,
            token,
            tls,
            ca,
        })
    }

    /// Load explicit settings; absent CA uses the client's default trust store.
    /// A present but invalid CA path fails closed.
    pub fn from_env(url_var: &str, token_var: &str, ca_var: &str) -> Result<Self, String> {
        let endpoints = std::env::var(url_var).map_err(|_| "missing explicit NATS endpoint")?;
        let token = std::env::var(token_var).map_err(|_| "missing explicit NATS token")?;
        let ca = std::env::var_os(ca_var).map(PathBuf::from);
        Self::new(&endpoints, token, ca)
    }

    /// Bound initial connection and reconnect attempts. Never trust discovery
    /// or automatically retry an ambiguous application-level publication.
    pub async fn connect(self) -> Result<async_nats::Client, String> {
        let mut options = async_nats::ConnectOptions::with_token(self.token)
            .require_tls(self.tls)
            .connection_timeout(Duration::from_secs(3))
            .max_reconnects(self.servers.len())
            .retain_servers_order()
            .ignore_discovered_servers();
        if let Some(ca) = self.ca {
            options = options.add_root_certificates(ca);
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
        assert!(
            ConnectionConfig::new(
                "nats://127.0.0.1:4222",
                token.into(),
                Some(ca.path().into())
            )
            .is_err()
        );
        assert!(ConnectionConfig::new("tls://a", token.into(), Some(ca.path().into())).is_ok());
    }
}
