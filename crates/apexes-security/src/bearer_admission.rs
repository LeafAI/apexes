//! Shared bearer admission for the gateway and engine control surfaces (11.2).
//! This validates credential syntax, not entropy or rotation provenance.

use crate::MIN_TOKEN_LEN;
use axum::http::{HeaderMap, header};

/// Bound credential hashing and configuration parsing.
pub const MAX_TOKEN_LEN: usize = 4096;
/// Match the bounded actor-name contract of the offline audit reviewer.
pub const MAX_ACTOR_NAME_LEN: usize = 256;
/// Includes the optional legacy shared identity.
pub const MAX_TOKEN_ENTRIES: usize = 512;

/// Credential syntax shared by configured engine, gateway and metrics tokens.
/// Commas cannot be admitted: intermediaries may combine repeated headers
/// with commas. Colons and other visible non-comma ASCII remain supported.
pub fn validate_config_token(token: &str) -> Result<(), String> {
    if !(MIN_TOKEN_LEN..=MAX_TOKEN_LEN).contains(&token.len()) || !valid_bytes(token) {
        return Err(format!(
            "bearer token must contain {MIN_TOKEN_LEN} to {MAX_TOKEN_LEN} visible ASCII characters without commas"
        ));
    }
    Ok(())
}

fn valid_bytes(token: &str) -> bool {
    token.bytes().all(|b| b.is_ascii_graphic() && b != b',')
}

/// Do not authenticate a request with more than one Authorization value,
/// even when the values match. Also refuse comma-joined values.
pub(crate) fn presented_token(headers: &HeaderMap) -> Option<&str> {
    let values = headers.get_all(header::AUTHORIZATION);
    let mut values = values.iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    // Preserve the existing exact scheme and surrounding OWS behavior.
    // In-process test tokens may be shorter than configured credentials.
    let token = value.strip_prefix("Bearer ")?.trim_matches([' ', '\t']);
    if token.is_empty() || token.len() > MAX_TOKEN_LEN || !valid_bytes(token) {
        return None;
    }
    Some(token)
}
