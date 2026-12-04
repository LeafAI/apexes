//! Request signing, behind a trait so the credential type is swappable.
//!
//! HMAC-SHA-256 is the default: the secret is in this process. Some Binance
//! APIs (and some operators) need Ed25519, where the private key lives
//! elsewhere, for example in an ssh-agent; such a signer implements the same
//! trait and nothing that consumes it changes.

use crate::signing::sign_query_string;

/// Produces the `signature` parameter for Binance signed requests.
pub trait ParamSigner: Send + Sync {
    /// The API key sent with each request (public, not a secret).
    fn api_key(&self) -> &str;

    /// Signs `payload`, the request parameters sorted by name and joined as
    /// `k=v&k=v`, exactly as Binance specifies. Returns the signature in the
    /// encoding Binance expects for this key type (lower-case hex for HMAC,
    /// base64 for Ed25519). The error text must never contain key material.
    fn sign(&self, payload: &str) -> Result<String, String>;
}

/// HMAC-SHA-256 with a secret held in memory.
#[derive(Clone)]
pub struct HmacSigner {
    api_key: String,
    api_secret: String,
}

impl HmacSigner {
    pub fn new(api_key: impl Into<String>, api_secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
        }
    }
}

impl std::fmt::Debug for HmacSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HmacSigner")
            .field("api_key", &"<redacted>")
            .field("api_secret", &"<redacted>")
            .finish()
    }
}

impl ParamSigner for HmacSigner {
    fn api_key(&self) -> &str {
        &self.api_key
    }

    fn sign(&self, payload: &str) -> Result<String, String> {
        Ok(sign_query_string(&self.api_secret, payload))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_signer_matches_the_documented_known_answer() {
        // Binance's documented example (see `signing::tests`).
        let signer = HmacSigner::new(
            "vmPUZE6mv9SD5VNHk4HlWFsOr6aKE2zvsw0MuIgwCIPy6utIco14y7Ju91duEh8A",
            "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j",
        );
        let payload = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559";
        assert_eq!(
            signer.sign(payload).unwrap(),
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn debug_output_never_shows_the_key_or_secret() {
        let signer = HmacSigner::new("MY-API-KEY", "MY-SECRET");
        let shown = format!("{signer:?}");
        assert!(
            !shown.contains("MY-API-KEY") && !shown.contains("MY-SECRET"),
            "{shown}"
        );
    }
}

/// An externally held Ed25519 key, pinned to the exact public key and
/// version. This adapter is for WebSocket subscription signing only.
pub struct CustodySubscriptionSigner<P> {
    api_key: String,
    signer: apexes_security::custody::VerifiedSigner<P>,
}

impl<P: apexes_security::custody::Provider> CustodySubscriptionSigner<P> {
    pub fn new(
        api_key: String,
        signer: apexes_security::custody::VerifiedSigner<P>,
    ) -> Result<Self, String> {
        if api_key.is_empty()
            || api_key.len() > 256
            || !api_key.bytes().all(|b| b.is_ascii_alphanumeric())
            || signer.binding().purpose() != apexes_security::custody::Purpose::BinanceSubscription
        {
            return Err("invalid subscription custody binding".into());
        }
        Ok(Self { api_key, signer })
    }
}

impl<P: apexes_security::custody::Provider> ParamSigner for CustodySubscriptionSigner<P> {
    fn api_key(&self) -> &str {
        &self.api_key
    }

    fn sign(&self, payload: &str) -> Result<String, String> {
        use base64::Engine;
        let signature = self
            .signer
            .sign(
                apexes_security::custody::Purpose::BinanceSubscription,
                payload.as_bytes(),
            )
            .map_err(|error| error.to_string())?;
        Ok(base64::engine::general_purpose::STANDARD.encode(signature))
    }
}

impl<P> std::fmt::Debug for CustodySubscriptionSigner<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustodySubscriptionSigner")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod custody_tests {
    use super::*;
    use apexes_security::custody::{KeyBinding, Provider, Purpose, Refusal, VerifiedSigner};
    use base64::Engine;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    struct MockProvider(Ed25519KeyPair);

    impl Provider for MockProvider {
        fn sign(&self, _: &KeyBinding, message: &[u8]) -> Result<[u8; 64], Refusal> {
            Ok(self.0.sign(message).as_ref().try_into().unwrap())
        }
    }

    #[test]
    fn verified_custody_signature_matches_subscription_wire_payload() {
        let key = Ed25519KeyPair::from_seed_unchecked(&[17; 32]).unwrap();
        let public: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let binding = KeyBinding::new(
            "subscription-v1".into(),
            public,
            Purpose::BinanceSubscription,
        )
        .unwrap();
        let signer = CustodySubscriptionSigner::new(
            "SyntheticApiKey".into(),
            VerifiedSigner::new(binding.clone(), MockProvider(key)),
        )
        .unwrap();
        let request =
            crate::ws_user_stream::subscribe_request(&signer, 5000, 123, "request").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&request).unwrap();
        let signature: [u8; 64] = base64::engine::general_purpose::STANDARD
            .decode(parsed["params"]["signature"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        binding
            .verify(
                b"apiKey=SyntheticApiKey&recvWindow=5000&timestamp=123",
                &signature,
            )
            .unwrap();
        assert!(!format!("{signer:?}").contains("SyntheticApiKey"));
    }

    #[test]
    fn wrong_public_key_refuses_subscription_before_wire_request() {
        let key = Ed25519KeyPair::from_seed_unchecked(&[17; 32]).unwrap();
        let other = Ed25519KeyPair::from_seed_unchecked(&[18; 32]).unwrap();
        let public: [u8; 32] = other.public_key().as_ref().try_into().unwrap();
        let binding = KeyBinding::new(
            "subscription-v1".into(),
            public,
            Purpose::BinanceSubscription,
        )
        .unwrap();
        let signer = CustodySubscriptionSigner::new(
            "SyntheticApiKey".into(),
            VerifiedSigner::new(binding, MockProvider(key)),
        )
        .unwrap();
        assert_eq!(
            crate::ws_user_stream::subscribe_request(&signer, 5000, 123, "request").unwrap_err(),
            "custody signature verification failed"
        );
    }
    #[test]
    fn kms_backed_custody_signer_matches_binance_subscription_wire_payload() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::time::Duration;

        let key = Ed25519KeyPair::from_seed_unchecked(&[29; 32]).unwrap();
        let public: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/sign", listener.local_addr().unwrap());
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut headers = String::new();
            let mut length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
                headers.push_str(&line);
            }
            let mut raw = vec![0; length];
            reader.read_exact(&mut raw).unwrap();
            let request: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(request["algorithm"], "Ed25519");
            assert_eq!(request["purpose"], "binance_subscription");
            assert_eq!(request["key_version"], "binance-sub-v1");
            let message = base64::engine::general_purpose::STANDARD
                .decode(request["message_base64"].as_str().unwrap())
                .unwrap();
            assert_eq!(
                message,
                b"apiKey=SyntheticApiKey&recvWindow=5000&timestamp=123"
            );
            let signature = key.sign(&message);
            let body = serde_json::json!({
                "key_version": "binance-sub-v1",
                "signature_base64": base64::engine::general_purpose::STANDARD.encode(signature.as_ref()),
            }).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).unwrap();
            headers
        });
        let binding = KeyBinding::new(
            "binance-sub-v1".into(),
            public,
            Purpose::BinanceSubscription,
        )
        .unwrap();
        let provider = apexes_security::custody::HttpKmsProvider::new(
            &endpoint,
            "binance-sub-v1",
            "kms-token-not-for-logs-123".into(),
        )
        .unwrap();
        let signer = CustodySubscriptionSigner::new(
            "SyntheticApiKey".into(),
            VerifiedSigner::new(binding.clone(), provider),
        )
        .unwrap();
        let request =
            crate::ws_user_stream::subscribe_request(&signer, 5000, 123, "kms-request").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&request).unwrap();
        let signature: [u8; 64] = base64::engine::general_purpose::STANDARD
            .decode(parsed["params"]["signature"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        binding
            .verify(
                b"apiKey=SyntheticApiKey&recvWindow=5000&timestamp=123",
                &signature,
            )
            .unwrap();
        assert!(
            worker
                .join()
                .unwrap()
                .to_ascii_lowercase()
                .contains("authorization: bearer")
        );
        assert!(!format!("{signer:?}").contains("kms-token-not-for-logs-123"));
    }
}
