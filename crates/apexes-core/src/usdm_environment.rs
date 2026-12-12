//! [`UsdmEnvironment`]: explicit separation between Binance USD-M Futures
//! Demo and Mainnet endpoints, product identities, ownership marker domains,
//! and credential/database environment variable names.
//!
//! Deliberately has no `Default`: every caller must choose Demo or Mainnet
//! explicitly so Mainnet can never be selected by omission.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsdmEnvironment {
    Demo,
    Mainnet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsdmEndpoints {
    pub rest_base: &'static str,
    pub history_base: &'static str,
    pub listen_key_url: &'static str,
    pub market_ws_base: &'static str,
    pub private_ws_url: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsdmEnvVars {
    pub runtime_db_url: &'static str,
    pub migration_db_url: &'static str,
    pub api_key: &'static str,
    pub api_secret: &'static str,
    pub relay_token: &'static str,
    pub kill_switch_path: &'static str,
}

impl UsdmEnvironment {
    pub fn product(self) -> &'static str {
        match self {
            Self::Demo => "binance-usdm-demo",
            Self::Mainnet => "binance-usdm-mainnet",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Demo => "demo",
            Self::Mainnet => "mainnet",
        }
    }

    pub fn is_mainnet(self) -> bool {
        matches!(self, Self::Mainnet)
    }

    pub fn owner_marker_domain(self) -> &'static str {
        match self {
            Self::Demo => "apexes:binance-usdm-demo-owner:v1",
            Self::Mainnet => "apexes:binance-usdm-mainnet-owner:v1",
        }
    }

    pub fn endpoints(self) -> UsdmEndpoints {
        match self {
            Self::Demo => UsdmEndpoints {
                rest_base: "https://demo-fapi.binance.com",
                history_base: "https://demo-fapi.binance.com/fapi/v1",
                listen_key_url: "https://demo-fapi.binance.com/fapi/v1/listenKey",
                market_ws_base: "wss://demo-fstream.binance.com",
                private_ws_url: "wss://demo-fstream.binance.com/private/ws",
            },
            Self::Mainnet => UsdmEndpoints {
                rest_base: "https://fapi.binance.com",
                history_base: "https://fapi.binance.com/fapi/v1",
                listen_key_url: "https://fapi.binance.com/fapi/v1/listenKey",
                market_ws_base: "wss://fstream.binance.com",
                private_ws_url: "wss://fstream.binance.com/private/ws",
            },
        }
    }

    pub fn env_vars(self) -> UsdmEnvVars {
        match self {
            Self::Demo => UsdmEnvVars {
                runtime_db_url: "APEXES_FUTURES_DEMO_DATABASE_URL",
                migration_db_url: "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
                api_key: "APEXES_FUTURES_DEMO_API_KEY",
                api_secret: "APEXES_FUTURES_DEMO_API_SECRET",
                relay_token: "APEXES_FUTURES_DEMO_RELAY_TOKEN",
                kill_switch_path: "APEXES_FUTURES_DEMO_KILL_SWITCH_PATH",
            },
            Self::Mainnet => UsdmEnvVars {
                runtime_db_url: "APEXES_FUTURES_MAINNET_DATABASE_URL",
                migration_db_url: "APEXES_FUTURES_MAINNET_MIGRATION_DATABASE_URL",
                api_key: "APEXES_FUTURES_MAINNET_API_KEY",
                api_secret: "APEXES_FUTURES_MAINNET_API_SECRET",
                relay_token: "APEXES_FUTURES_MAINNET_RELAY_TOKEN",
                kill_switch_path: "APEXES_FUTURES_MAINNET_KILL_SWITCH_PATH",
            },
        }
    }

    /// Domain-separated preimage for SHA-256 credential digests.
    /// Demo and Mainnet produce disjoint inputs even for identical key bytes.
    pub fn credential_digest_input(self, api_key: &str) -> String {
        format!("{}:{api_key}", self.product())
    }

    pub fn from_product(product: &str) -> Result<Self, ParseUsdmEnvironmentError> {
        match product {
            "binance-usdm-demo" => Ok(Self::Demo),
            "binance-usdm-mainnet" => Ok(Self::Mainnet),
            other => Err(ParseUsdmEnvironmentError(other.to_string())),
        }
    }
}

impl fmt::Display for UsdmEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.product())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown USD-M product {0:?}: expected \"binance-usdm-demo\" or \"binance-usdm-mainnet\"")]
pub struct ParseUsdmEnvironmentError(String);

impl FromStr for UsdmEnvironment {
    type Err = ParseUsdmEnvironmentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_product(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_and_mainnet_are_completely_disjoint() {
        let demo = UsdmEnvironment::Demo;
        let main = UsdmEnvironment::Mainnet;
        assert_ne!(demo.product(), main.product());
        assert_ne!(demo.owner_marker_domain(), main.owner_marker_domain());
        assert_ne!(demo.endpoints().rest_base, main.endpoints().rest_base);
        assert_ne!(demo.endpoints().history_base, main.endpoints().history_base);
        assert_ne!(
            demo.endpoints().listen_key_url,
            main.endpoints().listen_key_url
        );
        assert_ne!(
            demo.endpoints().market_ws_base,
            main.endpoints().market_ws_base
        );
        assert_ne!(
            demo.endpoints().private_ws_url,
            main.endpoints().private_ws_url
        );
        assert_ne!(
            demo.env_vars().runtime_db_url,
            main.env_vars().runtime_db_url
        );
        assert_ne!(
            demo.env_vars().migration_db_url,
            main.env_vars().migration_db_url
        );
        assert_ne!(demo.env_vars().api_key, main.env_vars().api_key);
        assert_ne!(demo.env_vars().api_secret, main.env_vars().api_secret);
        assert_ne!(demo.env_vars().relay_token, main.env_vars().relay_token);
        assert_ne!(
            demo.env_vars().kill_switch_path,
            main.env_vars().kill_switch_path
        );
        assert_ne!(
            demo.credential_digest_input("same-key"),
            main.credential_digest_input("same-key")
        );
        assert!(demo.endpoints().rest_base.contains("demo-fapi.binance.com"));
        assert!(!main.endpoints().rest_base.contains("demo-"));
        assert!(main.endpoints().private_ws_url.ends_with("/private/ws"));
        assert!(demo.endpoints().private_ws_url.ends_with("/private/ws"));
    }

    #[test]
    fn parses_exact_products_only() {
        assert_eq!(
            UsdmEnvironment::from_product("binance-usdm-demo").unwrap(),
            UsdmEnvironment::Demo
        );
        assert_eq!(
            UsdmEnvironment::from_product("binance-usdm-mainnet").unwrap(),
            UsdmEnvironment::Mainnet
        );
        assert!(UsdmEnvironment::from_product("binance-spot-testnet").is_err());
        assert!(UsdmEnvironment::from_product("mainnet").is_err());
        assert!(UsdmEnvironment::from_product("demo").is_err());
    }
}
