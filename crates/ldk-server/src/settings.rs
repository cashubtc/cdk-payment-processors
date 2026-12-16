use std::fmt;
use std::str::FromStr;

use anyhow::{bail, Context, Result};
use figment::{
    providers::{Env, Format, Serialized, Toml},
    Figment,
};
use serde::{de, Deserialize, Deserializer, Serialize};

const BACKEND_ENV_PREFIX: &str = "LDK_";
const BACKEND_CONFIG_SECTION: &str = "ldk";

/// A payment method this backend can advertise to a mint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AdvertisedMethod {
    /// Lightning BOLT11 invoices.
    Bolt11,
    /// Lightning BOLT12 offers.
    Bolt12,
}

impl AdvertisedMethod {
    /// Every method this backend is able to serve.
    pub const ALL: [AdvertisedMethod; 2] = [Self::Bolt11, Self::Bolt12];

    /// The method name as CDK spells it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bolt11 => "bolt11",
            Self::Bolt12 => "bolt12",
        }
    }
}

impl fmt::Display for AdvertisedMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AdvertisedMethod {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "bolt11" => Ok(Self::Bolt11),
            "bolt12" => Ok(Self::Bolt12),
            other => {
                bail!("unknown payment method {other:?}; supported methods are bolt11, bolt12")
            }
        }
    }
}

/// Accept either a TOML list (`["bolt11"]`) or a comma-separated string
/// (`LDK_PAYMENT_METHODS=bolt11,bolt12`), so the setting reads naturally from
/// both a config file and the environment.
fn deserialize_payment_methods<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct MethodList;

    impl<'de> de::Visitor<'de> for MethodList {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a list of payment method names, or a comma-separated string")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(split_method_list(value))
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut methods = Vec::new();
            while let Some(entry) = seq.next_element::<String>()? {
                methods.extend(split_method_list(&entry));
            }
            Ok(methods)
        }
    }

    deserializer.deserialize_any(MethodList)
}

fn split_method_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|entry| entry.trim().to_string())
        .filter(|entry| !entry.is_empty())
        .collect()
}

/// LDK Server node connection and fee configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BackendConfig {
    /// LDK Server gRPC address without scheme, e.g. "127.0.0.1:3536".
    pub address: String,
    /// Hex-encoded reusable v2 macaroon. Whitespace is trimmed on load.
    ///
    /// `admin.macaroon` works, but a scoped token is preferred. See the crate
    /// README for the permissions this processor actually calls.
    pub macaroon: String,
    /// Path to the PEM TLS certificate to pin for the LDK Server connection.
    pub tls_cert_path: String,
    /// Minimum absolute fee reserve for melt quotes, in satoshis.
    #[serde(default = "default_fee_reserve_min_sat")]
    pub fee_reserve_min_sat: u64,
    /// Relative fee reserve for melt quotes (0.01 = 1%).
    #[serde(default = "default_fee_reserve_percent")]
    pub fee_reserve_percent: f32,
    /// Maximum ListPayments pages to scan for incoming status lookups.
    #[serde(default = "default_max_payment_scan_pages")]
    pub max_payment_scan_pages: u16,

    /// Payment methods this backend advertises to the mint.
    ///
    /// A CDK mint picks its backend per `(unit, method)` pair and claims every
    /// method a backend advertises in its settings. Leaving this empty
    /// advertises everything this backend supports. Naming a subset lets it run
    /// alongside another backend that would otherwise claim the same rail — an
    /// on-chain processor offering `bolt11`, for instance — because the mint
    /// rejects a duplicate `(unit, method)` pair.
    #[serde(default, deserialize_with = "deserialize_payment_methods")]
    pub payment_methods: Vec<String>,
}

impl Default for BackendConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            macaroon: String::new(),
            tls_cert_path: String::new(),
            fee_reserve_min_sat: default_fee_reserve_min_sat(),
            fee_reserve_percent: default_fee_reserve_percent(),
            max_payment_scan_pages: default_max_payment_scan_pages(),
            payment_methods: Vec::new(),
        }
    }
}

impl BackendConfig {
    /// The methods this backend should advertise, validated.
    ///
    /// An empty configuration means "everything supported" — advertising
    /// nothing would leave the mint with no rail to register, so it is treated
    /// as unset rather than as an empty allow-list.
    pub fn advertised_methods(&self) -> Result<Vec<AdvertisedMethod>> {
        if self.payment_methods.is_empty() {
            return Ok(AdvertisedMethod::ALL.to_vec());
        }

        let mut methods = Vec::with_capacity(self.payment_methods.len());
        for name in &self.payment_methods {
            let method = name
                .parse::<AdvertisedMethod>()
                .with_context(|| format!("invalid entry in ldk.payment_methods: {name:?}"))?;
            if !methods.contains(&method) {
                methods.push(method);
            }
        }
        Ok(methods)
    }
}

fn default_fee_reserve_min_sat() -> u64 {
    2
}

fn default_fee_reserve_percent() -> f32 {
    0.01
}

fn default_max_payment_scan_pages() -> u16 {
    32
}

/// Main configuration: config.toml overlaid by environment variables.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Config {
    #[serde(default)]
    pub ldk: BackendConfig,
    /// gRPC listen address for the payment processor.
    #[serde(default = "default_address")]
    pub address: String,
    /// gRPC listen port for the payment processor.
    #[serde(default = "default_port")]
    pub port: u16,
    /// TLS for the payment processor gRPC server.
    #[serde(default)]
    pub tls_enable: bool,
    /// Explicitly allow plaintext gRPC.
    #[serde(default)]
    pub allow_insecure: bool,
    #[serde(default = "default_tls_cert_path")]
    pub tls_cert_path: String,
    #[serde(default = "default_tls_key_path")]
    pub tls_key_path: String,
    /// PEM CA certificate used to authenticate mint clients.
    #[serde(default = "default_tls_client_ca_path")]
    pub tls_client_ca_path: String,
}

fn default_address() -> String {
    "127.0.0.1".to_string()
}

fn default_port() -> u16 {
    50051
}

fn default_tls_cert_path() -> String {
    "certs/server.crt".to_string()
}

fn default_tls_key_path() -> String {
    "certs/server.key".to_string()
}

fn default_tls_client_ca_path() -> String {
    "certs/ca.pem".to_string()
}

impl Default for Config {
    fn default() -> Self {
        Self {
            ldk: BackendConfig::default(),
            address: default_address(),
            port: default_port(),
            tls_enable: false,
            allow_insecure: false,
            tls_cert_path: default_tls_cert_path(),
            tls_key_path: default_tls_key_path(),
            tls_client_ca_path: default_tls_client_ca_path(),
        }
    }
}

/// Figment path of the retired HMAC API key.
///
/// `Env::prefixed("LDK_")` lowercases `LDK_API_KEY` onto this same path, so one
/// lookup covers `config.toml` and the environment. Serde ignores the unknown
/// field, which used to hide a leftover key.
const LEGACY_API_KEY_PATH: &str = "ldk.api_key";

const LEGACY_API_KEY_ERROR: &str = "ldk.api_key is no longer accepted. Remove [ldk] api_key from config.toml and unset LDK_API_KEY, then set ldk.macaroon (or LDK_MACAROON) to the hex text of a reusable v2 macaroon. Current ldk-server does not accept the HMAC API key";

impl Config {
    /// Load from config.toml (if present) and environment variables.
    /// Environment variables override file values.
    pub fn load() -> Result<Self> {
        load_from(config_figment())
    }
}

fn load_from(figment: Figment) -> Result<Config> {
    // Check before extract. A present key must fail even when a macaroon is
    // also set, otherwise an upgraded config silently keeps the old secret.
    if figment.contains(LEGACY_API_KEY_PATH) {
        anyhow::bail!(LEGACY_API_KEY_ERROR);
    }

    let mut cfg = extract_config(figment)?;
    anyhow::ensure!(!cfg.ldk.address.is_empty(), "ldk.address is required");
    // Upstream `Macaroon::from_hex` rejects surrounding whitespace, including a
    // trailing newline from a mounted macaroon file. Trim before the empty
    // check so a whitespace-only value still reports that the macaroon is
    // required.
    cfg.ldk.macaroon = cfg.ldk.macaroon.trim().to_string();
    anyhow::ensure!(!cfg.ldk.macaroon.is_empty(), "ldk.macaroon is required");
    anyhow::ensure!(
        !cfg.ldk.tls_cert_path.is_empty(),
        "ldk.tls_cert_path is required"
    );
    // Fail at startup rather than silently advertising the wrong set.
    cfg.ldk.advertised_methods()?;
    Ok(cfg)
}

fn config_figment() -> Figment {
    let mut figment = Figment::from(Serialized::defaults(Config::default()));
    if std::path::Path::new("config.toml").is_file() {
        figment = figment.merge(Toml::file_exact("config.toml"));
    }

    figment
        .merge(Env::prefixed("SERVER_"))
        .merge(Env::prefixed("TLS_").map(|key| format!("tls_{}", key.as_str()).into()))
        .merge(Env::raw().only(&["ALLOW_INSECURE"]))
        .merge(
            Env::prefixed(BACKEND_ENV_PREFIX)
                .map(|key| format!("{BACKEND_CONFIG_SECTION}.{}", key.as_str()).into()),
        )
}

fn extract_config(figment: Figment) -> Result<Config> {
    figment.extract().context("failed to parse configuration")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_with(methods: &[&str]) -> BackendConfig {
        BackendConfig {
            payment_methods: methods.iter().map(|m| m.to_string()).collect(),
            ..BackendConfig::default()
        }
    }

    #[test]
    fn unset_payment_methods_advertise_everything() {
        assert_eq!(
            BackendConfig::default().advertised_methods().unwrap(),
            AdvertisedMethod::ALL.to_vec()
        );
    }

    #[test]
    fn a_subset_advertises_only_that_subset() {
        // Leaves bolt11 free for a backend that can only serve that rail.
        assert_eq!(
            config_with(&["bolt12"]).advertised_methods().unwrap(),
            vec![AdvertisedMethod::Bolt12]
        );
    }

    #[test]
    fn method_names_are_trimmed_and_case_insensitive() {
        assert_eq!(
            config_with(&[" BOLT11 ", "Bolt12"])
                .advertised_methods()
                .unwrap(),
            vec![AdvertisedMethod::Bolt11, AdvertisedMethod::Bolt12]
        );
    }

    #[test]
    fn duplicate_entries_are_collapsed() {
        assert_eq!(
            config_with(&["bolt11", "bolt11"])
                .advertised_methods()
                .unwrap(),
            vec![AdvertisedMethod::Bolt11]
        );
    }

    #[test]
    fn an_unknown_method_is_rejected_rather_than_ignored() {
        let err = config_with(&["onchain"])
            .advertised_methods()
            .expect_err("this backend cannot serve on-chain and must say so");
        let message = format!("{err:#}");
        assert!(message.contains("onchain"), "{message}");
        assert!(message.contains("bolt11, bolt12"), "{message}");
    }

    #[test]
    fn a_comma_separated_value_splits_and_trims() {
        assert_eq!(
            split_method_list(" bolt11 , bolt12 "),
            vec!["bolt11".to_string(), "bolt12".to_string()]
        );
        assert!(split_method_list("").is_empty());
        assert!(split_method_list(" , ").is_empty());
    }

    fn figment_from_toml(toml: &str) -> Figment {
        Figment::from(Serialized::defaults(Config::default())).merge(Toml::string(toml))
    }

    fn ldk_toml(macaroon: &str, extra: &str) -> String {
        format!(
            "\
[ldk]
address = \"127.0.0.1:3536\"
macaroon = \"{macaroon}\"
tls_cert_path = \"certs/ldk-server.crt\"
{extra}
"
        )
    }

    #[test]
    fn legacy_api_key_in_config_toml_is_rejected_even_when_macaroon_is_set() {
        let err = load_from(figment_from_toml(&ldk_toml(
            "abcd",
            "api_key = \"old-hmac\"",
        )))
        .expect_err("a leftover [ldk] api_key must not be ignored");
        assert_eq!(err.to_string(), LEGACY_API_KEY_ERROR);
    }

    #[test]
    fn a_macaroon_with_surrounding_whitespace_is_trimmed() {
        let cfg = load_from(figment_from_toml(&ldk_toml("  abcd\\n", "")))
            .expect("surrounding whitespace is not part of the token");
        assert_eq!(cfg.ldk.macaroon, "abcd");
    }

    #[test]
    fn a_whitespace_only_macaroon_is_required() {
        let err = load_from(figment_from_toml(&ldk_toml("   \\n\\t  ", "")))
            .expect_err("whitespace is not a macaroon");
        assert_eq!(err.to_string(), "ldk.macaroon is required");
    }

    /// Serializes the env-touching tests in this module. Figment's `Jail` needs
    /// the `test` feature, which this crate does not enable.
    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Removes the named variables when dropped, including on assertion failure.
    struct EnvVars {
        keys: Vec<&'static str>,
    }

    impl EnvVars {
        fn set(pairs: &[(&'static str, &str)]) -> Self {
            for (key, value) in pairs {
                std::env::set_var(key, value);
            }
            Self {
                keys: pairs.iter().map(|(key, _)| *key).collect(),
            }
        }
    }

    impl Drop for EnvVars {
        fn drop(&mut self) {
            for key in &self.keys {
                std::env::remove_var(key);
            }
        }
    }

    #[test]
    fn the_environment_variable_reaches_the_ldk_config() {
        // Proves the whole path: LDK_PAYMENT_METHODS -> figment -> BackendConfig.
        // figment's `parse-value` feature may hand the deserializer a string or
        // an already-split sequence; both are accepted.
        let _guard = env_lock();
        let _env = EnvVars::set(&[("LDK_PAYMENT_METHODS", "bolt12")]);
        let config = extract_config(config_figment())
            .expect("config with LDK_PAYMENT_METHODS set should parse");
        assert_eq!(
            config.ldk.advertised_methods().unwrap(),
            vec![AdvertisedMethod::Bolt12]
        );
    }

    #[test]
    fn ldk_api_key_env_is_rejected_even_when_macaroon_is_also_set() {
        // `LDK_API_KEY` is mapped to `ldk.api_key` by the same provider as the
        // other `LDK_*` variables. A macaroon must not hide that leftover key.
        let _guard = env_lock();
        let _env = EnvVars::set(&[
            ("LDK_ADDRESS", "127.0.0.1:3536"),
            ("LDK_MACAROON", "abcd"),
            ("LDK_TLS_CERT_PATH", "certs/ldk-server.crt"),
            ("LDK_API_KEY", "old-hmac"),
        ]);
        let err = load_from(config_figment()).expect_err("LDK_API_KEY must fail closed");
        assert_eq!(err.to_string(), LEGACY_API_KEY_ERROR);
    }
}
