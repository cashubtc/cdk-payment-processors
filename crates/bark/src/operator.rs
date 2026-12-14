//! Operator access to the mint's Bark wallet: periodic maintenance and an
//! optional barkd-compatible REST API.
//!
//! Both act on the same `bark::Wallet` the payment processor uses, so there is
//! one wallet, one database and one writer process. Running a separate barkd
//! against the processor's data directory would put two processes on one
//! wallet.

use std::fs;
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bark_rest::auth::AuthToken;
use bark_rest::{RestServer, ServerState};
use tokio_util::sync::CancellationToken;

use crate::settings::BackendConfig;

/// File, inside the data directory, holding the generated REST auth token.
pub const REST_TOKEN_FILE: &str = "rest_auth_token";

/// Run wallet maintenance every `interval` until `shutdown` fires.
///
/// Maintenance syncs the wallet, progresses pending rounds and schedules a
/// delegated refresh for VTXOs close to expiry. Failures are logged and retried
/// on the next tick; they never stop the processor.
pub fn spawn_maintenance(
    wallet: bark::Wallet,
    interval: Duration,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tracing::info!(
            interval_secs = interval.as_secs(),
            "wallet maintenance enabled"
        );
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(interval) => {}
            }
            if let Err(error) = wallet.maintenance_delegated().await {
                tracing::warn!("wallet maintenance failed: {error:#}");
            }
        }
    })
}

/// Load the REST auth token from config, or from the data directory, or
/// generate and persist a new one.
pub fn load_or_create_token(cfg: &BackendConfig) -> Result<(AuthToken, Option<PathBuf>)> {
    if let Some(encoded) = cfg
        .rest_auth_token
        .as_deref()
        .filter(|t| !t.trim().is_empty())
    {
        let token = AuthToken::decode(encoded).context("invalid BARK_REST_AUTH_TOKEN")?;
        return Ok((token, None));
    }

    let path = Path::new(&cfg.data_dir).join(REST_TOKEN_FILE);
    if path.is_file() {
        let encoded = fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let token = AuthToken::decode(&encoded)
            .with_context(|| format!("invalid auth token in {}", path.display()))?;
        return Ok((token, Some(path)));
    }

    let mut secret = [0u8; 32];
    getrandom::getrandom(&mut secret).context("failed to generate REST auth token")?;
    let token = AuthToken::new(secret);
    fs::create_dir_all(&cfg.data_dir)
        .with_context(|| format!("failed to create {}", cfg.data_dir))?;
    write_private(&path, token.encode().as_bytes())?;
    Ok((token, Some(path)))
}

#[cfg(unix)]
fn write_private(path: &Path, contents: &[u8]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("failed to create {}", path.display()))?;
    file.write_all(contents)?;
    Ok(())
}

#[cfg(not(unix))]
fn write_private(path: &Path, contents: &[u8]) -> Result<()> {
    fs::write(path, contents).with_context(|| format!("failed to write {}", path.display()))
}

/// Start the barkd REST API on the processor's wallet.
///
/// No wallet create, delete or mnemonic hooks are installed, so those
/// endpoints refuse: the API can operate the mint's wallet but cannot replace,
/// wipe or reveal it.
pub async fn start_rest(
    cfg: &BackendConfig,
    wallet: bark::Wallet,
    shutdown: CancellationToken,
) -> Result<RestServer> {
    let host: IpAddr = cfg
        .rest_address
        .parse()
        .with_context(|| format!("invalid BARK_REST_ADDRESS `{}`", cfg.rest_address))?;
    let (token, token_path) = load_or_create_token(cfg)?;

    let rest_cfg = bark_rest::config::Config {
        host,
        port: cfg.rest_port,
        allowed_origins: cfg.rest_allowed_origins.clone(),
    };
    let state = Arc::new(
        ServerState::builder()
            .wallet(wallet)
            .auth_token(token)
            .build(shutdown.clone()),
    );
    let server = RestServer::start(&rest_cfg, state, shutdown).await?;

    if !host.is_loopback() {
        tracing::warn!(
            bind_address = %rest_cfg.socket_addr(),
            "Bark REST API is bound to a non-loopback address; it can move the mint's funds"
        );
    }
    match token_path {
        Some(path) => tracing::info!(
            "Bark REST API on http://{} (bearer token in {})",
            rest_cfg.socket_addr(),
            path.display()
        ),
        None => tracing::info!(
            "Bark REST API on http://{} (bearer token from BARK_REST_AUTH_TOKEN)",
            rest_cfg.socket_addr()
        ),
    }
    Ok(server)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_in(dir: &Path) -> BackendConfig {
        BackendConfig {
            data_dir: dir.to_string_lossy().into_owned(),
            ..BackendConfig::default()
        }
    }

    #[test]
    fn a_generated_token_is_persisted_and_reused() {
        let dir = std::env::temp_dir().join(format!("bark-rest-token-{}", uuid::Uuid::new_v4()));
        let cfg = config_in(&dir);

        let (first, path) = load_or_create_token(&cfg).unwrap();
        let path = path.expect("a generated token is stored on disk");
        assert!(path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "the token file must be private");
        }

        let (second, _) = load_or_create_token(&cfg).unwrap();
        assert!(first == second, "a restart must keep the same token");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_configured_token_wins_and_is_not_written() {
        let dir = std::env::temp_dir().join(format!("bark-rest-token-{}", uuid::Uuid::new_v4()));
        let encoded = AuthToken::new([7u8; 32]).encode();
        let cfg = BackendConfig {
            rest_auth_token: Some(encoded.clone()),
            ..config_in(&dir)
        };

        let (token, path) = load_or_create_token(&cfg).unwrap();
        assert_eq!(token.encode(), encoded);
        assert!(path.is_none());
        assert!(!dir.join(REST_TOKEN_FILE).exists());
    }

    #[test]
    fn a_malformed_configured_token_is_rejected() {
        let cfg = BackendConfig {
            rest_auth_token: Some("not-a-token".to_string()),
            ..BackendConfig::default()
        };
        assert!(load_or_create_token(&cfg).is_err());
    }
}
