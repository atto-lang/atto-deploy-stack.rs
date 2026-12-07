use std::{net::SocketAddr, path::PathBuf, time::Duration};

use anyhow::{Context, bail};
use url::Url;
use uuid::Uuid;

use crate::{ledger::OperationLedger, runtime::{RuntimeRegistry, RuntimeTarget}};

#[derive(Debug)]
pub struct Config {
    pub bind_addr: SocketAddr,
    pub operator_token: String,
    pub runtime_registry: RuntimeRegistry,
    pub request_timeout: Duration,
    pub operation_ledger: OperationLedger,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let bind_addr: SocketAddr = std::env::var("ATTO_CONTROL_BIND")
            .unwrap_or_else(|_| "127.0.0.1:7331".to_owned())
            .parse()
            .context("ATTO_CONTROL_BIND must be a socket address")?;

        if !bind_addr.ip().is_loopback()
            && !matches!(
                std::env::var("ATTO_CONTROL_ALLOW_REMOTE").as_deref(),
                Ok("true")
            )
        {
            bail!(
                "remote bind refused: set ATTO_CONTROL_ALLOW_REMOTE=true and terminate TLS in a trusted proxy"
            );
        }

        let operator_token =
            std::env::var("ATTO_CONTROL_TOKEN").context("ATTO_CONTROL_TOKEN is required")?;
        if operator_token.len() < 32 {
            bail!("ATTO_CONTROL_TOKEN must contain at least 32 bytes");
        }

        let runtime_token = std::env::var("ATTO_RUNTIME_TOKEN").context(
            "ATTO_RUNTIME_TOKEN is required (use a separate credential from the operator token)",
        )?;
        if runtime_token.len() < 32 {
            bail!("ATTO_RUNTIME_TOKEN must contain at least 32 bytes");
        }
        if operator_token == runtime_token {
            bail!("ATTO_CONTROL_TOKEN and ATTO_RUNTIME_TOKEN must be different credentials");
        }

        let mut registry = RuntimeRegistry::default();
        if let Ok(raw) = std::env::var("ATTO_RUNTIME_ENDPOINTS") {
            let entries: Vec<_> = raw
                .split(',')
                .map(str::trim)
                .filter(|entry| !entry.is_empty())
                .collect();
            if entries.len() > 128 {
                bail!("ATTO_RUNTIME_ENDPOINTS supports at most 128 runtime processes");
            }
            for entry in entries {
                let (id, endpoint) = entry
                    .split_once('=')
                    .context("runtime entries must use process-uuid=https://host:port/")?;
                let id = Uuid::parse_str(id.trim())
                    .context("invalid process UUID in ATTO_RUNTIME_ENDPOINTS")?;
                let endpoint =
                    Url::parse(endpoint.trim()).context("invalid runtime endpoint URL")?;
                validate_runtime_url(&endpoint)?;
                registry
                    .insert(RuntimeTarget::new(id, endpoint, runtime_token.clone()))
                    .context("register runtime process endpoint")?;
            }
        }

        let ledger_path = PathBuf::from(std::env::var("ATTO_CONTROL_LEDGER_PATH")
            .unwrap_or_else(|_| "./var/atto-control.sqlite3".to_owned()));
        if let Some(parent) = ledger_path.parent().filter(|path| !path.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).context("create operation ledger directory")?;
        }
        let operation_ledger = OperationLedger::open(&ledger_path)
            .context("initialize durable operation ledger")?;

        Ok(Self {
            bind_addr,
            operator_token,
            runtime_registry: registry,
            request_timeout: Duration::from_secs(3),
            operation_ledger,
        })
    }
}

fn validate_runtime_url(url: &Url) -> anyhow::Result<()> {
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("runtime URL must not contain credentials, query parameters, or fragments");
    }
    let loopback = url.host_str().is_some_and(|host| {
        host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        bail!("runtime endpoints must use HTTPS unless they are loopback HTTP endpoints");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_plain_http_for_non_loopback_hosts() {
        let url = Url::parse("http://runtime.internal:7444/").unwrap();
        assert!(validate_runtime_url(&url).is_err());
    }

    #[test]
    fn permits_loopback_http_for_local_development() {
        let url = Url::parse("http://127.0.0.1:7444/").unwrap();
        assert!(validate_runtime_url(&url).is_ok());
    }

    #[test]
    fn rejects_credentials_in_endpoint_url() {
        let url = Url::parse("https://operator:secret@runtime.example/").unwrap();
        assert!(validate_runtime_url(&url).is_err());
    }
}
