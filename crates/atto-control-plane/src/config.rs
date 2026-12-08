use std::{
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

use anyhow::{Context, bail};
use url::Url;
use uuid::Uuid;

use crate::{
    ledger::OperationLedger,
    runtime::{RuntimeRegistry, RuntimeTarget},
};

pub struct Config {
    pub bind_addr: SocketAddr,
    pub operator_token: String,
    pub runtime_registry: RuntimeRegistry,
    pub request_timeout: Duration,
    pub operation_ledger: OperationLedger,
}

fn reject_symlink_path_components(path: &Path) -> anyhow::Result<()> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolve operation ledger directory")?
            .join(path)
    };
    let mut current = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::Prefix(prefix) => current.push(prefix.as_os_str()),
            Component::RootDir => current.push(component.as_os_str()),
            Component::CurDir => continue,
            Component::ParentDir => current.push(".."),
            Component::Normal(part) => current.push(part),
        }
        match std::fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                bail!("operation ledger path contains a symbolic-link component");
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("inspect operation ledger path component"),
        }
    }
    Ok(())
}

fn ensure_private_ledger_directory(ledger_path: &Path) -> anyhow::Result<()> {
    let parent = ledger_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    // Check every existing path component, not only the final parent.
    // The database itself is also opened with O_NOFOLLOW by the ledger module.
    reject_symlink_path_components(parent)?;

    #[cfg(unix)]
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(parent)
            .context("create private operation ledger directory")?;

        let metadata =
            std::fs::symlink_metadata(parent).context("inspect operation ledger directory")?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            bail!("operation ledger parent must be a real directory");
        }
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            bail!(
                "operation ledger directory permissions must be owner-only (0700); current mode is {mode:04o}"
            );
        }
    }

    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(parent).context("create operation ledger directory")?;
        let metadata =
            std::fs::symlink_metadata(parent).context("inspect operation ledger directory")?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            bail!("operation ledger parent must be a real directory");
        }
    }

    Ok(())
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

        let ledger_path = PathBuf::from(
            std::env::var("ATTO_CONTROL_LEDGER_PATH")
                .unwrap_or_else(|_| "./var/atto-control.sqlite3".to_owned()),
        );
        ensure_private_ledger_directory(&ledger_path)?;
        let operation_ledger =
            OperationLedger::open(&ledger_path).context("initialize durable operation ledger")?;

        Ok(Self {
            bind_addr,
            operator_token,
            runtime_registry: registry,
            request_timeout: Duration::from_secs(3),
            operation_ledger,
        })
    }
}

pub(crate) fn validate_runtime_url(url: &Url) -> anyhow::Result<()> {
    if url.host().is_none() {
        bail!("runtime URL must contain a host");
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("runtime URL must not contain credentials, query parameters, or fragments");
    }
    let loopback = match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        None => false,
    };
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
    fn permits_ipv6_loopback_but_rejects_non_loopback_ipv6() {
        assert!(validate_runtime_url(&Url::parse("http://[::1]:7444/").unwrap()).is_ok());
        assert!(validate_runtime_url(&Url::parse("http://[2001:db8::1]/").unwrap()).is_err());
    }

    #[test]
    fn rejects_credentials_in_endpoint_url() {
        let url = Url::parse("https://operator:secret@runtime.example/").unwrap();
        assert!(validate_runtime_url(&url).is_err());
    }
}

#[cfg(test)]
mod ledger_directory_tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn private_ledger_directory_is_created_owner_only() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("private").join("ledger.sqlite3");
        ensure_private_ledger_directory(&path).unwrap();
        let mode = std::fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn permissive_existing_ledger_directory_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("permissive");
        std::fs::create_dir(&parent).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = parent.join("ledger.sqlite3");
        assert!(ensure_private_ledger_directory(&path).is_err());
        // Fail closed; do not silently chmod an operator-owned directory.
        assert_eq!(
            std::fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_ledger_directory_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let link = temp.path().join("link");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(ensure_private_ledger_directory(&link.join("ledger.sqlite3")).is_err());
    }
    #[cfg(unix)]
    #[test]
    fn symlinked_ancestor_of_ledger_directory_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let link = temp.path().join("link");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let nested = link.join("nested").join("ledger.sqlite3");
        assert!(ensure_private_ledger_directory(&nested).is_err());
    }
}
