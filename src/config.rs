use crate::error::AppError;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub const DEFAULT_MAX_STAGING_BYTES: u64 = 8 * 1024 * 1024 * 1024; // 8 GiB
pub const DEFAULT_MIN_FREE_DISK_BYTES: u64 = 256 * 1024 * 1024; // 256 MiB
pub const DEFAULT_MAX_CONCURRENT_UPLOADS: usize = 8;
pub const DEFAULT_MAX_CONCURRENT_DOWNLOADS: usize = 64;
pub const DEFAULT_FUSE_TIMEOUT_SECS: u64 = 60;
pub const DEFAULT_FUSE_WORKERS: usize = 24;
pub const DEFAULT_MAX_CONNECTIONS: usize = 512;

#[derive(Debug, Clone)]
pub struct ServeConfig {
    pub listen: String,
    pub storage_dir: PathBuf,
    pub data_dir: PathBuf,
    pub public_url: Option<String>,
    pub token: Option<String>,
    pub init: bool,
    pub allow_root_device: bool,
    pub max_upload_bytes: Option<u64>,
    pub max_staging_bytes: Option<u64>,
    pub min_free_disk_bytes: u64,
    pub max_concurrent_uploads: usize,
    pub max_concurrent_downloads: usize,
    pub fuse_timeout_secs: u64,
    pub fuse_workers: usize,
    pub max_connections: usize,
    pub cors_origins: Vec<String>,
    pub trust_proxy_headers: bool,
}

impl ServeConfig {
    pub fn default_for_paths(storage_dir: PathBuf, data_dir: PathBuf) -> Self {
        Self {
            listen: "127.0.0.1:0".into(),
            storage_dir,
            data_dir,
            public_url: None,
            token: None,
            init: false,
            allow_root_device: true,
            max_upload_bytes: None,
            max_staging_bytes: Some(DEFAULT_MAX_STAGING_BYTES),
            min_free_disk_bytes: 0,
            max_concurrent_uploads: DEFAULT_MAX_CONCURRENT_UPLOADS,
            max_concurrent_downloads: DEFAULT_MAX_CONCURRENT_DOWNLOADS,
            fuse_timeout_secs: DEFAULT_FUSE_TIMEOUT_SECS,
            fuse_workers: DEFAULT_FUSE_WORKERS,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            cors_origins: Vec::new(),
            trust_proxy_headers: false,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientFileConfig {
    pub server: Option<String>,
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedClientConfig {
    pub server: String,
    pub token: Option<String>,
    pub ca_cert: Option<PathBuf>,
}

pub fn default_client_config_path() -> Result<PathBuf, AppError> {
    let base = dirs::config_dir()
        .ok_or_else(|| AppError::Internal("unable to resolve user config directory".into()))?;
    Ok(base.join("bdstore").join("config.toml"))
}

pub fn load_client_config(path: &Path) -> Result<ClientFileConfig, AppError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ClientFileConfig::default());
        }
        Err(err) => return Err(err.into()),
    };
    toml::from_str(&text)
        .map_err(|e| AppError::BadRequest(format!("invalid config file {}: {e}", path.display())))
}

pub fn save_client_config(path: &Path, cfg: &ClientFileConfig) -> Result<(), AppError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let created_parent = !parent.exists();
    std::fs::create_dir_all(parent)?;
    #[cfg(unix)]
    if created_parent || parent.file_name().is_some_and(|n| n == "bdstore") {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    let _ = created_parent;

    let text = toml::to_string_pretty(cfg)
        .map_err(|e| AppError::Internal(format!("serialize config failed: {e}")))?;

    let tmp_path = parent.join(format!(".config.toml.tmp-{}", Uuid::new_v4()));
    let write_res: std::io::Result<()> = (|| {
        #[cfg(unix)]
        let mut file = {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?
        };
        #[cfg(not(unix))]
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;

        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
        }
        rename_with_windows_retry(&tmp_path, path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    Ok(())
}

fn rename_with_windows_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        let mut last_err = None;
        for delay_ms in [0u64, 15, 60, 200] {
            if delay_ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            }
            match std::fs::rename(from, to) {
                Ok(()) => return Ok(()),
                Err(e)
                    if e.kind() == std::io::ErrorKind::PermissionDenied
                        || matches!(e.raw_os_error(), Some(5 | 32 | 33)) =>
                {
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| std::io::Error::other("rename failed")))
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(from, to)
    }
}

fn clean_server(value: Option<String>) -> Option<String> {
    value
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
}

fn clean_token(value: Option<String>) -> Option<String> {
    value
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn clean_path(value: Option<PathBuf>) -> Option<PathBuf> {
    value.filter(|p| !p.as_os_str().is_empty())
}

pub fn resolve_client_config(
    cli_server: Option<String>,
    cli_token: Option<String>,
    env_server: Option<String>,
    env_token: Option<String>,
    file_cfg: &ClientFileConfig,
) -> Result<ResolvedClientConfig, AppError> {
    resolve_client_config_with_ca(cli_server, cli_token, None, env_server, env_token, None, file_cfg)
}

pub fn resolve_client_config_with_ca(
    cli_server: Option<String>,
    cli_token: Option<String>,
    cli_ca_cert: Option<PathBuf>,
    env_server: Option<String>,
    env_token: Option<String>,
    env_ca_cert: Option<PathBuf>,
    file_cfg: &ClientFileConfig,
) -> Result<ResolvedClientConfig, AppError> {
    let server = clean_server(cli_server)
        .or_else(|| clean_server(env_server))
        .or_else(|| clean_server(file_cfg.server.clone()))
        .ok_or_else(|| {
            AppError::BadRequest(
                "server URL not configured; pass --server, set BDSTORE_URL, or run `bdstore config --server <url>`".into(),
            )
        })?;

    let token = clean_token(cli_token)
        .or_else(|| clean_token(env_token))
        .or_else(|| clean_token(file_cfg.token.clone()));

    let ca_cert = clean_path(cli_ca_cert)
        .or_else(|| clean_path(env_ca_cert))
        .or_else(|| clean_path(file_cfg.ca_cert.clone()));

    Ok(ResolvedClientConfig {
        server,
        token,
        ca_cert,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn saves_and_loads_toml_config() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("bdstore").join("config.toml");
        let cfg = ClientFileConfig {
            server: Some("http://alpine:8080".into()),
            token: Some("secret123".into()),
            ca_cert: Some(PathBuf::from("/etc/ssl/custom-ca.pem")),
        };
        save_client_config(&path, &cfg).unwrap();
        let loaded = load_client_config(&path).unwrap();
        assert_eq!(loaded, cfg);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn loads_default_when_file_missing() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("nonexistent").join("config.toml");
        let loaded = load_client_config(&path).unwrap();
        assert_eq!(loaded, ClientFileConfig::default());
    }

    #[test]
    fn errors_on_invalid_toml() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "server = [invalid toml").unwrap();
        let err = load_client_config(&path).unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));
    }

    #[test]
    fn precedence_cli_over_env_over_file() {
        let file = ClientFileConfig {
            server: Some("http://file:8080/".into()),
            token: Some("file-tok".into()),
            ca_cert: None,
        };

        // CLI overrides env and file; env overrides file for token
        let r1 = resolve_client_config(
            Some("  http://cli:8080///  ".into()),
            None,
            Some("http://env:8080".into()),
            Some("env-tok".into()),
            &file,
        )
        .unwrap();
        assert_eq!(r1.server, "http://cli:8080");
        assert_eq!(r1.token.as_deref(), Some("env-tok"));

        // CLI token overrides env and file; whitespace-only CLI server falls back to env
        let r2 = resolve_client_config(
            Some("   ".into()),
            Some("cli-tok".into()),
            Some("http://env:8080/".into()),
            Some("env-tok".into()),
            &file,
        )
        .unwrap();
        assert_eq!(r2.server, "http://env:8080");
        assert_eq!(r2.token.as_deref(), Some("cli-tok"));

        // Empty/unset CLI and env fall back to file
        let r3 = resolve_client_config(
            None,
            Some("".into()),
            Some("  ".into()),
            Some("   ".into()),
            &file,
        )
        .unwrap();
        assert_eq!(r3.server, "http://file:8080");
        assert_eq!(r3.token.as_deref(), Some("file-tok"));
    }

    #[test]
    fn errors_when_no_server_configured() {
        let err = resolve_client_config(
            Some("   ".into()),
            None,
            Some("".into()),
            None,
            &ClientFileConfig::default(),
        )
        .unwrap_err();
        match err {
            AppError::BadRequest(msg) => {
                assert!(msg.contains("--server"));
                assert!(msg.contains("BDSTORE_URL"));
                assert!(msg.contains("bdstore config --server <url>"));
            }
            other => panic!("expected BadRequest, got {other:?}"),
        }
    }
}
