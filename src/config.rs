use crate::error::AppError;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ServeConfig {
    pub listen: String,
    pub storage_dir: PathBuf,
    pub data_dir: PathBuf,
    pub public_url: Option<String>,
    pub token: Option<String>,
    pub init: bool,
    pub max_upload_bytes: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientFileConfig {
    pub server: Option<String>,
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedClientConfig {
    pub server: String,
    pub token: Option<String>,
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
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let text = toml::to_string_pretty(cfg)
        .map_err(|e| AppError::Internal(format!("serialize config failed: {e}")))?;
    std::fs::write(path, text)?;
    Ok(())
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

pub fn resolve_client_config(
    cli_server: Option<String>,
    cli_token: Option<String>,
    env_server: Option<String>,
    env_token: Option<String>,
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

    Ok(ResolvedClientConfig { server, token })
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
        };
        save_client_config(&path, &cfg).unwrap();
        let loaded = load_client_config(&path).unwrap();
        assert_eq!(loaded, cfg);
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
