use bdstore::client::{copy_to_clipboard, BdStoreClient};
use bdstore::config::{
    default_client_config_path, load_client_config, resolve_client_config_with_ca,
    save_client_config, ClientFileConfig, ServeConfig, DEFAULT_FUSE_TIMEOUT_SECS,
    DEFAULT_FUSE_WORKERS, DEFAULT_MAX_CONCURRENT_DOWNLOADS, DEFAULT_MAX_CONCURRENT_UPLOADS,
    DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_STAGING_BYTES, DEFAULT_MIN_FREE_DISK_BYTES,
};
use bdstore::error::AppError;
use bdstore::server::{
    build_router, init_app_state, serve_with_limits_and_proxy, HTTP_HEADER_READ_TIMEOUT,
    HTTP_WRITE_STALL_TIMEOUT,
};
use chrono::DateTime;
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(20);
const MOUNT_WATCH_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OptionalU64(Option<u64>);

fn parse_optional_u64(raw: &str) -> Result<OptionalU64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(OptionalU64(None));
    }
    trimmed
        .parse::<u64>()
        .map(|v| OptionalU64(Some(v)))
        .map_err(|e| format!("invalid integer '{raw}': {e}"))
}

fn parse_u64_or_default<const DEFAULT: u64>(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT);
    }
    trimmed
        .parse::<u64>()
        .map_err(|e| format!("invalid integer '{raw}': {e}"))
}

fn parse_usize_or_default<const DEFAULT: usize>(raw: &str) -> Result<usize, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT);
    }
    trimmed
        .parse::<usize>()
        .map_err(|e| format!("invalid integer '{raw}': {e}"))
}

fn parse_bool_or_false(raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "0" | "false" | "no" | "off" => Ok(false),
        "1" | "true" | "yes" | "on" => Ok(true),
        _ => Err(format!("invalid boolean '{raw}'")),
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "bdstore",
    version,
    about = "Content-addressed permanent file database over CloudDrive2 / Baidu Netdisk"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Args, Clone, Default)]
struct ClientArgs {
    /// Override server URL (env: BDSTORE_URL)
    #[arg(long, value_name = "URL")]
    server: Option<String>,

    /// Override API bearer token (env: BDSTORE_TOKEN)
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,

    /// Optional PEM root CA certificate for custom/self-signed HTTPS (env: BDSTORE_CA_CERT)
    #[arg(long, value_name = "PATH")]
    ca_cert: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the HTTP file server
    Serve {
        /// Address to bind the HTTP server
        #[arg(long, default_value = "0.0.0.0:8080", env = "BDSTORE_LISTEN")]
        listen: String,

        /// CloudDrive2 / Baidu Netdisk mount directory for content-addressed blobs
        #[arg(long, env = "BDSTORE_STORAGE_DIR")]
        storage_dir: PathBuf,

        /// Local directory for SQLite index and upload staging
        #[arg(long, default_value = "./bdstore-data", env = "BDSTORE_DATA_DIR")]
        data_dir: PathBuf,

        /// Public base URL used in generated file links
        #[arg(long, env = "BDSTORE_PUBLIC_URL")]
        public_url: Option<String>,

        /// Optional bearer token protecting /api/* routes
        #[arg(long, env = "BDSTORE_TOKEN")]
        token: Option<String>,

        /// Initialize the storage format marker in --storage-dir
        #[arg(long)]
        init: bool,

        /// Allow --init and runtime serving even when --storage-dir is on a local Linux filesystem (unsafe for FUSE mounts)
        #[arg(
            long,
            alias = "allow-local-fs",
            default_value_t = false,
            num_args = 0..=1,
            default_missing_value = "true",
            env = "BDSTORE_ALLOW_LOCAL_FS",
            value_parser = parse_bool_or_false
        )]
        allow_root_device: bool,

        /// Optional maximum single-file upload size in bytes
        #[arg(long, env = "BDSTORE_MAX_UPLOAD_BYTES", value_parser = parse_optional_u64)]
        max_upload_bytes: Option<OptionalU64>,

        /// Maximum total local staging disk bytes across all concurrent uploads (0 = unlimited)
        #[arg(
            long,
            default_value_t = DEFAULT_MAX_STAGING_BYTES,
            env = "BDSTORE_MAX_STAGING_BYTES",
            value_parser = parse_u64_or_default::<DEFAULT_MAX_STAGING_BYTES>
        )]
        max_staging_bytes: u64,

        /// Minimum free bytes reserved on the local --data-dir filesystem before rejecting uploads (0 = disabled)
        #[arg(
            long,
            default_value_t = DEFAULT_MIN_FREE_DISK_BYTES,
            env = "BDSTORE_MIN_FREE_DISK_BYTES",
            value_parser = parse_u64_or_default::<DEFAULT_MIN_FREE_DISK_BYTES>
        )]
        min_free_disk_bytes: u64,

        /// Maximum concurrent upload handlers
        #[arg(
            long,
            default_value_t = DEFAULT_MAX_CONCURRENT_UPLOADS,
            env = "BDSTORE_MAX_CONCURRENT_UPLOADS",
            value_parser = parse_usize_or_default::<DEFAULT_MAX_CONCURRENT_UPLOADS>
        )]
        max_concurrent_uploads: usize,

        /// Maximum concurrent file download streams
        #[arg(
            long,
            default_value_t = DEFAULT_MAX_CONCURRENT_DOWNLOADS,
            env = "BDSTORE_MAX_CONCURRENT_DOWNLOADS",
            value_parser = parse_usize_or_default::<DEFAULT_MAX_CONCURRENT_DOWNLOADS>
        )]
        max_concurrent_downloads: usize,

        /// Per-operation / stall timeout in seconds for FUSE storage I/O
        #[arg(
            long,
            default_value_t = DEFAULT_FUSE_TIMEOUT_SECS,
            env = "BDSTORE_FUSE_TIMEOUT_SECS",
            value_parser = parse_u64_or_default::<DEFAULT_FUSE_TIMEOUT_SECS>
        )]
        fuse_timeout_secs: u64,

        /// Dedicated OS worker threads for FUSE storage I/O
        #[arg(
            long,
            default_value_t = DEFAULT_FUSE_WORKERS,
            env = "BDSTORE_FUSE_WORKERS",
            value_parser = parse_usize_or_default::<DEFAULT_FUSE_WORKERS>
        )]
        fuse_workers: usize,

        /// Maximum concurrent TCP connections accepted by the HTTP server
        #[arg(
            long,
            default_value_t = DEFAULT_MAX_CONNECTIONS,
            env = "BDSTORE_MAX_CONNECTIONS",
            value_parser = parse_usize_or_default::<DEFAULT_MAX_CONNECTIONS>
        )]
        max_connections: usize,

        /// Allowed CORS origins (comma-separated, e.g. https://app.example.com or *; default: same-origin only)
        #[arg(long = "cors-origin", value_delimiter = ',', env = "BDSTORE_CORS_ORIGINS")]
        cors_origins: Vec<String>,

        /// Trust X-Real-IP / X-Forwarded-For from loopback or private reverse proxies for rate limiting
        #[arg(
            long,
            default_value_t = false,
            num_args = 0..=1,
            default_missing_value = "true",
            env = "BDSTORE_TRUST_PROXY_HEADERS",
            value_parser = parse_bool_or_false
        )]
        trust_proxy_headers: bool,
    },

    /// View or update saved local CLI configuration
    Config {
        /// Save default server URL
        #[arg(long, value_name = "URL")]
        server: Option<String>,

        /// Save default API bearer token
        #[arg(long, value_name = "TOKEN")]
        token: Option<String>,

        /// Clear the saved API bearer token
        #[arg(long, conflicts_with = "token")]
        clear_token: bool,

        /// Save default custom PEM root CA certificate path
        #[arg(long, value_name = "PATH")]
        ca_cert: Option<PathBuf>,

        /// Clear the saved custom CA certificate path
        #[arg(long, conflicts_with = "ca_cert")]
        clear_ca_cert: bool,

        /// Display current saved configuration
        #[arg(long)]
        show: bool,
    },

    /// Upload a local file and print its permanent URL to stdout
    Put {
        /// Local file path to upload
        file: PathBuf,

        /// Override the stored filename
        #[arg(long, value_name = "FILENAME")]
        name: Option<String>,

        /// Copy the resulting URL to the system clipboard
        #[arg(long)]
        copy: bool,

        /// Output the short /f/<hash> URL instead of /f/<hash>/<filename>
        #[arg(long)]
        short: bool,

        #[command(flatten)]
        client: ClientArgs,
    },

    /// Download a file by SHA-256 hash or /f/<hash> URL
    Get {
        /// 64-char SHA-256 hash or /f/<hash> URL
        hash_or_url: String,

        /// Destination file path (defaults to sanitized server filename)
        #[arg(short = 'o', long, value_name = "PATH")]
        output: Option<PathBuf>,

        /// Overwrite the destination file if it already exists
        #[arg(short = 'f', long)]
        force: bool,

        #[command(flatten)]
        client: ClientArgs,
    },

    /// List stored files
    Ls {
        /// Optional filename or hash substring filter
        query: Option<String>,

        /// Maximum number of items to return
        #[arg(long, default_value_t = 50, value_name = "N")]
        limit: u32,

        /// Number of items to skip
        #[arg(long, default_value_t = 0, value_name = "N")]
        offset: u32,

        #[command(flatten)]
        client: ClientArgs,
    },

    /// Delete a stored file by SHA-256 hash or /f/<hash> URL
    Rm {
        /// 64-char SHA-256 hash or /f/<hash> URL
        hash_or_url: String,

        #[command(flatten)]
        client: ClientArgs,
    },

    /// Trigger a background reindex from storage metadata
    Reindex {
        #[command(flatten)]
        client: ClientArgs,
    },
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut size = bytes as f64;
    let mut unit = 0usize;
    while size >= 1024.0 && unit + 1 < UNITS.len() {
        size /= 1024.0;
        unit += 1;
    }
    format!("{size:.1} {}", UNITS[unit])
}

fn format_timestamp(raw: &str) -> String {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|_| raw.to_string())
}

fn build_client(args: ClientArgs) -> Result<BdStoreClient, AppError> {
    let file_cfg = match default_client_config_path() {
        Ok(cfg_path) => load_client_config(&cfg_path)?,
        Err(_) => ClientFileConfig::default(),
    };
    let env_server = std::env::var("BDSTORE_URL").ok();
    let env_token = std::env::var("BDSTORE_TOKEN").ok();
    let env_ca_cert = std::env::var_os("BDSTORE_CA_CERT").map(PathBuf::from);
    let resolved = resolve_client_config_with_ca(
        args.server,
        args.token,
        args.ca_cert,
        env_server,
        env_token,
        env_ca_cert,
        &file_cfg,
    )?;
    BdStoreClient::new(resolved)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(windows)]
    let terminate = async {
        let ctrl_close = async {
            match tokio::signal::windows::ctrl_close() {
                Ok(mut sig) => {
                    let _ = sig.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        let ctrl_shutdown = async {
            match tokio::signal::windows::ctrl_shutdown() {
                Ok(mut sig) => {
                    let _ = sig.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            _ = ctrl_close => {}
            _ = ctrl_shutdown => {}
        }
    };

    #[cfg(not(any(unix, windows)))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    info!("shutdown signal received, draining active connections");
}

async fn run() -> Result<(), AppError> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Serve {
            listen,
            storage_dir,
            data_dir,
            public_url,
            token,
            init,
            allow_root_device,
            max_upload_bytes,
            max_staging_bytes,
            min_free_disk_bytes,
            max_concurrent_uploads,
            max_concurrent_downloads,
            fuse_timeout_secs,
            fuse_workers,
            max_connections,
            cors_origins,
            trust_proxy_headers,
        } => {
            let filter = EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("bdstore=info,tower_http=warn"));
            tracing_subscriber::fmt().with_env_filter(filter).init();

            let cfg = ServeConfig {
                listen: listen.clone(),
                storage_dir,
                data_dir,
                public_url,
                token,
                init,
                allow_root_device,
                max_upload_bytes: max_upload_bytes.and_then(|v| v.0),
                max_staging_bytes: (max_staging_bytes > 0).then_some(max_staging_bytes),
                min_free_disk_bytes,
                max_concurrent_uploads,
                max_concurrent_downloads,
                fuse_timeout_secs,
                fuse_workers,
                max_connections: max_connections.max(16),
                cors_origins,
                trust_proxy_headers,
            };

            let state = init_app_state(&cfg).await?;
            let listener = TcpListener::bind(&cfg.listen).await?;
            let local_addr = listener.local_addr()?;
            info!(
                %local_addr,
                max_connections = cfg.max_connections,
                fuse_workers = cfg.fuse_workers,
                "bdstore listening"
            );

            let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

            // Background watcher: if server started with an empty or recovered index before
            // CloudDrive2 mounted (or if an initial reindex failed transiently), keep retrying
            // according to AppState's exponential backoff until a full initial reindex completes.
            let watcher_state = Arc::clone(&state);
            let mut watcher_rx = shutdown_rx.clone();
            let watcher_task = tokio::spawn(async move {
                while !*watcher_rx.borrow() {
                    if !watcher_state
                        .needs_initial_reindex
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        break;
                    }
                    if !watcher_state
                        .reindexing
                        .load(std::sync::atomic::Ordering::Acquire)
                        && watcher_state.storage.is_mount_ready().await
                    {
                        watcher_state.maybe_trigger_post_mount_reindex();
                    }
                    let sleep_dur = watcher_state.next_auto_reindex_delay(MOUNT_WATCH_INTERVAL);
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_dur) => {}
                        _ = watcher_rx.changed() => break,
                    }
                }
            });

            let signal_tx = shutdown_tx.clone();
            let signal_task = tokio::spawn(async move {
                shutdown_signal().await;
                let _ = signal_tx.send(true);
            });

            let server_future = serve_with_limits_and_proxy(
                listener,
                build_router(Arc::clone(&state)),
                cfg.max_connections,
                cfg.trust_proxy_headers,
                HTTP_HEADER_READ_TIMEOUT,
                HTTP_WRITE_STALL_TIMEOUT,
                async move {
                    let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
                },
            );

            tokio::pin!(server_future);

            // Wait until either the server exits on its own or shutdown is signaled.
            let mut serve_res: Result<(), std::io::Error> = Ok(());
            let mut shutdown_triggered = false;
            let mut drain_rx = shutdown_tx.subscribe();
            tokio::select! {
                res = &mut server_future => {
                    serve_res = res;
                }
                _ = drain_rx.wait_for(|&stopped| stopped) => {
                    shutdown_triggered = true;
                }
            }

            if shutdown_triggered {
                match tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, server_future).await {
                    Ok(res) => serve_res = res,
                    Err(_) => {
                        warn!(
                            timeout_secs = SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                            "graceful drain timed out with slow/hung connections; forcing shutdown"
                        );
                    }
                }
            }

            let _ = shutdown_tx.send(true);
            signal_task.abort();
            let _ = tokio::time::timeout(Duration::from_secs(1), watcher_task).await;
            state.shutdown_cleanup().await;

            serve_res?;
            Ok(())
        }

        Commands::Config {
            server,
            token,
            clear_token,
            ca_cert,
            clear_ca_cert,
            show,
        } => {
            let path = default_client_config_path()?;
            let mut cfg = load_client_config(&path)?;
            let mut modified = false;

            if let Some(s) = server {
                cfg.server = Some(s.trim().trim_end_matches('/').to_string())
                    .filter(|v| !v.is_empty());
                modified = true;
            }
            if clear_token {
                cfg.token = None;
                modified = true;
            }
            if let Some(t) = token {
                cfg.token = Some(t.trim().to_string()).filter(|v| !v.is_empty());
                modified = true;
            }
            if clear_ca_cert {
                cfg.ca_cert = None;
                modified = true;
            }
            if let Some(ca) = ca_cert {
                cfg.ca_cert = (!ca.as_os_str().is_empty()).then_some(ca);
                modified = true;
            }

            if modified {
                save_client_config(&path, &cfg)?;
                println!("Saved config to {}", path.display());
            }

            if show || !modified {
                let server_display = cfg.server.as_deref().unwrap_or("(not set)");
                let token_display = match cfg.token.as_deref() {
                    Some(t) if !t.trim().is_empty() => "**** (set)",
                    _ => "(not set)",
                };
                let ca_display = cfg
                    .ca_cert
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "(default)".to_string());
                println!("Config:  {}", path.display());
                println!("Server:  {server_display}");
                println!("Token:   {token_display}");
                println!("CA Cert: {ca_display}");
            }
            Ok(())
        }

        Commands::Put {
            file,
            name,
            copy,
            short,
            client,
        } => {
            let cli_client = build_client(client)?;
            let resp = cli_client.put(&file, name.as_deref()).await?;
            let out_url = if short { &resp.short_url } else { &resp.url };

            println!("{out_url}");

            let copied_ok = if copy {
                match copy_to_clipboard(out_url) {
                    Ok(()) => true,
                    Err(err) => {
                        eprintln!("warning: upload succeeded, but clipboard copy failed: {err}");
                        false
                    }
                }
            } else {
                false
            };

            let dedup = if resp.deduplicated == Some(true) {
                " [deduplicated]"
            } else {
                ""
            };
            let copied = if copied_ok { " [copied]" } else { "" };
            eprintln!(
                "{} ({}){dedup}{copied}",
                resp.filename,
                format_bytes(resp.size)
            );
            Ok(())
        }

        Commands::Get {
            hash_or_url,
            output,
            force,
            client,
        } => {
            let cli_client = build_client(client)?;
            let saved = cli_client
                .get_with_options(&hash_or_url, output, force)
                .await?;
            eprintln!("Saved to {}", saved.display());
            Ok(())
        }

        Commands::Ls {
            query,
            limit,
            offset,
            client,
        } => {
            let cli_client = build_client(client)?;
            let resp = cli_client.list(query.as_deref(), limit, offset).await?;
            for item in &resp.items {
                let short_hash = item.hash.get(..12).unwrap_or(&item.hash);
                let size = format_bytes(item.size);
                let ts = format_timestamp(&item.created_at);
                println!(
                    "{short_hash}  {size:>10}  {ts}  {}  {}",
                    item.filename, item.url
                );
            }
            println!("showing {} of {}", resp.items.len(), resp.total);
            Ok(())
        }

        Commands::Rm {
            hash_or_url,
            client,
        } => {
            let cli_client = build_client(client)?;
            let resp = cli_client.delete(&hash_or_url).await?;
            println!("Deleted {}", resp.hash);
            Ok(())
        }

        Commands::Reindex { client } => {
            let cli_client = build_client(client)?;
            let resp = cli_client.reindex().await?;
            if resp.started {
                println!("Reindex started");
            } else {
                let reason = resp.reason.as_deref().unwrap_or("already_running");
                println!("Reindex already running ({reason})");
            }
            Ok(())
        }
    }
}

fn main() {
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("error: failed to initialize async runtime: {err}");
            std::process::exit(1);
        }
    };

    let result = rt.block_on(run());
    // Bound runtime teardown so hung blocking threads can never wedge shutdown indefinitely.
    rt.shutdown_timeout(Duration::from_secs(3));

    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_subcommands() {
        let serve = Cli::try_parse_from([
            "bdstore",
            "serve",
            "--listen",
            "127.0.0.1:9000",
            "--storage-dir",
            "/mnt/baidu/bdstore",
            "--data-dir",
            "/var/lib/bdstore",
            "--public-url",
            "https://files.example.com",
            "--token",
            "s3cr3t",
            "--init",
            "--allow-root-device",
            "--max-upload-bytes",
            "1048576",
            "--max-staging-bytes",
            "2097152",
            "--min-free-disk-bytes",
            "1048576",
            "--max-concurrent-uploads",
            "4",
            "--max-concurrent-downloads",
            "16",
            "--fuse-timeout-secs",
            "45",
            "--fuse-workers",
            "32",
            "--max-connections",
            "256",
            "--cors-origin",
            "https://a.example.com,https://b.example.com",
            "--trust-proxy-headers",
        ])
        .unwrap();
        match serve.command {
            Commands::Serve {
                listen,
                storage_dir,
                data_dir,
                public_url,
                token,
                init,
                allow_root_device,
                max_upload_bytes,
                max_staging_bytes,
                min_free_disk_bytes,
                max_concurrent_uploads,
                max_concurrent_downloads,
                fuse_timeout_secs,
                fuse_workers,
                max_connections,
                cors_origins,
                trust_proxy_headers,
            } => {
                assert_eq!(listen, "127.0.0.1:9000");
                assert_eq!(storage_dir, PathBuf::from("/mnt/baidu/bdstore"));
                assert_eq!(data_dir, PathBuf::from("/var/lib/bdstore"));
                assert_eq!(public_url.as_deref(), Some("https://files.example.com"));
                assert_eq!(token.as_deref(), Some("s3cr3t"));
                assert!(init);
                assert!(allow_root_device);
                assert_eq!(max_upload_bytes.and_then(|v| v.0), Some(1_048_576));
                assert_eq!(max_staging_bytes, 2_097_152);
                assert_eq!(min_free_disk_bytes, 1_048_576);
                assert_eq!(max_concurrent_uploads, 4);
                assert_eq!(max_concurrent_downloads, 16);
                assert_eq!(fuse_timeout_secs, 45);
                assert_eq!(fuse_workers, 32);
                assert_eq!(max_connections, 256);
                assert!(trust_proxy_headers);
                assert_eq!(
                    cors_origins,
                    vec![
                        "https://a.example.com".to_string(),
                        "https://b.example.com".to_string()
                    ]
                );
            }
            other => panic!("expected Serve, got {other:?}"),
        }

        let cfg = Cli::try_parse_from([
            "bdstore",
            "config",
            "--server",
            "https://files.example.com",
            "--clear-token",
            "--show",
        ])
        .unwrap();
        match cfg.command {
            Commands::Config {
                server,
                token,
                clear_token,
                ca_cert,
                clear_ca_cert,
                show,
            } => {
                assert_eq!(server.as_deref(), Some("https://files.example.com"));
                assert!(token.is_none());
                assert!(clear_token);
                assert!(ca_cert.is_none());
                assert!(!clear_ca_cert);
                assert!(show);
            }
            other => panic!("expected Config, got {other:?}"),
        }

        let put = Cli::try_parse_from([
            "bdstore",
            "put",
            "diagram.png",
            "--name",
            "arch.png",
            "--copy",
            "--short",
            "--server",
            "http://localhost:8080",
            "--token",
            "tok",
        ])
        .unwrap();
        match put.command {
            Commands::Put {
                file,
                name,
                copy,
                short,
                client,
            } => {
                assert_eq!(file, PathBuf::from("diagram.png"));
                assert_eq!(name.as_deref(), Some("arch.png"));
                assert!(copy);
                assert!(short);
                assert_eq!(client.server.as_deref(), Some("http://localhost:8080"));
                assert_eq!(client.token.as_deref(), Some("tok"));
            }
            other => panic!("expected Put, got {other:?}"),
        }

        let get = Cli::try_parse_from([
            "bdstore",
            "get",
            "https://files.example.com/f/abc",
            "-o",
            "out.bin",
            "--force",
            "--server",
            "http://localhost:8080",
        ])
        .unwrap();
        match get.command {
            Commands::Get {
                hash_or_url,
                output,
                force,
                client,
            } => {
                assert_eq!(hash_or_url, "https://files.example.com/f/abc");
                assert_eq!(output, Some(PathBuf::from("out.bin")));
                assert!(force);
                assert_eq!(client.server.as_deref(), Some("http://localhost:8080"));
            }
            other => panic!("expected Get, got {other:?}"),
        }

        let ls = Cli::try_parse_from([
            "bdstore",
            "ls",
            "report",
            "--limit",
            "20",
            "--offset",
            "10",
            "--token",
            "tok",
        ])
        .unwrap();
        match ls.command {
            Commands::Ls {
                query,
                limit,
                offset,
                client,
            } => {
                assert_eq!(query.as_deref(), Some("report"));
                assert_eq!(limit, 20);
                assert_eq!(offset, 10);
                assert_eq!(client.token.as_deref(), Some("tok"));
            }
            other => panic!("expected Ls, got {other:?}"),
        }

        let rm = Cli::try_parse_from(["bdstore", "rm", "deadbeef", "--token", "tok"]).unwrap();
        match rm.command {
            Commands::Rm {
                hash_or_url,
                client,
            } => {
                assert_eq!(hash_or_url, "deadbeef");
                assert_eq!(client.token.as_deref(), Some("tok"));
            }
            other => panic!("expected Rm, got {other:?}"),
        }

        let reindex = Cli::try_parse_from([
            "bdstore",
            "reindex",
            "--server",
            "http://localhost:8080",
            "--token",
            "tok",
        ])
        .unwrap();
        match reindex.command {
            Commands::Reindex { client } => {
                assert_eq!(client.server.as_deref(), Some("http://localhost:8080"));
                assert_eq!(client.token.as_deref(), Some("tok"));
            }
            other => panic!("expected Reindex, got {other:?}"),
        }
    }

    #[test]
    fn accepts_empty_string_for_optional_numeric_args() {
        assert_eq!(parse_optional_u64("").unwrap(), OptionalU64(None));
        assert_eq!(parse_optional_u64("  ").unwrap(), OptionalU64(None));
        assert_eq!(parse_optional_u64("1024").unwrap(), OptionalU64(Some(1024)));
        assert!(parse_optional_u64("abc").is_err());

        let parsed_empty = Cli::try_parse_from([
            "bdstore",
            "serve",
            "--storage-dir",
            "/mnt/baidu/bdstore",
            "--max-upload-bytes",
            "",
            "--fuse-timeout-secs",
            "",
        ])
        .unwrap();
        match parsed_empty.command {
            Commands::Serve {
                max_upload_bytes,
                fuse_timeout_secs,
                ..
            } => {
                assert_eq!(max_upload_bytes.and_then(|v| v.0), None);
                assert_eq!(fuse_timeout_secs, DEFAULT_FUSE_TIMEOUT_SECS);
            }
            other => panic!("expected Serve, got {other:?}"),
        }

        assert_eq!(parse_u64_or_default::<60>("").unwrap(), 60);
        assert_eq!(parse_u64_or_default::<60>("90").unwrap(), 90);
        assert_eq!(parse_usize_or_default::<24>("").unwrap(), 24);
        assert_eq!(parse_usize_or_default::<24>("12").unwrap(), 12);
        assert!(!parse_bool_or_false("").unwrap());
        assert!(!parse_bool_or_false("false").unwrap());
        assert!(!parse_bool_or_false("0").unwrap());
        assert!(parse_bool_or_false("true").unwrap());
        assert!(parse_bool_or_false("1").unwrap());
        assert!(parse_bool_or_false("maybe").is_err());
    }

    #[test]
    fn rejects_conflicting_config_token_flags() {
        let res = Cli::try_parse_from([
            "bdstore",
            "config",
            "--token",
            "secret",
            "--clear-token",
        ]);
        assert!(res.is_err());
    }

    #[test]
    fn formats_bytes_human_readably() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1023), "1023 B");
        assert_eq!(format_bytes(1024), "1.0 KiB");
        assert_eq!(format_bytes(1536), "1.5 KiB");
        assert_eq!(format_bytes(1024 * 1024), "1.0 MiB");
        assert_eq!(format_bytes(1024 * 1024 * 1024), "1.0 GiB");
        assert_eq!(format_bytes(1024u64.pow(4)), "1.0 TiB");
    }

    #[test]
    fn formats_rfc3339_timestamps() {
        assert_eq!(
            format_timestamp("2026-12-17T10:30:45Z"),
            "2026-12-17 10:30:45"
        );
        assert_eq!(
            format_timestamp("2026-12-17T18:30:45+08:00"),
            "2026-12-17 18:30:45"
        );
        assert_eq!(format_timestamp("not-a-timestamp"), "not-a-timestamp");
    }
}
