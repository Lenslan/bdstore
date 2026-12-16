use bdstore::client::{copy_to_clipboard, BdStoreClient};
use bdstore::config::{
    default_client_config_path, load_client_config, resolve_client_config, save_client_config,
    ClientFileConfig, ServeConfig,
};
use bdstore::error::AppError;
use bdstore::server::{build_router, init_app_state};
use chrono::DateTime;
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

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

        /// Optional maximum upload size in bytes
        #[arg(long, env = "BDSTORE_MAX_UPLOAD_BYTES")]
        max_upload_bytes: Option<u64>,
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
    let resolved =
        resolve_client_config(args.server, args.token, env_server, env_token, &file_cfg)?;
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

    #[cfg(not(unix))]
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
            max_upload_bytes,
        } => {
            let filter = EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("bdstore=info,tower_http=info"));
            tracing_subscriber::fmt().with_env_filter(filter).init();

            let cfg = ServeConfig {
                listen: listen.clone(),
                storage_dir,
                data_dir,
                public_url,
                token,
                init,
                max_upload_bytes,
            };

            let state = init_app_state(&cfg).await?;
            let listener = TcpListener::bind(&cfg.listen).await?;
            let local_addr = listener.local_addr()?;
            info!(%local_addr, "bdstore listening");

            axum::serve(listener, build_router(state))
                .with_graceful_shutdown(shutdown_signal())
                .await?;
            Ok(())
        }

        Commands::Config {
            server,
            token,
            clear_token,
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
                println!("Config: {}", path.display());
                println!("Server: {server_display}");
                println!("Token:  {token_display}");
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

            if copy {
                copy_to_clipboard(out_url)?;
            }

            let dedup = if resp.deduplicated == Some(true) {
                " [deduplicated]"
            } else {
                ""
            };
            let copied = if copy { " [copied]" } else { "" };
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
            client,
        } => {
            let cli_client = build_client(client)?;
            let saved = cli_client.get(&hash_or_url, output).await?;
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

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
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
            "--max-upload-bytes",
            "1048576",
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
                max_upload_bytes,
            } => {
                assert_eq!(listen, "127.0.0.1:9000");
                assert_eq!(storage_dir, PathBuf::from("/mnt/baidu/bdstore"));
                assert_eq!(data_dir, PathBuf::from("/var/lib/bdstore"));
                assert_eq!(public_url.as_deref(), Some("https://files.example.com"));
                assert_eq!(token.as_deref(), Some("s3cr3t"));
                assert!(init);
                assert_eq!(max_upload_bytes, Some(1_048_576));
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
                show,
            } => {
                assert_eq!(server.as_deref(), Some("https://files.example.com"));
                assert!(token.is_none());
                assert!(clear_token);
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
            "--server",
            "http://localhost:8080",
        ])
        .unwrap();
        match get.command {
            Commands::Get {
                hash_or_url,
                output,
                client,
            } => {
                assert_eq!(hash_or_url, "https://files.example.com/f/abc");
                assert_eq!(output, Some(PathBuf::from("out.bin")));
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
