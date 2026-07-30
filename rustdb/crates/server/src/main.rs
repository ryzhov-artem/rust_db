use std::env;
use std::error::Error;
use std::fs;
use std::process::ExitCode;

use rustdb_crypto::{LocalEncryptionKey, PayloadCrypto};
use rustdb_engine::Engine;
use rustdb_http::{CompatMode, HttpConfig, local_addr, serve, serve_serial};
use rustdb_storage_memory::MemoryStorage;
use rustdb_storage_postgres::PostgresStorage;
use rustdb_storage_sqlite::SqliteStorage;
use tokio::net::TcpListener;

const REPOSITORY_URL: &str = "https://github.com/ryzhov-artem/rust_db";
const WEBSITE_URL: &str = "https://www.ryzhov.website/";
const BANNER_ART: &str = r#"
 ____                 _
|  _ \ _   _ _____| |__   _____   __
| |_) | | | |_  / _` | '_ \ / _ \ \ / /
|  _ <| |_| |/ / (_| | | | | (_) \ V /
|_| \_\\__,_/___\__, |_| |_|\___/ \_/
                |___/

 ____            _   ____  ____
|  _ \ _   _ ___| |_|  _ \| __ )
| |_) | | | / __| __| | | |  _ \
|  _ <| |_| \__ \ |_| |_| | |_) |
|_| \_\\__,_|___/\__|____/|____/
"#;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt::init();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    match Command::parse(env::args().skip(1))? {
        Command::Serve(cli) => serve_command(cli).await,
        Command::Help => {
            println!("{}", help_text());
            Ok(())
        }
        Command::Version => {
            println!("{}", version_text());
            Ok(())
        }
    }
}

async fn serve_command(cli: Cli) -> Result<(), Box<dyn Error>> {
    let resolved_storage = cli.resolve_storage()?;

    let addr = local_addr(&cli.host, cli.port)?;
    let listener = TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    let config = HttpConfig { compat: cli.compat };
    let encryption = load_payload_crypto(cli.encryption_key_file.as_deref())?;
    let encryption_label = encryption.algorithm_name().unwrap_or("none").to_string();

    match resolved_storage {
        ResolvedStorage::Memory => {
            println!(
                "{}",
                startup_banner(actual_addr, "memory", cli.compat, None, &encryption_label)
            );
            let engine = Engine::new(MemoryStorage::new());
            tracing::info!(
                %actual_addr,
                compat = ?cli.compat,
                "rustdb-server listening with memory storage"
            );
            serve(listener, engine, config).await?;
        }
        ResolvedStorage::Sqlite { db_path } => {
            println!(
                "{}",
                startup_banner(
                    actual_addr,
                    "sqlite",
                    cli.compat,
                    Some(&db_path),
                    &encryption_label,
                )
            );
            let storage = if encryption.is_encrypted() {
                SqliteStorage::open_encrypted(&db_path, encryption)?
            } else {
                SqliteStorage::open(&db_path)?
            };
            let engine = Engine::new(storage);
            tracing::info!(
                %actual_addr,
                compat = ?cli.compat,
                db_path,
                encryption = %encryption_label,
                "rustdb-server listening with sqlite storage"
            );
            serve_serial(listener, engine, config).await?;
        }
        ResolvedStorage::Postgres { postgres_url } => {
            println!(
                "{}",
                startup_banner(actual_addr, "postgres", cli.compat, None, "none")
            );
            let storage =
                tokio::task::spawn_blocking(move || PostgresStorage::open(&postgres_url)).await??;
            let engine = Engine::new(storage);
            tracing::info!(
                %actual_addr,
                compat = ?cli.compat,
                "rustdb-server listening with postgres storage"
            );
            serve_serial(listener, engine, config).await?;
        }
    }

    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageKind {
    Memory,
    Sqlite,
    Postgres,
}

impl StorageKind {
    fn from_name(value: &str) -> Option<Self> {
        match value {
            "memory" => Some(Self::Memory),
            "sqlite" => Some(Self::Sqlite),
            "postgres" | "postgresql" => Some(Self::Postgres),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ResolvedStorage {
    Memory,
    Sqlite { db_path: String },
    Postgres { postgres_url: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cli {
    host: String,
    port: u16,
    compat: CompatMode,
    storage: Option<StorageKind>,
    db_path: Option<String>,
    encryption_key_file: Option<String>,
    postgres_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Serve(Cli),
    Help,
    Version,
}

impl Command {
    fn parse<I>(args: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = String>,
    {
        let mut args = args.into_iter();
        let Some(command) = args.next() else {
            return Ok(Self::Serve(Cli::default()));
        };

        match command.as_str() {
            "serve" => Cli::parse_serve_args(args),
            "help" | "--help" | "-h" => Ok(Self::Help),
            "version" | "--version" | "-V" => Ok(Self::Version),
            other => Err(format!("Unknown command: {other}\n{}", help_text())),
        }
    }
}

impl Cli {
    fn parse_serve_args<I>(args: I) -> Result<Command, String>
    where
        I: IntoIterator<Item = String>,
    {
        let mut cli = Self::default();
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--host" => {
                    cli.host = args
                        .next()
                        .ok_or_else(|| format!("--host requires a value\n{}", help_text()))?;
                }
                "--port" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--port requires a value\n{}", help_text()))?;
                    cli.port = value
                        .parse()
                        .map_err(|error| format!("Invalid --port value {value:?}: {error}"))?;
                }
                "--compat" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--compat requires a value\n{}", help_text()))?;
                    cli.compat = CompatMode::from_name(&value).ok_or_else(|| {
                        format!("Invalid --compat value {value:?}\n{}", help_text())
                    })?;
                }
                "--storage" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--storage requires a value\n{}", help_text()))?;
                    cli.storage = Some(StorageKind::from_name(&value).ok_or_else(|| {
                        format!("Invalid --storage value {value:?}\n{}", help_text())
                    })?);
                }
                "--db-path" => {
                    cli.db_path =
                        Some(args.next().ok_or_else(|| {
                            format!("--db-path requires a value\n{}", help_text())
                        })?);
                }
                "--encryption-key-file" => {
                    cli.encryption_key_file = Some(args.next().ok_or_else(|| {
                        format!("--encryption-key-file requires a value\n{}", help_text())
                    })?);
                }
                "--postgres-url" => {
                    cli.postgres_url = Some(args.next().ok_or_else(|| {
                        format!("--postgres-url requires a value\n{}", help_text())
                    })?);
                }
                "--help" | "-h" => return Ok(Command::Help),
                "--version" | "-V" => return Ok(Command::Version),
                other => return Err(format!("Unknown argument: {other}\n{}", help_text())),
            }
        }

        Ok(Command::Serve(cli))
    }
}

impl Default for Cli {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8002,
            compat: CompatMode::AwsSdk,
            storage: None,
            db_path: None,
            encryption_key_file: None,
            postgres_url: None,
        }
    }
}

impl Cli {
    fn resolve_storage(&self) -> Result<ResolvedStorage, String> {
        let kind = self.storage.unwrap_or_else(|| {
            if self.db_path.is_some() {
                StorageKind::Sqlite
            } else if self.postgres_url.is_some() {
                StorageKind::Postgres
            } else {
                StorageKind::Memory
            }
        });

        match kind {
            StorageKind::Memory => {
                if self.db_path.is_some() {
                    return Err("--db-path requires --storage sqlite".to_string());
                }
                if self.postgres_url.is_some() {
                    return Err("--postgres-url requires --storage postgres".to_string());
                }
                if self.encryption_key_file.is_some() {
                    return Err("--encryption-key-file requires --storage sqlite".to_string());
                }
                Ok(ResolvedStorage::Memory)
            }
            StorageKind::Sqlite => {
                if self.postgres_url.is_some() {
                    return Err("--postgres-url cannot be used with --storage sqlite".to_string());
                }
                let db_path = self
                    .db_path
                    .clone()
                    .ok_or_else(|| "--storage sqlite requires --db-path".to_string())?;
                Ok(ResolvedStorage::Sqlite { db_path })
            }
            StorageKind::Postgres => {
                if self.db_path.is_some() {
                    return Err("--db-path cannot be used with --storage postgres".to_string());
                }
                if self.encryption_key_file.is_some() {
                    return Err(
                        "--encryption-key-file cannot be used with --storage postgres".to_string(),
                    );
                }
                let postgres_url = self
                    .postgres_url
                    .clone()
                    .or_else(|| env::var("RUSTDB_POSTGRES_URL").ok())
                    .ok_or_else(|| {
                        "--storage postgres requires --postgres-url or RUSTDB_POSTGRES_URL"
                            .to_string()
                    })?;
                Ok(ResolvedStorage::Postgres { postgres_url })
            }
        }
    }
}

fn version_text() -> String {
    format!(
        "rustdb-server {}\nRepository: {REPOSITORY_URL}\nWebsite:    {WEBSITE_URL}",
        env!("CARGO_PKG_VERSION")
    )
}

fn help_text() -> String {
    format!(
        "\
RustDB {} by Ryzhov
DynamoDB-compatible local test server

Repository: {REPOSITORY_URL}
Website:    {WEBSITE_URL}

Usage:
  rustdb-server [serve] [--host 127.0.0.1] [--port 8002] [--compat aws-sdk|fast-tests]
                         [--storage memory|sqlite|postgres] [--db-path data.sqlite]
                         [--postgres-url postgres://...] [--encryption-key-file rustdb.key]
  rustdb-server --help
  rustdb-server --version

Commands:
  serve      Start the local DynamoDB-compatible HTTP server
  help       Print this help
  version    Print version and project links

Options:
  --host      Bind host, default 127.0.0.1
  --port      Bind port, default 8002
  --compat    Compatibility mode: aws-sdk or fast-tests
  --storage   Storage backend: memory, sqlite, or postgres
  --db-path   Use persistent SQLite storage instead of memory
  --postgres-url
              Use persistent Postgres storage; may also be set with RUSTDB_POSTGRES_URL
  --encryption-key-file
              Use local SQLite payload encryption with a RustDB key file
",
        env!("CARGO_PKG_VERSION")
    )
}

fn startup_banner(
    actual_addr: std::net::SocketAddr,
    storage: &str,
    compat: CompatMode,
    db_path: Option<&str>,
    encryption: &str,
) -> String {
    let db_path = db_path
        .map(|path| format!("\nDatabase:   {path}"))
        .unwrap_or_default();
    format!(
        "\
{BANNER_ART}
Runtime Edition
RustDB {} by Ryzhov
DynamoDB-compatible local test server
Repository: {REPOSITORY_URL}
Website:    {WEBSITE_URL}
Listening:  http://{actual_addr}
Storage:    {storage}{db_path}
Encryption: {encryption}
Compat:     {}
",
        env!("CARGO_PKG_VERSION"),
        compat_name(compat),
    )
}

fn load_payload_crypto(path: Option<&str>) -> Result<PayloadCrypto, Box<dyn Error>> {
    let Some(path) = path else {
        return Ok(PayloadCrypto::plain());
    };
    let key = fs::read_to_string(path)?;
    Ok(PayloadCrypto::local(LocalEncryptionKey::parse_key_file(
        &key,
    )?))
}

fn compat_name(compat: CompatMode) -> &'static str {
    match compat {
        CompatMode::AwsSdk => "aws-sdk",
        CompatMode::FastTests => "fast-tests",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_requested_cli_shape() {
        let command = Command::parse([
            "serve".to_string(),
            "--host".to_string(),
            "127.0.0.1".to_string(),
            "--port".to_string(),
            "8002".to_string(),
            "--compat".to_string(),
            "fast-tests".to_string(),
            "--db-path".to_string(),
            "data.sqlite".to_string(),
            "--encryption-key-file".to_string(),
            "rustdb.key".to_string(),
        ])
        .unwrap();

        assert_eq!(
            command,
            Command::Serve(Cli {
                host: "127.0.0.1".to_string(),
                port: 8002,
                compat: CompatMode::FastTests,
                storage: None,
                db_path: Some("data.sqlite".to_string()),
                encryption_key_file: Some("rustdb.key".to_string()),
                postgres_url: None,
            })
        );
    }

    #[test]
    fn defaults_to_strict_local_sdk_mode() {
        assert_eq!(
            Command::parse(Vec::<String>::new()).unwrap(),
            Command::Serve(Cli {
                host: "127.0.0.1".to_string(),
                port: 8002,
                compat: CompatMode::AwsSdk,
                storage: None,
                db_path: None,
                encryption_key_file: None,
                postgres_url: None,
            })
        );
    }

    #[test]
    fn parses_explicit_postgres_storage() {
        let command = Command::parse([
            "serve".to_string(),
            "--storage".to_string(),
            "postgres".to_string(),
            "--postgres-url".to_string(),
            "postgres://localhost/rustdb".to_string(),
        ])
        .unwrap();

        let Command::Serve(cli) = command else {
            panic!("expected serve command");
        };
        assert_eq!(cli.storage, Some(StorageKind::Postgres));
        assert_eq!(
            cli.resolve_storage().unwrap(),
            ResolvedStorage::Postgres {
                postgres_url: "postgres://localhost/rustdb".to_string()
            }
        );
    }

    #[test]
    fn db_path_without_storage_still_selects_sqlite() {
        let command = Command::parse([
            "serve".to_string(),
            "--db-path".to_string(),
            "data.sqlite".to_string(),
        ])
        .unwrap();

        let Command::Serve(cli) = command else {
            panic!("expected serve command");
        };
        assert_eq!(
            cli.resolve_storage().unwrap(),
            ResolvedStorage::Sqlite {
                db_path: "data.sqlite".to_string()
            }
        );
    }

    #[test]
    fn rejects_invalid_storage_flag_combinations() {
        let command = Command::parse([
            "serve".to_string(),
            "--storage".to_string(),
            "postgres".to_string(),
            "--db-path".to_string(),
            "data.sqlite".to_string(),
            "--postgres-url".to_string(),
            "postgres://localhost/rustdb".to_string(),
        ])
        .unwrap();
        let Command::Serve(cli) = command else {
            panic!("expected serve command");
        };
        assert!(cli.resolve_storage().unwrap_err().contains("--db-path"));

        let command = Command::parse([
            "serve".to_string(),
            "--storage".to_string(),
            "postgres".to_string(),
            "--encryption-key-file".to_string(),
            "rustdb.key".to_string(),
            "--postgres-url".to_string(),
            "postgres://localhost/rustdb".to_string(),
        ])
        .unwrap();
        let Command::Serve(cli) = command else {
            panic!("expected serve command");
        };
        assert!(
            cli.resolve_storage()
                .unwrap_err()
                .contains("--encryption-key-file")
        );
    }

    #[test]
    fn parses_help_and_version_without_serving() {
        assert_eq!(
            Command::parse(["--help".to_string()]).unwrap(),
            Command::Help
        );
        assert_eq!(
            Command::parse(["serve".to_string(), "--help".to_string()]).unwrap(),
            Command::Help
        );
        assert_eq!(
            Command::parse(["--version".to_string()]).unwrap(),
            Command::Version
        );
    }

    #[test]
    fn help_and_version_include_project_identity() {
        let help = help_text();
        assert!(help.contains("RustDB"));
        assert!(help.contains("Ryzhov"));
        assert!(help.contains(REPOSITORY_URL));
        assert!(help.contains(WEBSITE_URL));
        assert!(help.contains("rustdb-server --version"));
        assert!(help.contains("--storage"));
        assert!(help.contains("--postgres-url"));
        assert!(help.contains("--encryption-key-file"));

        let version = version_text();
        assert!(version.contains(env!("CARGO_PKG_VERSION")));
        assert!(version.contains(REPOSITORY_URL));
        assert!(version.contains(WEBSITE_URL));
        assert!(!help.contains(BANNER_ART));
        assert!(!version.contains(BANNER_ART));
    }

    #[test]
    fn startup_banner_includes_art_and_runtime_details() {
        let actual_addr = "127.0.0.1:8002".parse().unwrap();
        let banner = startup_banner(
            actual_addr,
            "sqlite",
            CompatMode::AwsSdk,
            Some("data.sqlite"),
            "AES-256-GCM",
        );

        assert!(banner.contains(BANNER_ART));
        assert!(banner.contains("Runtime Edition"));
        assert!(banner.contains("RustDB"));
        assert!(banner.contains("Ryzhov"));
        assert!(banner.contains("DynamoDB-compatible local test server"));
        assert!(banner.contains(REPOSITORY_URL));
        assert!(banner.contains(WEBSITE_URL));
        assert!(banner.contains("Listening:  http://127.0.0.1:8002"));
        assert!(banner.contains("Storage:    sqlite"));
        assert!(banner.contains("Database:   data.sqlite"));
        assert!(banner.contains("Encryption: AES-256-GCM"));
        assert!(banner.contains("Compat:     aws-sdk"));
    }
}
