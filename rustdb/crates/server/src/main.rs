use std::env;
use std::error::Error;
use std::fs;
use std::process::ExitCode;

use rustdb_crypto::{LocalEncryptionKey, PayloadCrypto};
use rustdb_engine::Engine;
use rustdb_http::{CompatMode, HttpConfig, local_addr, serve, serve_serial};
use rustdb_storage_memory::MemoryStorage;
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
    if cli.encryption_key_file.is_some() && cli.db_path.is_none() {
        return Err("--encryption-key-file requires --db-path".into());
    }

    let addr = local_addr(&cli.host, cli.port)?;
    let listener = TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    let config = HttpConfig { compat: cli.compat };
    let encryption = load_payload_crypto(cli.encryption_key_file.as_deref())?;
    let encryption_label = encryption.algorithm_name().unwrap_or("none").to_string();

    if let Some(db_path) = cli.db_path.as_deref() {
        println!(
            "{}",
            startup_banner(
                actual_addr,
                "sqlite",
                cli.compat,
                Some(db_path),
                &encryption_label,
            )
        );
        let storage = if encryption.is_encrypted() {
            SqliteStorage::open_encrypted(db_path, encryption)?
        } else {
            SqliteStorage::open(db_path)?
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
    } else {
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

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cli {
    host: String,
    port: u16,
    compat: CompatMode,
    db_path: Option<String>,
    encryption_key_file: Option<String>,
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
            db_path: None,
            encryption_key_file: None,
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
  rustdb-server [serve] [--host 127.0.0.1] [--port 8002] [--compat aws-sdk|fast-tests] [--db-path data.sqlite]
                         [--encryption-key-file rustdb.key]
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
  --db-path   Use persistent SQLite storage instead of memory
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
                db_path: Some("data.sqlite".to_string()),
                encryption_key_file: Some("rustdb.key".to_string()),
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
                db_path: None,
                encryption_key_file: None,
            })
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
