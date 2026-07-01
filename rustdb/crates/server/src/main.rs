use std::env;
use std::error::Error;
use std::fs;
use std::process::ExitCode;

use rustdb_crypto::{LocalEncryptionKey, PayloadCrypto};
use rustdb_engine::Engine;
use rustdb_http::{CompatMode, HttpConfig, local_addr, serve, serve_serial};
use rustdb_observability::{
    EventKind, EventLevel, ObservabilityConfig, ObservabilityHandle, ObservabilityMode,
    RedactionMode, RustDbEvent,
};
use rustdb_storage::ObservedStorage;
use rustdb_storage_memory::MemoryStorage;
use rustdb_storage_sqlite::{RowChecksumMode, SqliteStorage, SqliteStorageOptions};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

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
        Command::Serve(cli) => {
            init_tracing(&cli)?;
            serve_command(cli).await
        }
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
    if cli.row_checksums != RowChecksumMode::Disabled && cli.db_path.is_none() {
        return Err("--sqlite-row-checksums requires --db-path".into());
    }

    let addr = local_addr(&cli.host, cli.port)?;
    let listener = TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    let observability = ObservabilityHandle::new(cli.observability_config())?;
    let encryption = load_payload_crypto(cli.encryption_key_file.as_deref())?;
    let encryption_label = encryption.algorithm_name().unwrap_or("none").to_string();
    let row_checksum_label = row_checksum_name(cli.row_checksums);

    if let Some(db_path) = cli.db_path.as_deref() {
        let config = http_config(&cli, &observability, actual_addr, "sqlite");
        emit_server_started(
            &observability,
            actual_addr,
            "sqlite",
            cli.compat,
            cli.admin_api,
            Some(db_path),
            &encryption_label,
            row_checksum_label,
        );
        println!(
            "{}",
            startup_banner(
                actual_addr,
                "sqlite",
                cli.compat,
                Some(db_path),
                &encryption_label,
                row_checksum_label,
            )
        );
        let storage = SqliteStorage::open_with_options(
            db_path,
            SqliteStorageOptions::new()
                .with_crypto(encryption)
                .with_row_checksums(cli.row_checksums),
        )?;
        let storage = ObservedStorage::new(storage, "sqlite", observability);
        let engine = Engine::new(storage);
        tracing::info!(
            %actual_addr,
            compat = ?cli.compat,
            db_path,
            encryption = %encryption_label,
            row_checksums = %row_checksum_label,
            "rustdb-server listening with sqlite storage"
        );
        serve_serial(listener, engine, config).await?;
    } else {
        let config = http_config(&cli, &observability, actual_addr, "memory");
        emit_server_started(
            &observability,
            actual_addr,
            "memory",
            cli.compat,
            cli.admin_api,
            None,
            &encryption_label,
            row_checksum_label,
        );
        println!(
            "{}",
            startup_banner(
                actual_addr,
                "memory",
                cli.compat,
                None,
                &encryption_label,
                row_checksum_label,
            )
        );
        let storage = ObservedStorage::new(MemoryStorage::new(), "memory", observability);
        let engine = Engine::new(storage);
        tracing::info!(
            %actual_addr,
            compat = ?cli.compat,
            "rustdb-server listening with memory storage"
        );
        serve(listener, engine, config).await?;
    }

    Ok(())
}

fn http_config(
    cli: &Cli,
    observability: &ObservabilityHandle,
    actual_addr: std::net::SocketAddr,
    storage: &str,
) -> HttpConfig {
    HttpConfig::new(cli.compat)
        .with_observability(observability.clone())
        .with_admin_api(cli.admin_api)
        .with_runtime_metadata(
            env!("CARGO_PKG_VERSION"),
            storage,
            Some(format!("http://{actual_addr}")),
        )
        .with_sqlite_row_checksums(row_checksum_name(cli.row_checksums))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cli {
    host: String,
    port: u16,
    compat: CompatMode,
    db_path: Option<String>,
    encryption_key_file: Option<String>,
    row_checksums: RowChecksumMode,
    log_level: LogLevel,
    log_format: LogFormat,
    log_file: Option<String>,
    observability: ObservabilityMode,
    event_buffer: usize,
    admin_api: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    fn from_name(value: &str) -> Option<Self> {
        match value {
            "trace" => Some(Self::Trace),
            "debug" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warn" => Some(Self::Warn),
            "error" => Some(Self::Error),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogFormat {
    Text,
    Json,
}

impl LogFormat {
    fn from_name(value: &str) -> Option<Self> {
        match value {
            "text" => Some(Self::Text),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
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
                "--sqlite-row-checksums" => {
                    let value = args.next().ok_or_else(|| {
                        format!("--sqlite-row-checksums requires a value\n{}", help_text())
                    })?;
                    cli.row_checksums = parse_row_checksum_mode(&value).ok_or_else(|| {
                        format!(
                            "Invalid --sqlite-row-checksums value {value:?}\n{}",
                            help_text()
                        )
                    })?;
                }
                "--log-level" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--log-level requires a value\n{}", help_text()))?;
                    cli.log_level = LogLevel::from_name(&value).ok_or_else(|| {
                        format!("Invalid --log-level value {value:?}\n{}", help_text())
                    })?;
                }
                "--log-format" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--log-format requires a value\n{}", help_text()))?;
                    cli.log_format = LogFormat::from_name(&value).ok_or_else(|| {
                        format!("Invalid --log-format value {value:?}\n{}", help_text())
                    })?;
                }
                "--log-file" => {
                    cli.log_file =
                        Some(args.next().ok_or_else(|| {
                            format!("--log-file requires a value\n{}", help_text())
                        })?);
                }
                "--observability" => {
                    let value = args.next().ok_or_else(|| {
                        format!("--observability requires a value\n{}", help_text())
                    })?;
                    cli.observability = parse_observability_mode(&value).ok_or_else(|| {
                        format!("Invalid --observability value {value:?}\n{}", help_text())
                    })?;
                }
                "--event-buffer" => {
                    let value = args.next().ok_or_else(|| {
                        format!("--event-buffer requires a value\n{}", help_text())
                    })?;
                    cli.event_buffer = value.parse().map_err(|error| {
                        format!("Invalid --event-buffer value {value:?}: {error}")
                    })?;
                }
                "--admin-api" => {
                    cli.admin_api = true;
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
            row_checksums: RowChecksumMode::Disabled,
            log_level: LogLevel::Info,
            log_format: LogFormat::Text,
            log_file: None,
            observability: ObservabilityMode::Basic,
            event_buffer: 10_000,
            admin_api: false,
        }
    }
}

impl Cli {
    fn observability_config(&self) -> ObservabilityConfig {
        ObservabilityConfig {
            mode: self.observability,
            event_buffer: self.event_buffer,
            log_file: self.log_file.as_ref().map(Into::into),
            redaction: RedactionMode::Safe,
        }
    }
}

fn init_tracing(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let filter = EnvFilter::try_new(cli.log_level.as_str())?;
    match cli.log_format {
        LogFormat::Text => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
        LogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .try_init();
        }
    }
    Ok(())
}

fn parse_observability_mode(value: &str) -> Option<ObservabilityMode> {
    match value {
        "off" => Some(ObservabilityMode::Off),
        "basic" => Some(ObservabilityMode::Basic),
        "full" => Some(ObservabilityMode::Full),
        _ => None,
    }
}

fn parse_row_checksum_mode(value: &str) -> Option<RowChecksumMode> {
    match value {
        "off" | "none" | "disabled" => Some(RowChecksumMode::Disabled),
        "crc32c" => Some(RowChecksumMode::Crc32c),
        _ => None,
    }
}

fn emit_server_started(
    observability: &ObservabilityHandle,
    actual_addr: std::net::SocketAddr,
    storage: &str,
    compat: CompatMode,
    admin_api: bool,
    db_path: Option<&str>,
    encryption: &str,
    row_checksums: &str,
) {
    let mut event = RustDbEvent::new(EventKind::ServerStarted, EventLevel::Info)
        .operation("ServerStarted")
        .storage(storage)
        .detail("version", env!("CARGO_PKG_VERSION"))
        .detail("address", format!("http://{actual_addr}"))
        .detail("compat", compat_name(compat))
        .detail("admin_api", admin_api)
        .detail("encryption", encryption)
        .detail("row_checksums", row_checksums);
    if let Some(db_path) = db_path {
        event = event.detail("db_path", db_path);
    }
    observability.emit(event);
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
                  [--sqlite-row-checksums off|crc32c]
                  [--log-level info] [--log-format text] [--log-file events.jsonl]
                  [--observability basic] [--event-buffer 10000] [--admin-api]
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
  --sqlite-row-checksums
              Verify SQLite row payload integrity: off or crc32c; default off
  --log-level      trace, debug, info, warn, or error; default info
  --log-format     text or json; default text
  --log-file       Write structured RustDB events as JSONL
  --observability  off, basic, or full; default basic
  --event-buffer   Recent structured event buffer size; default 10000
  --admin-api      Enable /_rustdb/admin JSON endpoints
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
    row_checksums: &str,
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
Checksums:  {row_checksums}
Compat:     {}
",
        env!("CARGO_PKG_VERSION"),
        compat_name(compat),
    )
}

fn row_checksum_name(row_checksums: RowChecksumMode) -> &'static str {
    match row_checksums {
        RowChecksumMode::Disabled => "none",
        RowChecksumMode::Crc32c => "crc32c",
    }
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
            "--sqlite-row-checksums".to_string(),
            "crc32c".to_string(),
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
                row_checksums: RowChecksumMode::Crc32c,
                log_level: LogLevel::Info,
                log_format: LogFormat::Text,
                log_file: None,
                observability: ObservabilityMode::Basic,
                event_buffer: 10_000,
                admin_api: false,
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
                row_checksums: RowChecksumMode::Disabled,
                log_level: LogLevel::Info,
                log_format: LogFormat::Text,
                log_file: None,
                observability: ObservabilityMode::Basic,
                event_buffer: 10_000,
                admin_api: false,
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
        assert!(help.contains("--sqlite-row-checksums"));
        assert!(help.contains("--admin-api"));
        assert!(help.contains("--observability"));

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
            "crc32c",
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
        assert!(banner.contains("Checksums:  crc32c"));
        assert!(banner.contains("Compat:     aws-sdk"));
    }

    #[test]
    fn parses_observability_cli_options() {
        let command = Command::parse([
            "serve".to_string(),
            "--log-level".to_string(),
            "debug".to_string(),
            "--log-format".to_string(),
            "json".to_string(),
            "--log-file".to_string(),
            "events.jsonl".to_string(),
            "--observability".to_string(),
            "full".to_string(),
            "--event-buffer".to_string(),
            "256".to_string(),
            "--admin-api".to_string(),
        ])
        .unwrap();

        let Command::Serve(cli) = command else {
            panic!("expected serve command");
        };
        assert_eq!(cli.log_level, LogLevel::Debug);
        assert_eq!(cli.log_format, LogFormat::Json);
        assert_eq!(cli.log_file.as_deref(), Some("events.jsonl"));
        assert_eq!(cli.observability, ObservabilityMode::Full);
        assert_eq!(cli.event_buffer, 256);
        assert!(cli.admin_api);
    }
}
