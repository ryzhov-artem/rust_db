use std::env;
use std::error::Error;
use std::fs;
use std::net::SocketAddr;
use std::process::ExitCode;

use rustdb_node::{NodeConfig, serve};
use rustdb_storage_sqlite::SqliteStorage;
use tokio::net::TcpListener;

const DEFAULT_BIND: &str = "127.0.0.1:9001";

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
    if cli.storage != "sqlite" {
        return Err("rustdb-node v1 supports only --storage sqlite".into());
    }

    let db_path = cli
        .db_path
        .as_deref()
        .ok_or("--db-path is required for rustdb-node sqlite storage")?;
    let token = read_token(cli.token_file.as_deref())?;
    let bind: SocketAddr = cli.bind.parse()?;
    let listener = TcpListener::bind(bind).await?;
    let actual_addr = listener.local_addr()?;
    let storage = SqliteStorage::open(db_path)?;
    let config = NodeConfig::sqlite(cli.node_id, token);

    println!(
        "rustdb-node {}\nNode:      {}\nListening: http://{}\nStorage:   sqlite\nDatabase:  {}\nAuth:      {}",
        env!("CARGO_PKG_VERSION"),
        config.node_id,
        actual_addr,
        db_path,
        if config.token.is_some() {
            "bearer-token"
        } else {
            "none"
        }
    );
    serve(listener, storage, config).await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cli {
    node_id: String,
    bind: String,
    storage: String,
    db_path: Option<String>,
    token_file: Option<String>,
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
            return Ok(Self::Help);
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
                "--node-id" => {
                    cli.node_id = args
                        .next()
                        .ok_or_else(|| format!("--node-id requires a value\n{}", help_text()))?;
                }
                "--bind" => {
                    cli.bind = args
                        .next()
                        .ok_or_else(|| format!("--bind requires a value\n{}", help_text()))?;
                }
                "--storage" => {
                    cli.storage = args
                        .next()
                        .ok_or_else(|| format!("--storage requires a value\n{}", help_text()))?;
                }
                "--db-path" => {
                    cli.db_path =
                        Some(args.next().ok_or_else(|| {
                            format!("--db-path requires a value\n{}", help_text())
                        })?);
                }
                "--token-file" => {
                    cli.token_file = Some(args.next().ok_or_else(|| {
                        format!("--token-file requires a value\n{}", help_text())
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
            node_id: "node-a".to_string(),
            bind: DEFAULT_BIND.to_string(),
            storage: "sqlite".to_string(),
            db_path: None,
            token_file: None,
        }
    }
}

fn read_token(path: Option<&str>) -> Result<Option<String>, Box<dyn Error>> {
    let Some(path) = path else {
        return Ok(None);
    };
    let token = fs::read_to_string(path)?.trim().to_string();
    if token.is_empty() {
        return Err("--token-file must not be empty".into());
    }
    Ok(Some(token))
}

fn version_text() -> String {
    format!("rustdb-node {}", env!("CARGO_PKG_VERSION"))
}

fn help_text() -> String {
    format!(
        "\
rustdb-node {}
Internal RustDB storage-node service

Usage:
  rustdb-node serve --db-path node.sqlite [--node-id node-a] [--bind 127.0.0.1:9001]
                    [--storage sqlite] [--token-file node-token]
  rustdb-node --help
  rustdb-node --version

Commands:
  serve      Start the internal storage-node HTTP server
  help       Print this help
  version    Print version

Options:
  --node-id     Stable node identifier, default node-a
  --bind        Bind address, default 127.0.0.1:9001
  --storage     Storage backend, v1 supports sqlite
  --db-path     SQLite database path
  --token-file  Optional Bearer token file for internal routes
",
        env!("CARGO_PKG_VERSION")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_node_cli() {
        let parsed = Command::parse([
            "serve".to_string(),
            "--node-id".to_string(),
            "vps-sqlite-1".to_string(),
            "--bind".to_string(),
            "127.0.0.1:9001".to_string(),
            "--storage".to_string(),
            "sqlite".to_string(),
            "--db-path".to_string(),
            "node.sqlite".to_string(),
            "--token-file".to_string(),
            "node-token".to_string(),
        ])
        .unwrap();
        assert_eq!(
            parsed,
            Command::Serve(Cli {
                node_id: "vps-sqlite-1".to_string(),
                bind: "127.0.0.1:9001".to_string(),
                storage: "sqlite".to_string(),
                db_path: Some("node.sqlite".to_string()),
                token_file: Some("node-token".to_string()),
            })
        );
    }

    #[test]
    fn help_and_version_are_short() {
        assert!(help_text().contains("rustdb-node serve"));
        assert_eq!(
            version_text(),
            format!("rustdb-node {}", env!("CARGO_PKG_VERSION"))
        );
    }
}
