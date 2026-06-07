use std::env;
use std::error::Error;
use std::process::ExitCode;

use rustdb_engine::Engine;
use rustdb_http::{CompatMode, HttpConfig, local_addr, serve};
use rustdb_storage_memory::MemoryStorage;
use rustdb_storage_sqlite::SqliteStorage;
use tokio::net::TcpListener;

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
    let cli = Cli::parse(env::args().skip(1))?;
    let addr = local_addr(&cli.host, cli.port)?;
    let listener = TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    let config = HttpConfig { compat: cli.compat };

    if let Some(db_path) = cli.db_path {
        let engine = Engine::new(SqliteStorage::open(&db_path)?);
        tracing::info!(
            %actual_addr,
            compat = ?cli.compat,
            db_path,
            "rustdb-server listening with sqlite storage"
        );
        serve(listener, engine, config).await?;
    } else {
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
}

impl Cli {
    fn parse<I>(args: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = String>,
    {
        let mut args = args.into_iter();
        let Some(command) = args.next() else {
            return Ok(Self::default());
        };

        if command != "serve" {
            return Err(format!("Unknown command: {command}\n{}", usage()));
        }

        let mut cli = Self::default();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--host" => {
                    cli.host = args
                        .next()
                        .ok_or_else(|| format!("--host requires a value\n{}", usage()))?;
                }
                "--port" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--port requires a value\n{}", usage()))?;
                    cli.port = value
                        .parse()
                        .map_err(|error| format!("Invalid --port value {value:?}: {error}"))?;
                }
                "--compat" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--compat requires a value\n{}", usage()))?;
                    cli.compat = CompatMode::from_name(&value)
                        .ok_or_else(|| format!("Invalid --compat value {value:?}\n{}", usage()))?;
                }
                "--db-path" => {
                    cli.db_path = Some(
                        args.next()
                            .ok_or_else(|| format!("--db-path requires a value\n{}", usage()))?,
                    );
                }
                "--help" | "-h" => return Err(usage().to_string()),
                other => return Err(format!("Unknown argument: {other}\n{}", usage())),
            }
        }

        Ok(cli)
    }
}

impl Default for Cli {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8002,
            compat: CompatMode::AwsSdk,
            db_path: None,
        }
    }
}

fn usage() -> &'static str {
    "usage: rustdb-server serve --host 127.0.0.1 --port 8002 [--compat aws-sdk|fast-tests] [--db-path data.sqlite]"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_requested_cli_shape() {
        let cli = Cli::parse([
            "serve".to_string(),
            "--host".to_string(),
            "127.0.0.1".to_string(),
            "--port".to_string(),
            "8002".to_string(),
            "--compat".to_string(),
            "fast-tests".to_string(),
            "--db-path".to_string(),
            "data.sqlite".to_string(),
        ])
        .unwrap();

        assert_eq!(
            cli,
            Cli {
                host: "127.0.0.1".to_string(),
                port: 8002,
                compat: CompatMode::FastTests,
                db_path: Some("data.sqlite".to_string()),
            }
        );
    }

    #[test]
    fn defaults_to_strict_local_sdk_mode() {
        assert_eq!(
            Cli::parse(Vec::<String>::new()).unwrap(),
            Cli {
                host: "127.0.0.1".to_string(),
                port: 8002,
                compat: CompatMode::AwsSdk,
                db_path: None,
            }
        );
    }
}
