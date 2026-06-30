use std::error::Error;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde_json::{Value, json};

#[derive(Debug, Parser)]
#[command(
    name = "rustdbctl",
    version,
    about = "Small admin CLI for RustDB observability endpoints"
)]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:8002")]
    endpoint: String,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Health,
    Metrics,
    Events {
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    Sqlite {
        #[command(subcommand)]
        command: SqliteCommand,
    },
}

#[derive(Debug, Subcommand)]
enum SqliteCommand {
    EnableRowChecksums {
        #[arg(long)]
        db_path: PathBuf,
        #[arg(long)]
        backup: PathBuf,
    },
}

fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let value = match cli.command {
        Command::Health => get_json(&cli.endpoint, "/_rustdb/admin/health")?,
        Command::Metrics => get_json(&cli.endpoint, "/_rustdb/admin/metrics")?,
        Command::Events { limit } => get_json(
            &cli.endpoint,
            &format!("/_rustdb/admin/events?limit={limit}"),
        )?,
        Command::Sqlite {
            command: SqliteCommand::EnableRowChecksums { db_path, backup },
        } => {
            let report = rustdb_storage_sqlite::enable_row_checksums(&db_path, &backup)?;
            json!({
                "status": "ok",
                "operation": "sqlite.enable_row_checksums",
                "db_path": report.db_path,
                "backup_path": report.backup_path,
                "tables": report.tables,
                "base_rows": report.base_rows,
                "index_rows": report.index_rows,
            })
        }
    };
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn get_json(endpoint: &str, path: &str) -> Result<Value, Box<dyn Error>> {
    let endpoint = parse_http_endpoint(endpoint)?;
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n\r\n",
        endpoint.host_header
    );
    stream.write_all(request.as_bytes())?;

    let mut raw = String::new();
    stream.read_to_string(&mut raw)?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or("invalid HTTP response from RustDB admin endpoint")?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or("invalid HTTP status from RustDB admin endpoint")?;
    if !(200..300).contains(&status) {
        return Err(format!("RustDB admin endpoint returned HTTP {status}: {body}").into());
    }
    Ok(serde_json::from_str(body)?)
}

#[derive(Debug)]
struct HttpEndpoint {
    host: String,
    port: u16,
    host_header: String,
}

fn parse_http_endpoint(endpoint: &str) -> Result<HttpEndpoint, Box<dyn Error>> {
    let endpoint = endpoint
        .strip_prefix("http://")
        .ok_or("rustdbctl currently supports http:// endpoints only")?
        .trim_end_matches('/');
    let (host, port) = match endpoint.rsplit_once(':') {
        Some((host, port)) => (host, port.parse()?),
        None => (endpoint, 80),
    };
    Ok(HttpEndpoint {
        host: host.to_string(),
        port,
        host_header: endpoint.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_http_port() {
        let endpoint = parse_http_endpoint("http://127.0.0.1").expect("endpoint");
        assert_eq!(endpoint.host, "127.0.0.1");
        assert_eq!(endpoint.port, 80);
        assert_eq!(endpoint.host_header, "127.0.0.1");
    }

    #[test]
    fn parses_explicit_port_and_trailing_slash() {
        let endpoint = parse_http_endpoint("http://localhost:8002/").expect("endpoint");
        assert_eq!(endpoint.host, "localhost");
        assert_eq!(endpoint.port, 8002);
        assert_eq!(endpoint.host_header, "localhost:8002");
    }

    #[test]
    fn rejects_non_http_endpoint() {
        let err = parse_http_endpoint("https://localhost:8002").expect_err("should reject https");
        assert!(err.to_string().contains("http:// endpoints only"));
    }

    #[test]
    fn parses_sqlite_enable_row_checksums_command() {
        let cli = Cli::try_parse_from([
            "rustdbctl",
            "sqlite",
            "enable-row-checksums",
            "--db-path",
            "data/rustdb.sqlite",
            "--backup",
            "data/rustdb-before-checksums.sqlite",
        ])
        .unwrap();

        let Command::Sqlite {
            command: SqliteCommand::EnableRowChecksums { db_path, backup },
        } = cli.command
        else {
            panic!("expected sqlite enable-row-checksums command");
        };
        assert_eq!(db_path, PathBuf::from("data/rustdb.sqlite"));
        assert_eq!(backup, PathBuf::from("data/rustdb-before-checksums.sqlite"));
    }
}
