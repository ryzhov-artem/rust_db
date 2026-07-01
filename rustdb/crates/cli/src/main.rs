use std::error::Error;
use std::hint::black_box;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Instant;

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
    Checksum {
        #[command(subcommand)]
        command: ChecksumCommand,
    },
    Sqlite {
        #[command(subcommand)]
        command: SqliteCommand,
    },
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
}

#[derive(Debug, Subcommand)]
enum ChecksumCommand {
    Backend,
    Status,
    Crc32c {
        #[arg(long)]
        string: Option<String>,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long)]
        stdin: bool,
    },
    Bench {
        #[arg(long, default_value_t = 1024 * 1024)]
        size: usize,
        #[arg(long, default_value_t = 1000)]
        iterations: usize,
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
    Checksum {
        #[command(subcommand)]
        command: SqliteChecksumCommand,
    },
}

#[derive(Debug, Subcommand)]
enum SqliteChecksumCommand {
    Enable {
        #[arg(long)]
        db_path: PathBuf,
        #[arg(long)]
        backup: PathBuf,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        yes: bool,
        #[arg(long)]
        require_stopped_check: bool,
    },
    Status {
        #[arg(long)]
        db_path: PathBuf,
    },
    Verify {
        #[arg(long)]
        db_path: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum SnapshotCommand {
    Verify {
        #[arg(long)]
        path: PathBuf,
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
        Command::Checksum { command } => match command {
            ChecksumCommand::Backend => checksum_backend_json(),
            ChecksumCommand::Status => get_json(&cli.endpoint, "/_rustdb/admin/checksum")?,
            ChecksumCommand::Crc32c {
                string,
                file,
                stdin,
            } => checksum_crc32c_json(string, file, stdin)?,
            ChecksumCommand::Bench { size, iterations } => checksum_bench_json(size, iterations),
        },
        Command::Sqlite { command } => match command {
            SqliteCommand::EnableRowChecksums { db_path, backup } => {
                sqlite_checksum_enable_json(db_path, backup, false, true, false)?
            }
            SqliteCommand::Checksum { command } => match command {
                SqliteChecksumCommand::Enable {
                    db_path,
                    backup,
                    dry_run,
                    yes,
                    require_stopped_check,
                } => sqlite_checksum_enable_json(
                    db_path,
                    backup,
                    dry_run,
                    yes,
                    require_stopped_check,
                )?,
                SqliteChecksumCommand::Status { db_path } => sqlite_checksum_status_json(db_path)?,
                SqliteChecksumCommand::Verify { db_path } => sqlite_checksum_verify_json(db_path)?,
            },
        },
        Command::Snapshot { command } => match command {
            SnapshotCommand::Verify { path } => snapshot_verify_json(path)?,
        },
    };
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn checksum_backend_json() -> Value {
    json!({
        "algorithm": "crc32c",
        "backend": rustdb_checksum::backend_name(),
        "environment_override": rustdb_checksum::environment_override(),
        "target_arch": rustdb_checksum::target_arch(),
        "hardware_crc_detected": rustdb_checksum::hardware_crc_detected(),
    })
}

fn checksum_crc32c_json(
    string: Option<String>,
    file: Option<PathBuf>,
    stdin: bool,
) -> Result<Value, Box<dyn Error>> {
    let (input, bytes) = checksum_input(string, file, stdin)?;
    let crc32c = rustdb_checksum::crc32c(&bytes);
    Ok(json!({
        "algorithm": "crc32c",
        "backend": rustdb_checksum::backend_name(),
        "input": input,
        "size_bytes": bytes.len(),
        "crc32c_hex": format!("{crc32c:08x}"),
        "crc32c_u32": crc32c,
    }))
}

fn checksum_input(
    string: Option<String>,
    file: Option<PathBuf>,
    stdin: bool,
) -> Result<(&'static str, Vec<u8>), Box<dyn Error>> {
    let selected = usize::from(string.is_some()) + usize::from(file.is_some()) + usize::from(stdin);
    if selected != 1 {
        return Err("checksum crc32c requires exactly one of --string, --file, or --stdin".into());
    }
    if let Some(value) = string {
        return Ok(("string", value.into_bytes()));
    }
    if let Some(path) = file {
        return Ok(("file", std::fs::read(path)?));
    }

    let mut bytes = Vec::new();
    std::io::stdin().read_to_end(&mut bytes)?;
    Ok(("stdin", bytes))
}

fn checksum_bench_json(size: usize, iterations: usize) -> Value {
    let data = checksum_test_data(size);
    let started = Instant::now();
    let mut checksum = 0u32;
    for _ in 0..iterations {
        checksum = checksum.wrapping_add(rustdb_checksum::crc32c(black_box(&data)));
    }
    let elapsed = started.elapsed();
    let bytes = size as f64 * iterations as f64;
    let throughput_mib_s = if elapsed.is_zero() {
        0.0
    } else {
        bytes / elapsed.as_secs_f64() / 1024.0 / 1024.0
    };
    json!({
        "algorithm": "crc32c",
        "backend": rustdb_checksum::backend_name(),
        "size_bytes": size,
        "iterations": iterations,
        "crc32c_accumulator_hex": format!("{checksum:08x}"),
        "elapsed_ms": elapsed.as_secs_f64() * 1000.0,
        "throughput_mib_s": throughput_mib_s,
    })
}

fn checksum_test_data(size: usize) -> Vec<u8> {
    let mut data = vec![0u8; size];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(31).wrapping_add(17);
    }
    data
}

fn sqlite_checksum_enable_json(
    db_path: PathBuf,
    backup: PathBuf,
    dry_run: bool,
    yes: bool,
    require_stopped_check: bool,
) -> Result<Value, Box<dyn Error>> {
    if dry_run {
        let status = rustdb_storage_sqlite::row_checksum_status(&db_path)?;
        return Ok(json!({
            "status": "ok",
            "operation": "sqlite.checksum.enable",
            "dry_run": true,
            "db_path": db_path,
            "backup_path": backup,
            "row_checksums": status.row_checksums,
            "tables": status.tables,
            "base_rows": status.base_rows,
            "index_rows": status.index_rows,
            "has_checksum_columns": status.has_checksum_columns,
            "backup_exists": backup.exists(),
            "would_enable_row_checksums": status.row_checksums != "crc32c",
        }));
    }

    if !yes {
        return Err("sqlite checksum enable requires --yes unless --dry-run is used".into());
    }
    if require_stopped_check {
        rustdb_storage_sqlite::ensure_database_can_be_migrated_exclusively(&db_path)?;
    }
    let report = rustdb_storage_sqlite::enable_row_checksums(&db_path, &backup)?;
    Ok(json!({
        "status": "ok",
        "operation": "sqlite.checksum.enable",
        "dry_run": false,
        "db_path": report.db_path,
        "backup_path": report.backup_path,
        "tables": report.tables,
        "base_rows": report.base_rows,
        "index_rows": report.index_rows,
    }))
}

fn sqlite_checksum_status_json(db_path: PathBuf) -> Result<Value, Box<dyn Error>> {
    let report = rustdb_storage_sqlite::row_checksum_status(&db_path)?;
    Ok(json!({
        "db_path": report.db_path,
        "row_checksums": report.row_checksums,
        "tables": report.tables,
        "base_rows": report.base_rows,
        "index_rows": report.index_rows,
        "has_checksum_columns": report.has_checksum_columns,
    }))
}

fn sqlite_checksum_verify_json(db_path: PathBuf) -> Result<Value, Box<dyn Error>> {
    let report = rustdb_storage_sqlite::verify_row_checksums(&db_path)?;
    let mismatches = report
        .mismatches
        .into_iter()
        .map(|mismatch| {
            json!({
                "table": mismatch.table,
                "index": mismatch.index,
                "kind": mismatch.kind,
                "column": mismatch.column,
                "message": mismatch.message,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "status": if mismatches.is_empty() { "ok" } else { "error" },
        "db_path": report.db_path,
        "row_checksums": report.row_checksums,
        "tables": report.tables,
        "base_rows_verified": report.base_rows_verified,
        "index_rows_verified": report.index_rows_verified,
        "mismatches": mismatches,
    }))
}

fn snapshot_verify_json(path: PathBuf) -> Result<Value, Box<dyn Error>> {
    let report = rustdb_storage_sqlite::verify_snapshot(&path)?;
    Ok(json!({
        "status": "ok",
        "path": report.path,
        "manifest": report.manifest,
        "format": report.format,
        "size_bytes": report.size_bytes,
        "crc32c": report.crc32c,
    }))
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

    #[test]
    fn parses_structured_sqlite_checksum_enable_command() {
        let cli = Cli::try_parse_from([
            "rustdbctl",
            "sqlite",
            "checksum",
            "enable",
            "--db-path",
            "data/rustdb.sqlite",
            "--backup",
            "data/rustdb-before-checksums.sqlite",
            "--dry-run",
        ])
        .unwrap();

        let Command::Sqlite {
            command:
                SqliteCommand::Checksum {
                    command:
                        SqliteChecksumCommand::Enable {
                            db_path,
                            backup,
                            dry_run,
                            yes,
                            require_stopped_check,
                        },
                },
        } = cli.command
        else {
            panic!("expected sqlite checksum enable command");
        };
        assert_eq!(db_path, PathBuf::from("data/rustdb.sqlite"));
        assert_eq!(backup, PathBuf::from("data/rustdb-before-checksums.sqlite"));
        assert!(dry_run);
        assert!(!yes);
        assert!(!require_stopped_check);
    }

    #[test]
    fn parses_sqlite_checksum_status_command() {
        let cli = Cli::try_parse_from([
            "rustdbctl",
            "sqlite",
            "checksum",
            "status",
            "--db-path",
            "data/rustdb.sqlite",
        ])
        .unwrap();

        let Command::Sqlite {
            command:
                SqliteCommand::Checksum {
                    command: SqliteChecksumCommand::Status { db_path },
                },
        } = cli.command
        else {
            panic!("expected sqlite checksum status command");
        };
        assert_eq!(db_path, PathBuf::from("data/rustdb.sqlite"));
    }

    #[test]
    fn structured_sqlite_checksum_enable_requires_yes() {
        let error = sqlite_checksum_enable_json(
            PathBuf::from("data/rustdb.sqlite"),
            PathBuf::from("data/rustdb-before-checksums.sqlite"),
            false,
            false,
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("requires --yes"));
    }

    #[test]
    fn parses_snapshot_verify_command() {
        let cli = Cli::try_parse_from([
            "rustdbctl",
            "snapshot",
            "verify",
            "--path",
            "snapshot.sqlite",
        ])
        .unwrap();

        let Command::Snapshot {
            command: SnapshotCommand::Verify { path },
        } = cli.command
        else {
            panic!("expected snapshot verify command");
        };
        assert_eq!(path, PathBuf::from("snapshot.sqlite"));
    }

    #[test]
    fn parses_checksum_backend_command() {
        let cli = Cli::try_parse_from(["rustdbctl", "checksum", "backend"]).unwrap();

        let Command::Checksum {
            command: ChecksumCommand::Backend,
        } = cli.command
        else {
            panic!("expected checksum backend command");
        };
    }

    #[test]
    fn parses_checksum_status_command() {
        let cli = Cli::try_parse_from(["rustdbctl", "checksum", "status"]).unwrap();

        let Command::Checksum {
            command: ChecksumCommand::Status,
        } = cli.command
        else {
            panic!("expected checksum status command");
        };
    }

    #[test]
    fn parses_checksum_crc32c_string_command() {
        let cli = Cli::try_parse_from(["rustdbctl", "checksum", "crc32c", "--string", "123456789"])
            .unwrap();

        let Command::Checksum {
            command:
                ChecksumCommand::Crc32c {
                    string,
                    file,
                    stdin,
                },
        } = cli.command
        else {
            panic!("expected checksum crc32c command");
        };
        assert_eq!(string.as_deref(), Some("123456789"));
        assert_eq!(file, None);
        assert!(!stdin);
    }

    #[test]
    fn rejects_multiple_checksum_inputs() {
        let error = checksum_input(Some("abc".to_string()), Some(PathBuf::from("file")), false)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires exactly one of --string, --file, or --stdin")
        );
    }

    #[test]
    fn checksum_crc32c_known_vector_json() {
        let value = checksum_crc32c_json(Some("123456789".to_string()), None, false).unwrap();
        assert_eq!(value["algorithm"], "crc32c");
        assert_eq!(value["crc32c_hex"], "e3069283");
        assert_eq!(value["crc32c_u32"], 3_808_858_755u64);
        assert_eq!(value["size_bytes"], 9);
    }
}
