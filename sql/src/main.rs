// SPDX-License-Identifier: AGPL-3.0-only
//! CLI entry point for `tsdb-sql`: PostgreSQL wire-protocol SQL server for `tsdb`.

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use tracing_subscriber::EnvFilter;
use tsdb_sql::{BackendSource, SqlServer, TsdbConfig};

#[derive(Debug, Parser)]
#[command(
    name = "tsdb-sql",
    version,
    about = "PostgreSQL-compatible SQL server for tsdb (Apache DataFusion + pgwire)"
)]
struct Cli {
    /// tsdbd address or comma-separated cluster seed list (host:port[,host2:port2,...])
    #[arg(long, env = "TSDB_ADDR", default_value = "127.0.0.1:7070")]
    tsdb: String,

    /// TCP listen address for PostgreSQL wire-protocol clients
    #[arg(long, env = "TSDB_SQL_LISTEN", default_value = "127.0.0.1:5432")]
    listen: String,

    /// Optional static tsdb username (omit for PostgreSQL startup user/password passthrough or --no-auth)
    #[arg(long, env = "TSDB_USER")]
    user: Option<String>,

    /// Optional static tsdb password (prefer TSDB_PASSWORD env var or --password-file over argv)
    #[arg(long, env = "TSDB_PASSWORD", conflicts_with = "password_file")]
    password: Option<String>,

    /// Read static tsdb password from the first line of FILE (requires --user)
    #[arg(long, env = "TSDB_PASSWORD_FILE")]
    password_file: Option<PathBuf>,

    /// Skip PostgreSQL client password verification when --user is configured (loopback --listen only)
    #[arg(long, default_value_t = false)]
    trust_local: bool,

    /// Connection timeout to tsdbd in seconds
    #[arg(long, default_value_t = 10)]
    connect_timeout_s: u64,

    /// Series metadata cache TTL in seconds
    #[arg(long, default_value_t = 5)]
    cache_ttl_s: u64,
}

fn read_password_file(path: &PathBuf) -> Result<String, Box<dyn std::error::Error>> {
    let raw = std::fs::read_to_string(path)?;
    let line = raw.lines().next().unwrap_or("").trim_end_matches('\r');
    Ok(line.to_owned())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let cli = Cli::parse();
    let password = match (cli.password, cli.password_file) {
        (Some(p), _) => Some(p),
        (None, Some(path)) => Some(read_password_file(&path)?),
        (None, None) => None,
    };

    let mut cfg = TsdbConfig::new(&cli.tsdb)
        .with_credentials(cli.user, password)
        .with_trust_local(cli.trust_local);
    cfg.connect_timeout = Duration::from_secs(cli.connect_timeout_s);
    cfg.cache_ttl = Duration::from_secs(cli.cache_ttl_s);

    let server = SqlServer::bind(&cli.listen, BackendSource::Dynamic(cfg)).await?;
    server
        .serve(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
