// SPDX-License-Identifier: AGPL-3.0-only
//! Command-line argument and environment variable configuration for `tsdb-mcp`.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

/// Default `tsdbd` address when neither `--addr` nor `TSDB_ADDR` is provided.
pub const DEFAULT_ADDR: &str = "127.0.0.1:7070";

/// Default per-request network timeout in milliseconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;

/// Transport mode for the MCP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transport {
    /// Standard JSON-RPC 2.0 over stdin/stdout (default, for Claude Desktop, Cursor, Antigravity).
    Stdio,
    /// Lightweight HTTP Streamable + SSE MCP server bound to the given `host:port`.
    Http(String),
}

/// Parsed runtime configuration for `tsdb-mcp`.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// Single `host:port` or comma-separated cluster seed list (`--addr` / `TSDB_ADDR`).
    pub addr: String,
    /// Optional login username (`--user` / `TSDB_USER`).
    pub user: Option<String>,
    /// Optional login password from `TSDB_PASSWORD` (never accepted on argv).
    pub password: Option<String>,
    /// Optional path to a file containing the login password (`--password-file` / `TSDB_PASSWORD_FILE`).
    pub password_file: Option<PathBuf>,
    /// Safety guard: when `true` (the default), mutating tools are disabled unless `--allow-write` is set.
    pub read_only: bool,
    /// Network timeout for `tsdbd` operations (`--timeout-ms` / `TSDB_TIMEOUT_MS`).
    pub timeout: Duration,
    /// Server transport mode (`stdio` or `--http HOST:PORT`).
    pub transport: Transport,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("addr", &self.addr)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("password_file", &self.password_file)
            .field("read_only", &self.read_only)
            .field("timeout", &self.timeout)
            .field("transport", &self.transport)
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            addr: DEFAULT_ADDR.to_string(),
            user: None,
            password: None,
            password_file: None,
            read_only: true,
            timeout: Duration::from_millis(DEFAULT_TIMEOUT_MS),
            transport: Transport::Stdio,
        }
    }
}

/// Outcome of CLI argument parsing when execution should stop early (`--help` or `--version`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    /// Run the MCP server with the parsed configuration.
    Run(Config),
    /// Print help text to stdout and exit 0.
    Help(String),
    /// Print version string to stdout and exit 0.
    Version(String),
}

/// Error returned when CLI flags or environment variables are malformed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliError(pub String);

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CliError {}

/// Returns the formatted CLI help text.
pub fn help_text() -> String {
    format!(
        "tsdb-mcp {} - Model Context Protocol (MCP) server for tsdb\n\
         \n\
         USAGE:\n\
             tsdb-mcp [OPTIONS]\n\
         \n\
         OPTIONS:\n\
             --addr <ADDR>           tsdbd address or comma-separated cluster seed list\n\
                                     [env: TSDB_ADDR] [default: {DEFAULT_ADDR}]\n\
             --user <USER>           Username for tsdbd SCRAM-SHA-256 authentication\n\
                                     [env: TSDB_USER]\n\
             --password-file <PATH>  File containing the login password (passwords are\n\
                                     never accepted on argv; or set TSDB_PASSWORD)\n\
                                     [env: TSDB_PASSWORD_FILE]\n\
             --read-only             Disable mutating MCP tools (default safety guard)\n\
             --allow-write           Enable mutating MCP tools (create_series, insert_points,\n\
                                     increment_counter, set_retention)\n\
                                     [env: TSDB_MCP_ALLOW_WRITE=1]\n\
             --http <HOST:PORT>      Serve MCP over HTTP/SSE instead of stdio\n\
             --timeout-ms <MS>       Request timeout in milliseconds [env: TSDB_TIMEOUT_MS]\n\
                                     [default: {DEFAULT_TIMEOUT_MS}]\n\
             -V, --version           Print version information\n\
             -h, --help              Print this help message\n",
        env!("CARGO_PKG_VERSION")
    )
}

/// Returns the formatted `--version` line.
pub fn version_text() -> String {
    format!("tsdb-mcp {}", env!("CARGO_PKG_VERSION"))
}

/// Parses CLI arguments using the current process environment.
pub fn parse_env_args() -> Result<CliAction, CliError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    parse_args(&args, |k| std::env::var(k).ok())
}

/// Parses CLI arguments with an injected environment lookup (for deterministic unit tests).
pub fn parse_args<F>(args: &[String], env: F) -> Result<CliAction, CliError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut cfg = Config::default();

    if let Some(addr) = env("TSDB_ADDR").filter(|s| !s.trim().is_empty()) {
        cfg.addr = addr.trim().to_string();
    }
    if let Some(user) = env("TSDB_USER").filter(|s| !s.is_empty()) {
        cfg.user = Some(user);
    }
    if let Some(password) = env("TSDB_PASSWORD")
        && !password.is_empty()
    {
        cfg.password = Some(password);
    }
    if let Some(path) = env("TSDB_PASSWORD_FILE").filter(|s| !s.trim().is_empty()) {
        cfg.password_file = Some(PathBuf::from(path.trim()));
    }
    if let Some(raw) = env("TSDB_TIMEOUT_MS").filter(|s| !s.trim().is_empty()) {
        let ms: u64 = raw
            .trim()
            .parse()
            .map_err(|_| CliError(format!("invalid TSDB_TIMEOUT_MS {raw:?}: expected positive integer ms")))?;
        if ms == 0 {
            return Err(CliError("TSDB_TIMEOUT_MS must be > 0".to_string()));
        }
        cfg.timeout = Duration::from_millis(ms);
    }
    if let Some(raw) = env("TSDB_MCP_ALLOW_WRITE").filter(|s| !s.trim().is_empty()) {
        cfg.read_only = !parse_env_bool(&raw)
            .ok_or_else(|| CliError(format!("invalid TSDB_MCP_ALLOW_WRITE {raw:?}: expected true/false/1/0")))?;
    }

    let mut saw_read_only = false;
    let mut saw_allow_write = false;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        let (flag, inline_val) = match arg.split_once('=') {
            Some((k, v)) if k.starts_with("--") => (k, Some(v)),
            _ => (arg, None),
        };
        let next_val = |i: &mut usize, name: &str| -> Result<String, CliError> {
            if let Some(v) = inline_val {
                return Ok(v.to_string());
            }
            *i += 1;
            args.get(*i).cloned().ok_or_else(|| CliError(format!("missing value for {name}")))
        };

        match flag {
            "-h" | "--help" => return Ok(CliAction::Help(help_text())),
            "-V" | "--version" => return Ok(CliAction::Version(version_text())),
            "--addr" => {
                let v = next_val(&mut i, "--addr")?;
                if v.trim().is_empty() {
                    return Err(CliError("--addr must not be empty".to_string()));
                }
                cfg.addr = v.trim().to_string();
            }
            "--user" => {
                let v = next_val(&mut i, "--user")?;
                if v.is_empty() {
                    return Err(CliError("--user must not be empty".to_string()));
                }
                cfg.user = Some(v);
            }
            "--password-file" => {
                let v = next_val(&mut i, "--password-file")?;
                if v.trim().is_empty() {
                    return Err(CliError("--password-file must not be empty".to_string()));
                }
                cfg.password_file = Some(PathBuf::from(v.trim()));
                cfg.password = None;
            }
            "--password" => {
                return Err(CliError(
                    "--password is not accepted on the command line (visible in process listings); use --password-file or TSDB_PASSWORD"
                        .to_string(),
                ));
            }
            "--read-only" => {
                if inline_val.is_some() {
                    return Err(CliError("--read-only does not take a value".to_string()));
                }
                saw_read_only = true;
                cfg.read_only = true;
            }
            "--allow-write" => {
                if inline_val.is_some() {
                    return Err(CliError("--allow-write does not take a value".to_string()));
                }
                saw_allow_write = true;
                cfg.read_only = false;
            }
            "--http" => {
                let v = next_val(&mut i, "--http")?;
                if v.trim().is_empty() {
                    return Err(CliError("--http must not be empty (expected HOST:PORT)".to_string()));
                }
                cfg.transport = Transport::Http(v.trim().to_string());
            }
            "--timeout-ms" => {
                let v = next_val(&mut i, "--timeout-ms")?;
                let ms: u64 = v
                    .trim()
                    .parse()
                    .map_err(|_| CliError(format!("invalid --timeout-ms {v:?}: expected positive integer ms")))?;
                if ms == 0 {
                    return Err(CliError("--timeout-ms must be > 0".to_string()));
                }
                cfg.timeout = Duration::from_millis(ms);
            }
            other => {
                return Err(CliError(format!("unknown argument {other:?} (try --help)")));
            }
        }
        i += 1;
    }

    if saw_read_only && saw_allow_write {
        return Err(CliError("--read-only and --allow-write cannot both be specified".to_string()));
    }
    if (cfg.password.is_some() || cfg.password_file.is_some()) && cfg.user.is_none() {
        return Err(CliError("--password-file / TSDB_PASSWORD requires --user / TSDB_USER".to_string()));
    }

    Ok(CliAction::Run(cfg))
}

fn parse_env_bool(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| (*x).to_string()).collect()
    }

    #[test]
    fn defaults_are_read_only_and_localhost() {
        let act = parse_args(&[], |_| None).unwrap();
        let CliAction::Run(cfg) = act else { panic!("expected Run") };
        assert_eq!(cfg.addr, "127.0.0.1:7070");
        assert!(cfg.read_only);
        assert_eq!(cfg.user, None);
        assert_eq!(cfg.password, None);
        assert_eq!(cfg.password_file, None);
        assert_eq!(cfg.transport, Transport::Stdio);
    }

    #[test]
    fn env_vars_and_flag_overrides() {
        let act = parse_args(&s(&["--addr", "n1:7070,n2:7070", "--allow-write"]), |k| match k {
            "TSDB_ADDR" => Some("old:7070".into()),
            "TSDB_USER" => Some("alice".into()),
            "TSDB_PASSWORD" => Some("secret".into()),
            "TSDB_TIMEOUT_MS" => Some("5000".into()),
            _ => None,
        })
        .unwrap();
        let CliAction::Run(cfg) = act else { panic!("expected Run") };
        assert_eq!(cfg.addr, "n1:7070,n2:7070");
        assert_eq!(cfg.user.as_deref(), Some("alice"));
        assert_eq!(cfg.password.as_deref(), Some("secret"));
        assert!(!cfg.read_only);
        assert_eq!(cfg.timeout, Duration::from_millis(5000));
        // Debug formatting must never leak plaintext password
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("secret"));
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn password_on_argv_rejected_and_password_file_accepted() {
        let err = parse_args(&s(&["--user", "alice", "--password", "secret"]), |_| None).unwrap_err();
        assert!(err.0.contains("--password-file"));

        let act = parse_args(&s(&["--user", "alice", "--password-file", "/run/secrets/tsdb.pw"]), |_| None).unwrap();
        let CliAction::Run(cfg) = act else { panic!("expected Run") };
        assert_eq!(cfg.password_file, Some(PathBuf::from("/run/secrets/tsdb.pw")));
    }

    #[test]
    fn read_only_and_allow_write_conflict() {
        let err = parse_args(&s(&["--read-only", "--allow-write"]), |_| None).unwrap_err();
        assert!(err.0.contains("cannot both"));
    }

    #[test]
    fn read_only_flag_overrides_env_allow_write() {
        let act = parse_args(&s(&["--read-only"]), |k| match k {
            "TSDB_MCP_ALLOW_WRITE" => Some("1".into()),
            _ => None,
        })
        .unwrap();
        let CliAction::Run(cfg) = act else { panic!("expected Run") };
        assert!(cfg.read_only);
    }

    #[test]
    fn http_transport_and_inline_equals() {
        let act = parse_args(&s(&["--http=127.0.0.1:8088", "--timeout-ms=1500"]), |_| None).unwrap();
        let CliAction::Run(cfg) = act else { panic!("expected Run") };
        assert_eq!(cfg.transport, Transport::Http("127.0.0.1:8088".into()));
        assert_eq!(cfg.timeout, Duration::from_millis(1500));
    }

    #[test]
    fn password_without_user_rejected() {
        let err = parse_args(&s(&["--password-file", "/tmp/pw"]), |_| None).unwrap_err();
        assert!(err.0.contains("requires --user"));
    }

    #[test]
    fn help_and_version_actions() {
        assert!(matches!(parse_args(&s(&["--help"]), |_| None).unwrap(), CliAction::Help(_)));
        assert!(matches!(parse_args(&s(&["--version"]), |_| None).unwrap(), CliAction::Version(_)));
    }
}
