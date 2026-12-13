// SPDX-License-Identifier: AGPL-3.0-only
//! PostgreSQL wire-protocol server (`pgwire`) backed by Apache DataFusion and `tsdb`.

use std::collections::HashMap;
use std::fmt::Debug;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::UInt64Array;
use datafusion::common::ParamValues;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use futures::{Sink, SinkExt, StreamExt, stream};
use pgwire::api::auth::{
    self, DefaultServerParameterProvider, ServerParameterProvider, StartupHandler,
};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::QueryParser;
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, ErrorHandler, METADATA_USER, PgWireConnectionState, PgWireServerHandlers, Type,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR, SEVERITY_FATAL};
use pgwire::messages::startup::Authentication;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::tokio::process_socket;
use tokio::net::TcpListener;
use tracing::{debug, info, warn};

use crate::backend::{BackendError, LiveTsdbBackend, TsdbBackend, TsdbConfig};
use crate::catalog::{SqlSession, build_session};
use crate::types::{arrow_schema_to_pg_fields, arrow_type_to_pg, encode_record_batch, extract_portal_params};

/// How each PostgreSQL client connection obtains its [`TsdbBackend`].
#[derive(Clone)]
pub enum BackendSource {
    /// Use a pre-built backend (e.g. `MemoryTsdbBackend` in tests or a shared pool).
    Fixed(Arc<dyn TsdbBackend>),
    /// Connect to `tsdbd` using `TsdbConfig`, with PostgreSQL startup user/password
    /// passthrough when no static credentials are configured and `tsdbd` requires auth.
    Dynamic(TsdbConfig),
}

impl Debug for BackendSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fixed(_) => f.write_str("BackendSource::Fixed(..)"),
            Self::Dynamic(c) => f.debug_tuple("BackendSource::Dynamic").field(&c.addr).finish(),
        }
    }
}

const SERVER_VERSION: &str = concat!("16.0 (tsdb-sql ", env!("CARGO_PKG_VERSION"), ")");

/// Per-session transaction state used to reject `ROLLBACK` after durable `INSERT`s.
#[derive(Debug, Default)]
struct TxState {
    in_tx: AtomicBool,
    wrote_in_tx: AtomicBool,
}

/// Constant-time byte slice comparison for credential checks.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

/// Server parameter provider reporting PostgreSQL 16 compatibility and `tsdb` defaults.
#[derive(Debug, Clone)]
struct TsdbServerParameters {
    inner: Arc<DefaultServerParameterProvider>,
}

impl Default for TsdbServerParameters {
    fn default() -> Self {
        let mut p = DefaultServerParameterProvider::default();
        p.server_version = SERVER_VERSION.to_owned();
        p.search_path = "tsdb, public".to_owned();
        p.time_zone = "UTC".to_owned();
        p.date_style = "ISO, MDY".to_owned();
        Self { inner: Arc::new(p) }
    }
}

impl ServerParameterProvider for TsdbServerParameters {
    fn server_parameters<C>(&self, client: &C) -> Option<HashMap<String, String>>
    where
        C: ClientInfo,
    {
        self.inner.server_parameters(client)
    }
}

/// Startup & authentication handler supporting both static CLI credentials and
/// PostgreSQL startup user/password passthrough to `tsdbd`.
#[derive(Debug)]
struct TsdbStartupHandler {
    source: BackendSource,
    params: TsdbServerParameters,
}

impl TsdbStartupHandler {
    fn new(source: BackendSource) -> Self {
        Self { source, params: TsdbServerParameters::default() }
    }
}

#[async_trait]
impl StartupHandler for TsdbStartupHandler {
    async fn on_startup<C>(&self, client: &mut C, message: PgWireFrontendMessage) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message {
            PgWireFrontendMessage::Startup(startup) => {
                auth::protocol_negotiation(client, &startup).await?;
                auth::save_startup_parameters_to_metadata(client, &startup);

                match &self.source {
                    BackendSource::Fixed(backend) => {
                        let session = build_session(Arc::clone(backend));
                        client.session_extensions().insert(session);
                        auth::finish_authentication(client, &self.params).await?;
                    }
                    BackendSource::Dynamic(cfg) => {
                        if cfg.user.is_some() {
                            if cfg.trust_local {
                                // Explicit --trust-local on loopback: connect with static CLI credentials.
                                match LiveTsdbBackend::connect(cfg.clone()).await {
                                    Ok(backend) => {
                                        client
                                            .session_extensions()
                                            .insert(build_session(Arc::new(backend) as Arc<dyn TsdbBackend>));
                                        auth::finish_authentication(client, &self.params).await?;
                                    }
                                    Err(BackendError::Auth(m)) => {
                                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                                            SEVERITY_FATAL.to_owned(),
                                            "28P01".to_owned(),
                                            format!("tsdbd authentication failed: {m}"),
                                        ))));
                                    }
                                    Err(e) => {
                                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                                            SEVERITY_FATAL.to_owned(),
                                            "08006".to_owned(),
                                            format!("cannot connect to tsdbd at {}: {e}", cfg.addr),
                                        ))));
                                    }
                                }
                            } else {
                                // Static credentials configured without --trust-local: require PG client
                                // password authentication before granting access to the tsdbd session.
                                client.set_state(PgWireConnectionState::AuthenticationInProgress);
                                client
                                    .send(PgWireBackendMessage::Authentication(
                                        Authentication::CleartextPassword,
                                    ))
                                    .await?;
                            }
                        } else {
                            // No static credentials: try unauthenticated connect first (tsdbd --no-auth).
                            // If tsdbd requires auth, request cleartext password from the PG client for passthrough.
                            match LiveTsdbBackend::connect(cfg.clone()).await {
                                Ok(backend) => {
                                    client
                                        .session_extensions()
                                        .insert(build_session(Arc::new(backend) as Arc<dyn TsdbBackend>));
                                    auth::finish_authentication(client, &self.params).await?;
                                }
                                Err(BackendError::Auth(_)) => {
                                    client.set_state(PgWireConnectionState::AuthenticationInProgress);
                                    client
                                        .send(PgWireBackendMessage::Authentication(
                                            Authentication::CleartextPassword,
                                        ))
                                        .await?;
                                }
                                Err(e) => {
                                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                                        SEVERITY_FATAL.to_owned(),
                                        "08006".to_owned(),
                                        format!("cannot connect to tsdbd at {}: {e}", cfg.addr),
                                    ))));
                                }
                            }
                        }
                    }
                }
            }
            PgWireFrontendMessage::PasswordMessageFamily(pwd_fam) => {
                let pwd = pwd_fam.into_password()?;
                let pg_user = client.metadata().get(METADATA_USER).cloned();
                let BackendSource::Dynamic(cfg) = &self.source else {
                    return Err(PgWireError::InvalidPassword(pg_user.unwrap_or_default()));
                };
                let connect_cfg = if let Some(expected_user) = &cfg.user {
                    let user_ok = pg_user
                        .as_deref()
                        .is_some_and(|u| constant_time_eq(u.as_bytes(), expected_user.as_bytes()));
                    let pass_ok = cfg
                        .password
                        .as_deref()
                        .is_some_and(|p| constant_time_eq(pwd.password.as_bytes(), p.as_bytes()));
                    if !user_ok || !pass_ok {
                        return Err(PgWireError::InvalidPassword(pg_user.unwrap_or_default()));
                    }
                    cfg.clone()
                } else {
                    cfg.clone().with_credentials(pg_user.clone(), Some(pwd.password))
                };
                match LiveTsdbBackend::connect(connect_cfg).await {
                    Ok(backend) => {
                        client
                            .session_extensions()
                            .insert(build_session(Arc::new(backend) as Arc<dyn TsdbBackend>));
                        auth::finish_authentication(client, &self.params).await?;
                    }
                    Err(BackendError::Auth(_)) => {
                        return Err(PgWireError::InvalidPassword(pg_user.unwrap_or_default()));
                    }
                    Err(e) => {
                        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                            SEVERITY_FATAL.to_owned(),
                            "08006".to_owned(),
                            format!("cannot connect to tsdbd: {e}"),
                        ))));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Prepared statement payload stored in `pgwire`'s `PortalStore`.
#[derive(Debug, Clone)]
pub enum PreparedStatement {
    Utility(UtilityCommand),
    DataFusion {
        sql: String,
        plan: LogicalPlan,
        is_insert: bool,
        param_types: Vec<Type>,
    },
}

/// PostgreSQL utility/session commands handled directly by `tsdb-sql`.
#[derive(Debug, Clone)]
pub enum UtilityCommand {
    Show(String),
    Set,
    Reset,
    Begin,
    Commit,
    Rollback,
    Noop(String),
}

/// Query processor implementing both `SimpleQueryHandler` and `ExtendedQueryHandler`.
#[derive(Debug, Default)]
struct TsdbQueryHandler;

#[derive(Debug, Default)]
struct TsdbQueryParser;

fn get_session<C: ClientInfo>(client: &C) -> PgWireResult<Arc<SqlSession>> {
    client.session_extensions().get::<SqlSession>().ok_or_else(|| {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_owned(),
            "08003".to_owned(),
            "no active tsdb session".to_owned(),
        )))
    })
}

/// Split a simple-query string into individual statements while respecting SQL quotes and comments.
pub fn split_sql_statements(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = input.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut block_comment_depth = 0usize;

    while let Some(c) = chars.next() {
        if in_line_comment {
            if c == '\n' {
                in_line_comment = false;
                cur.push(c);
            }
            continue;
        }
        if block_comment_depth > 0 {
            if c == '/' && chars.peek() == Some(&'*') {
                chars.next();
                block_comment_depth += 1;
            } else if c == '*' && chars.peek() == Some(&'/') {
                chars.next();
                block_comment_depth -= 1;
            }
            continue;
        }
        if in_single {
            cur.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            cur.push(c);
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        match c {
            '-' if chars.peek() == Some(&'-') => {
                chars.next();
                in_line_comment = true;
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                block_comment_depth = 1;
            }
            '\'' => {
                in_single = true;
                cur.push(c);
            }
            '"' => {
                in_double = true;
                cur.push(c);
            }
            ';' => {
                let trimmed = cur.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_owned());
                }
                cur.clear();
            }
            _ => cur.push(c),
        }
    }
    let trimmed = cur.trim();
    if !trimmed.is_empty() {
        out.push(trimmed.to_owned());
    }
    out
}

/// Rewrite common `psql` `pg_catalog.<func>(...)` invocations and `::regclass`/`::oid` casts
/// outside SQL string literals and double-quoted identifiers so DataFusion executes standard
/// PostgreSQL introspection queries (`\dt`, `\d`, etc.) without mutating user string data.
pub fn normalize_pg_sql(sql: &str) -> String {
    fn rewrite_segment(seg: &str) -> String {
        let mut s = seg.to_owned();
        for func in [
            "pg_table_is_visible",
            "pg_get_userbyid",
            "pg_encoding_to_char",
            "format_type",
            "version",
            "current_database",
            "current_schema",
            "current_schemas",
        ] {
            let qualified = format!("pg_catalog.{func}(");
            let unqualified = format!("{func}(");
            if s.contains(&qualified) {
                s = s.replace(&qualified, &unqualified);
            }
        }
        if s.contains("::pg_catalog.regclass") {
            s = s.replace("::pg_catalog.regclass", "::text");
        }
        if s.contains("::regclass") {
            s = s.replace("::regclass", "::text");
        }
        if s.contains("::pg_catalog.oid") {
            s = s.replace("::pg_catalog.oid", "::int");
        }
        if s.contains("::oid") {
            s = s.replace("::oid", "::int");
        }
        s
    }

    let mut out = String::with_capacity(sql.len());
    let mut unquoted = String::new();
    let mut chars = sql.chars().peekable();
    let mut quote: Option<char> = None;

    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            out.push(c);
            if c == q {
                if chars.peek() == Some(&q) {
                    out.push(chars.next().unwrap());
                } else {
                    quote = None;
                }
            }
        } else if c == '\'' || c == '"' {
            if !unquoted.is_empty() {
                out.push_str(&rewrite_segment(&unquoted));
                unquoted.clear();
            }
            quote = Some(c);
            out.push(c);
        } else {
            unquoted.push(c);
        }
    }
    if !unquoted.is_empty() {
        out.push_str(&rewrite_segment(&unquoted));
    }
    out
}

/// Detect PostgreSQL session/utility commands (`SHOW`, `SET`, `BEGIN`, `COMMIT`, `ROLLBACK`, ...).
pub fn parse_utility_command(sql: &str) -> Option<UtilityCommand> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut words = trimmed.split_whitespace();
    let first = words.next()?.to_ascii_uppercase();
    match first.as_str() {
        "SHOW" => {
            let rest = trimmed[4..].trim().trim_matches('"').to_owned();
            Some(UtilityCommand::Show(rest))
        }
        "SET" => Some(UtilityCommand::Set),
        "RESET" => Some(UtilityCommand::Reset),
        "BEGIN" => Some(UtilityCommand::Begin),
        "START" => {
            if words.next().is_some_and(|w| w.eq_ignore_ascii_case("TRANSACTION")) {
                Some(UtilityCommand::Begin)
            } else {
                None
            }
        }
        "COMMIT" | "END" => Some(UtilityCommand::Commit),
        "ROLLBACK" | "ABORT" => Some(UtilityCommand::Rollback),
        "DISCARD" | "DEALLOCATE" | "UNLISTEN" | "LISTEN" => Some(UtilityCommand::Noop(first)),
        _ => None,
    }
}

fn show_parameter_value(param: &str) -> Option<(&'static str, &'static str)> {
    match param.to_ascii_lowercase().as_str() {
        "server_version" => Some(("server_version", SERVER_VERSION)),
        "server_version_num" => Some(("server_version_num", "160000")),
        "server_encoding" => Some(("server_encoding", "UTF8")),
        "client_encoding" => Some(("client_encoding", "UTF8")),
        "standard_conforming_strings" => Some(("standard_conforming_strings", "on")),
        "transaction_isolation" | "default_transaction_isolation" => {
            Some(("transaction_isolation", "read committed"))
        }
        "transaction_read_only" | "default_transaction_read_only" => Some(("transaction_read_only", "off")),
        "search_path" => Some(("search_path", "tsdb, public")),
        "timezone" | "time zone" => Some(("TimeZone", "UTC")),
        "datestyle" => Some(("DateStyle", "ISO, MDY")),
        "integer_datetimes" => Some(("integer_datetimes", "on")),
        "max_identifier_length" => Some(("max_identifier_length", "63")),
        "lc_collate" | "lc_ctype" => Some(("lc_collate", "C.UTF-8")),
        _ => None,
    }
}

fn utility_schema(cmd: &UtilityCommand, fmt: Option<&Format>) -> Vec<FieldInfo> {
    let field_fmt = |idx: usize| fmt.map(|f| f.format_for(idx)).unwrap_or(FieldFormat::Text);
    match cmd {
        UtilityCommand::Show(name) => {
            if name.eq_ignore_ascii_case("ALL") {
                vec![
                    FieldInfo::new("name".to_owned(), None, None, Type::TEXT, field_fmt(0)).with_type_size(-1),
                    FieldInfo::new("setting".to_owned(), None, None, Type::TEXT, field_fmt(1)).with_type_size(-1),
                    FieldInfo::new("description".to_owned(), None, None, Type::TEXT, field_fmt(2)).with_type_size(-1),
                ]
            } else {
                let col_name = show_parameter_value(name)
                    .map(|(k, _)| k.to_owned())
                    .unwrap_or_else(|| name.to_ascii_lowercase());
                vec![FieldInfo::new(col_name, None, None, Type::TEXT, field_fmt(0)).with_type_size(-1)]
            }
        }
        _ => vec![],
    }
}

fn execute_utility<C: ClientInfo>(client: &C, cmd: &UtilityCommand, fmt: Option<&Format>) -> PgWireResult<Response> {
    let tx = client.session_extensions().get_or_insert_with(TxState::default);
    match cmd {
        UtilityCommand::Show(name) => {
            let fields = Arc::new(utility_schema(cmd, fmt));
            if name.eq_ignore_ascii_case("ALL") {
                let all_params = [
                    ("server_version", SERVER_VERSION, "Shows the server version."),
                    ("server_encoding", "UTF8", "Sets the server character set encoding."),
                    ("client_encoding", "UTF8", "Sets the client's character set encoding."),
                    ("search_path", "tsdb, public", "Sets the schema search order."),
                    ("TimeZone", "UTC", "Sets the time zone for displaying and interpreting timestamps."),
                    ("DateStyle", "ISO, MDY", "Sets the display format for date and time values."),
                    ("standard_conforming_strings", "on", "Causes '...' strings to treat backslashes literally."),
                    ("transaction_isolation", "read committed", "Sets the current transaction's isolation level."),
                ];
                let mut rows = Vec::with_capacity(all_params.len());
                let mut enc = DataRowEncoder::new(Arc::clone(&fields));
                for (k, v, desc) in all_params {
                    enc.encode_field(&k)?;
                    enc.encode_field(&v)?;
                    enc.encode_field(&desc)?;
                    rows.push(Ok(enc.take_row()));
                }
                let mut resp = QueryResponse::new(fields, stream::iter(rows));
                resp.set_command_tag("SHOW");
                Ok(Response::Query(resp))
            } else if let Some((_, val)) = show_parameter_value(name) {
                let mut enc = DataRowEncoder::new(Arc::clone(&fields));
                enc.encode_field(&val)?;
                let row = enc.take_row();
                let mut resp = QueryResponse::new(fields, stream::iter(vec![Ok(row)]));
                resp.set_command_tag("SHOW");
                Ok(Response::Query(resp))
            } else {
                Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "42704".to_owned(),
                    format!("unrecognized configuration parameter \"{name}\""),
                ))))
            }
        }
        UtilityCommand::Set => Ok(Response::Execution(Tag::new("SET"))),
        UtilityCommand::Reset => Ok(Response::Execution(Tag::new("RESET"))),
        UtilityCommand::Begin => {
            tx.in_tx.store(true, Ordering::Relaxed);
            tx.wrote_in_tx.store(false, Ordering::Relaxed);
            Ok(Response::TransactionStart(Tag::new("BEGIN")))
        }
        UtilityCommand::Commit => {
            tx.in_tx.store(false, Ordering::Relaxed);
            tx.wrote_in_tx.store(false, Ordering::Relaxed);
            Ok(Response::TransactionEnd(Tag::new("COMMIT")))
        }
        UtilityCommand::Rollback => {
            tx.in_tx.store(false, Ordering::Relaxed);
            let had_writes = tx.wrote_in_tx.swap(false, Ordering::Relaxed);
            if had_writes {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    SEVERITY_ERROR.to_owned(),
                    "0A000".to_owned(),
                    "cannot roll back: tsdb inserts are immediately durable".to_owned(),
                ))));
            }
            Ok(Response::TransactionEnd(Tag::new("ROLLBACK")))
        }
        UtilityCommand::Noop(tag) => Ok(Response::Execution(Tag::new(tag))),
    }
}

/// Map a [`DataFusionError`] to a PostgreSQL `ErrorInfo` with an appropriate SQLSTATE code.
pub fn datafusion_err_to_pgwire(err: DataFusionError) -> PgWireError {
    fn unwrap_inner(err: &DataFusionError) -> &DataFusionError {
        match err {
            DataFusionError::Context(_, inner) => unwrap_inner(inner),
            other => other,
        }
    }

    let root = unwrap_inner(&err);
    if let DataFusionError::External(ext) = root
        && let Some(be) = ext.downcast_ref::<BackendError>()
    {
        let code = match be {
            BackendError::Auth(_) => "28P01",
            BackendError::Denied(_) => "42501",
            BackendError::NotFound(_) => "42P01",
            BackendError::InvalidArgument(_) => "22023",
            BackendError::Unavailable(_) => "53300",
            BackendError::Io(_) => "08006",
            BackendError::Internal(_) => "XX000",
        };
        return PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_ERROR.to_owned(),
            code.to_owned(),
            be.to_string(),
        )));
    }

    let msg = err.strip_backtrace();
    let low = msg.to_ascii_lowercase();
    let sqlstate = match root {
        DataFusionError::SQL(_, _) => "42601",
        DataFusionError::SchemaError(_, _) => {
            if low.contains("column") || low.contains("field") {
                "42703"
            } else {
                "42P01"
            }
        }
        DataFusionError::Plan(_) => {
            if low.contains("table") && low.contains("not found") {
                "42P01"
            } else if low.contains("column") || low.contains("field") {
                "42703"
            } else {
                "42601"
            }
        }
        DataFusionError::NotImplemented(_) => "0A000",
        _ => {
            if low.contains("table") && low.contains("not found") {
                "42P01"
            } else {
                "XX000"
            }
        }
    };
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_ERROR.to_owned(),
        sqlstate.to_owned(),
        msg,
    )))
}

async fn maybe_refresh_catalog(session: &SqlSession, sql: &str) {
    let low = sql.to_ascii_lowercase();
    const CATALOG_TABLES: &[&str] = &[
        "information_schema",
        "pg_catalog",
        "pg_class",
        "pg_tables",
        "pg_namespace",
        "pg_attribute",
        "pg_type",
        "pg_database",
        "pg_roles",
        "pg_am",
    ];
    if CATALOG_TABLES.iter().any(|k| low.contains(k)) {
        session.schema.refresh_series_snapshot().await;
    }
}

async fn execute_plan_to_response<C: ClientInfo>(
    client: &C,
    session: &SqlSession,
    plan: LogicalPlan,
    is_insert: bool,
    formats: Option<&Format>,
    eager_select: bool,
) -> PgWireResult<Response> {
    if is_insert {
        // Mark the transaction as having attempted a durable write BEFORE executing,
        // so even a partial or mid-flight failure cannot be silently "rolled back".
        let tx = client.session_extensions().get_or_insert_with(TxState::default);
        if tx.in_tx.load(Ordering::Relaxed) {
            tx.wrote_in_tx.store(true, Ordering::Relaxed);
        }
    }

    let df = session
        .ctx
        .execute_logical_plan(plan)
        .await
        .map_err(datafusion_err_to_pgwire)?;
    let arrow_schema = df.schema().as_arrow().clone();

    if is_insert {
        let batches = df.collect().await.map_err(datafusion_err_to_pgwire)?;
        let mut inserted: usize = 0;
        for b in &batches {
            if b.num_columns() > 0
                && b.num_rows() > 0
                && let Some(arr) = b.column(0).as_any().downcast_ref::<UInt64Array>()
            {
                inserted += arr.value(0) as usize;
            }
        }
        return Ok(Response::Execution(Tag::new("INSERT").with_oid(0).with_rows(inserted)));
    }

    let field_formats: Vec<FieldFormat> = (0..arrow_schema.fields().len())
        .map(|i| formats.map(|f| f.format_for(i)).unwrap_or(FieldFormat::Text))
        .collect();
    let fields = Arc::new(arrow_schema_to_pg_fields(&arrow_schema, &field_formats));

    if eager_select {
        let batches = df.collect().await.map_err(datafusion_err_to_pgwire)?;
        let mut rows = Vec::new();
        for batch in &batches {
            for r in encode_record_batch(batch, Arc::clone(&fields))? {
                rows.push(Ok(r));
            }
        }
        return Ok(Response::Query(QueryResponse::new(fields, stream::iter(rows))));
    }

    let batch_stream = df.execute_stream().await.map_err(datafusion_err_to_pgwire)?;
    let fields_for_stream = Arc::clone(&fields);
    let row_stream = batch_stream.flat_map(move |batch_res| {
        let fields_clone = Arc::clone(&fields_for_stream);
        match batch_res {
            Ok(batch) => match encode_record_batch(&batch, fields_clone) {
                Ok(rows) => stream::iter(rows.into_iter().map(Ok).collect::<Vec<_>>()),
                Err(e) => stream::iter(vec![Err(e)]),
            },
            Err(e) => stream::iter(vec![Err(datafusion_err_to_pgwire(e))]),
        }
    });
    Ok(Response::Query(QueryResponse::new(fields, row_stream)))
}

#[async_trait]
impl SimpleQueryHandler for TsdbQueryHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = get_session(client)?;
        let stmts = split_sql_statements(query);
        if stmts.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        let multi_stmt = stmts.len() > 1;
        let mut responses = Vec::with_capacity(stmts.len());
        for raw_sql in stmts {
            debug!(sql = %raw_sql, "simple query");
            if let Some(cmd) = parse_utility_command(&raw_sql) {
                responses.push(execute_utility(client, &cmd, None)?);
                continue;
            }
            let normalized = normalize_pg_sql(&raw_sql);
            maybe_refresh_catalog(&session, &normalized).await;
            let plan = session
                .ctx
                .state()
                .create_logical_plan(&normalized)
                .await
                .map_err(datafusion_err_to_pgwire)?;
            let is_insert = matches!(plan, LogicalPlan::Dml(_));
            responses.push(execute_plan_to_response(client, &session, plan, is_insert, None, multi_stmt).await?);
        }
        Ok(responses)
    }
}

#[async_trait]
impl QueryParser for TsdbQueryParser {
    type Statement = PreparedStatement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        if let Some(cmd) = parse_utility_command(trimmed) {
            return Ok(Some(PreparedStatement::Utility(cmd)));
        }

        let session = get_session(client)?;
        let normalized = normalize_pg_sql(trimmed);
        maybe_refresh_catalog(&session, &normalized).await;

        let plan = session
            .ctx
            .state()
            .create_logical_plan(&normalized)
            .await
            .map_err(datafusion_err_to_pgwire)?;
        let is_insert = matches!(plan, LogicalPlan::Dml(_));

        // Infer parameter types from DataFusion's logical plan when not supplied by client.
        let inferred = plan.get_parameter_types().unwrap_or_default();
        let max_idx = inferred
            .keys()
            .filter_map(|k| k.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()))
            .max()
            .unwrap_or(0)
            .max(types.len());

        let mut param_types = Vec::with_capacity(max_idx);
        for i in 1..=max_idx {
            let client_ty = types.get(i - 1).and_then(|t| t.clone());
            let df_ty = inferred
                .get(&format!("${i}"))
                .and_then(|dt| dt.as_ref().map(|d| arrow_type_to_pg(d).0));
            param_types.push(client_ty.or(df_ty).unwrap_or(Type::TEXT));
        }

        Ok(Some(PreparedStatement::DataFusion {
            sql: normalized,
            plan,
            is_insert,
            param_types,
        }))
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        match stmt {
            PreparedStatement::Utility(_) => Ok(vec![]),
            PreparedStatement::DataFusion { param_types, .. } => Ok(param_types.clone()),
        }
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        match stmt {
            PreparedStatement::Utility(cmd) => Ok(utility_schema(cmd, column_format)),
            PreparedStatement::DataFusion { plan, is_insert, .. } => {
                if *is_insert {
                    return Ok(vec![]);
                }
                let arrow_schema = plan.schema().as_arrow();
                let fmts: Vec<FieldFormat> = (0..arrow_schema.fields().len())
                    .map(|i| column_format.map(|f| f.format_for(i)).unwrap_or(FieldFormat::Text))
                    .collect();
                Ok(arrow_schema_to_pg_fields(arrow_schema, &fmts))
            }
        }
    }
}

#[async_trait]
impl ExtendedQueryHandler for TsdbQueryHandler {
    type Statement = PreparedStatement;
    type QueryParser = TsdbQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(TsdbQueryParser)
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session = get_session(client)?;
        match &portal.statement.statement {
            PreparedStatement::Utility(cmd) => execute_utility(client, cmd, Some(&portal.result_column_format)),
            PreparedStatement::DataFusion { sql, plan, is_insert, param_types } => {
                debug!(sql = %sql, params = portal.parameter_len(), "extended query");
                maybe_refresh_catalog(&session, sql).await;
                let bound_plan = if portal.parameter_len() > 0 {
                    let params = extract_portal_params(portal, param_types)?;
                    plan.clone()
                        .with_param_values(ParamValues::from(params))
                        .map_err(datafusion_err_to_pgwire)?
                } else {
                    plan.clone()
                };
                execute_plan_to_response(
                    client,
                    &session,
                    bound_plan,
                    *is_insert,
                    Some(&portal.result_column_format),
                    false,
                )
                .await
            }
        }
    }
}

#[derive(Debug, Default)]
struct TsdbErrorHandler;

impl ErrorHandler for TsdbErrorHandler {
    fn on_error<C>(&self, _client: &C, error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        debug!(error = %error, "pgwire error");
    }
}

/// Top-level `pgwire` handler factory wired to a [`BackendSource`].
pub struct TsdbPgHandlers {
    startup: Arc<TsdbStartupHandler>,
    query: Arc<TsdbQueryHandler>,
    error: Arc<TsdbErrorHandler>,
}

impl TsdbPgHandlers {
    pub fn new(source: BackendSource) -> Self {
        Self {
            startup: Arc::new(TsdbStartupHandler::new(source)),
            query: Arc::new(TsdbQueryHandler),
            error: Arc::new(TsdbErrorHandler),
        }
    }
}

impl PgWireServerHandlers for TsdbPgHandlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::clone(&self.query)
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::clone(&self.query)
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::clone(&self.startup)
    }

    fn error_handler(&self) -> Arc<impl ErrorHandler> {
        Arc::clone(&self.error)
    }
}

/// Running `tsdb-sql` server handle (useful for both CLI and embedded integration tests).
pub struct SqlServer {
    listener: TcpListener,
    handlers: Arc<TsdbPgHandlers>,
}

impl SqlServer {
    /// Bind a PostgreSQL wire-protocol TCP listener on `listen_addr`.
    pub async fn bind(listen_addr: &str, source: BackendSource) -> io::Result<Self> {
        if let BackendSource::Dynamic(ref cfg) = source {
            if cfg.user.is_none() && cfg.password.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--password / --password-file requires --user",
                ));
            }
            if cfg.user.is_some() && cfg.password.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--user requires --password, TSDB_PASSWORD, or --password-file",
                ));
            }
            if cfg.trust_local && cfg.user.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--trust-local requires --user",
                ));
            }
        }
        let listener = TcpListener::bind(listen_addr).await?;
        let local_addr = listener.local_addr()?;
        if let BackendSource::Dynamic(ref cfg) = source {
            if cfg.trust_local && !local_addr.ip().is_loopback() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "--trust-local is only allowed on loopback listen addresses (got {local_addr})"
                    ),
                ));
            }
            if !local_addr.ip().is_loopback() {
                warn!(
                    listen = %local_addr,
                    "tsdb-sql is listening on a non-loopback address without TLS; PostgreSQL cleartext passwords will traverse the network unencrypted"
                );
            }
        }
        Ok(Self { listener, handlers: Arc::new(TsdbPgHandlers::new(source)) })
    }

    /// The bound local socket address (useful when binding `:0` in tests).
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accept connections until `shutdown` resolves.
    pub async fn serve(self, shutdown: impl std::future::Future<Output = ()>) -> std::io::Result<()> {
        let addr = self.listener.local_addr()?;
        info!(listen = %addr, "tsdb-sql listening for PostgreSQL connections");

        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("tsdb-sql shutting down");
                    return Ok(());
                }
                accept_res = self.listener.accept() => {
                    let (socket, peer) = accept_res?;
                    let handlers = Arc::clone(&self.handlers);
                    tokio::spawn(async move {
                        debug!(peer = %peer, "client connected");
                        if let Err(e) = process_socket(socket, None, handlers).await {
                            warn!(peer = %peer, error = %e, "client session ended with error");
                        }
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_statements_respects_quotes_and_comments() {
        let stmts = split_sql_statements("SELECT 1; -- comment; here\n SELECT 'a;b'; /* multi; \n comment */ SELECT 2");
        assert_eq!(stmts, vec!["SELECT 1", "SELECT 'a;b'", "SELECT 2"]);
    }

    #[test]
    fn utility_command_parsing() {
        assert!(matches!(parse_utility_command("SHOW server_version;"), Some(UtilityCommand::Show(s)) if s == "server_version"));
        assert!(matches!(parse_utility_command("SET application_name = 'psql'"), Some(UtilityCommand::Set)));
        assert!(matches!(parse_utility_command("BEGIN"), Some(UtilityCommand::Begin)));
        assert!(matches!(parse_utility_command("COMMIT"), Some(UtilityCommand::Commit)));
        assert!(matches!(parse_utility_command("ROLLBACK"), Some(UtilityCommand::Rollback)));
        assert!(parse_utility_command("SELECT 1").is_none());
    }

    #[test]
    fn normalize_pg_catalog_functions() {
        let q = "SELECT pg_catalog.pg_get_userbyid(c.relowner), 'a::oid', \"pg_catalog.version(\" FROM pg_catalog.pg_class c WHERE pg_catalog.pg_table_is_visible(c.oid)";
        let n = normalize_pg_sql(q);
        assert!(n.contains("pg_get_userbyid(c.relowner)"));
        assert!(n.contains("pg_table_is_visible(c.oid)"));
        assert!(n.contains("FROM pg_catalog.pg_class c"));
        assert!(n.contains("'a::oid'"), "must not rewrite inside single-quoted literal: {n}");
        assert!(
            n.contains("\"pg_catalog.version(\""),
            "must not rewrite inside double-quoted identifier: {n}"
        );
    }
}
