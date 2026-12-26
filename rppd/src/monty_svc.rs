// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] The services a sandbox function is handed - DB, ETCD, CH - written once in Rust, the
//! common part of the libraries a CPython function is handed (psycopg2, etcd3, clickhouse_connect),
//! so a function that uses only that part runs on either runtime (monty.md "One Rust API",
//! owner 2026-11-30). CPython keeps the real libraries. Each object answers only its methods, its
//! arguments checked here; the sandbox reaches nothing else of the host.
//!
//! - DB: the node's own database and role (as psycopg2's connect(db_url)): `cursor()`, `commit()`,
//!   `rollback()`, `close()`, a `with` block (commits, or rolls back on an exception); a cursor's
//!   `execute(sql, params)` with `%s` placeholders - quoted into the SQL as psycopg2 does it -
//!   `fetchone()`, `fetchall()`, `fetchmany(size)`, `rowcount`, `description` (names), `close()`.
//!   One transaction per call, begun at the first execute; what is not committed when the call
//!   ends is rolled back. Values come as Python values: numbers, bool, str, bytes, None, a
//!   json/jsonb as dict or list, numeric as Decimal; a date or a time as its text.
//! - ETCD: the node's etcd (as etcd3's client(host, port)): `get(key)` -> (value, None),
//!   `get_prefix(prefix)` -> [(value, None)], `put(key, value, lease=None)`, `delete(key)` -> bool,
//!   `delete_prefix(prefix)` -> count, `lease(ttl)` -> a lease with `id`, `refresh()`, `revoke()`.
//!   A key `/my_queues/<name>/...` is the queue `/q/<name>` of the function's own database.
//! - CH: the node's ClickHouse over HTTP (ch_url, http:// only): `command(sql)` -> its text (an
//!   int when it is one), `query(sql)` -> `result_rows`, `column_names`, `insert(table, rows,
//!   column_names=None)` -> rows written.

use std::collections::HashMap;
use std::time::Duration;

use monty_pool::ResumeValue;
use monty_types::{CallArgs, ExcType, MontyException, MontyObject, MontyUuid, ObjectRef};
use sqlx::{Column, Either, Pool, Postgres, Row, TypeInfo, ValueRef};
use tokio_stream::StreamExt;

/// What the node gives its sandbox calls: its database, etcd, ClickHouse - each None where it has none
#[derive(Clone, Default)]
pub(crate) struct Services {
    /// [tenant-fn] the instance's one pool, shared by its contexts (see `SandboxDb`)
    pub(crate) db: Option<SandboxDb>,
    /// the same database's URL: a statement past the call's time is cancelled over a connection
    /// of its own (pg_cancel_backend), the one it runs on being busy
    pub(crate) db_url: Option<String>,
    /// [tenant-fn] the database the functions are of (the instance's `db_tag`; "" the default instance's): SECRET
    /// opens that database's own secrets
    pub(crate) db_name: String,
    /// etcd's host and port, as CPython's etcd3 client takes them
    pub(crate) etcd: Option<(String, String)>,
    pub(crate) ch_url: Option<String>,
    /// [monty-df] the Ballista scheduler (RppdConfig::df_url), on this host only
    pub(crate) df_url: Option<String>,
    /// [ceilings] the key prefixes `ETCD` reaches (RppdConfig::etcd_prefixes); empty: every key
    pub(crate) etcd_prefixes: std::sync::Arc<Vec<String>>,
    /// [jwt] the issuers `JWT.verify` takes (RppdConfig::jwt_issuers); empty: no `JWT`
    pub(crate) jwt: std::sync::Arc<Vec<crate::arg_config::JwtIssuer>>,
}

/// [ceilings] `key` inside one of `prefixes`; none: every key
pub(crate) fn reaches(prefixes: &[String], key: &[u8]) -> bool {
    prefixes.is_empty() || prefixes.iter().any(|p| !p.is_empty() && key.starts_with(p.as_bytes()))
}

/// [my-queues] `/my_queues/<name>...` names a queue of the function's own database: `/q/<db>.<name>...` in etcd,
/// `/q/<name>...` in an instance without a tag. Any other key as given
pub(crate) fn own_queue(db: &str, key: Vec<u8>) -> Vec<u8> {
    match key.strip_prefix(b"/my_queues/") {
        Some(rest) if db.is_empty() => [b"/q/", rest].concat(),
        Some(rest) => [b"/q/", db.as_bytes(), b".", rest].concat(),
        None => key,
    }
}

fn uuid() -> MontyUuid {
    MontyUuid::from_u128(uuid::Uuid::new_v4().as_u128())
}

fn err(t: ExcType, m: impl Into<String>) -> MontyException {
    MontyException::new(t, Some(m.into()))
}

/// an instance of a host class: its methods come back to the host by its id
fn instance(class: &str, id: MontyUuid) -> MontyObject {
    MontyObject::class_instance(MontyObject::class_type(class, uuid(), true, false, []), id, [])
}

/// A cursor's rows, read by fetch* as psycopg2's are
#[derive(Default)]
struct Cursor {
    rows: Vec<MontyObject>,
    at: usize,
    rowcount: i64,
    names: Vec<String>,
}

/// [monty] What one call's host services may take: each host call's time (the call's own limit -
/// the worker's does not run while the host answers), and the bytes a result may bring into this
/// process (rows, a ClickHouse answer, DF's batches) - outside the worker's memory limit
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) time: Duration,
    pub(crate) result_bytes: usize,
}

/// what a value costs in rppd's memory beyond its text: the Python object a cell becomes
const CELL_COST: usize = 64;

/// The services of one call: its objects, their state, the call's transaction
pub(crate) struct Calls {
    s: Services,
    limits: Limits,
    /// the call's host calls all end by this: the call's time, once, not each call's again
    deadline: tokio::time::Instant,
    pub(crate) db: MontyUuid,
    pub(crate) etcd: MontyUuid,
    pub(crate) ch: MontyUuid,
    pub(crate) df: MontyUuid,
    /// [jwt] the JWT object's id
    pub(crate) jwt: MontyUuid,
    /// the call's one connection, held from its first statement to its end - a commit keeps it, as
    /// a psycopg2 connection is kept - and whether a transaction is open on it
    conn: Option<sqlx::pool::PoolConnection<Postgres>>,
    in_tx: bool,
    /// the backend the call's transaction runs on, to cancel what runs past the call's time
    backend: Option<i32>,
    cursors: HashMap<MontyUuid, Cursor>,
    etcd_client: Option<etcd_client::Client>,
    leases: HashMap<MontyUuid, i64>,
}

impl Calls {
    pub(crate) fn new(s: Services, limits: Limits) -> Self {
        Calls { s, limits, deadline: tokio::time::Instant::now() + limits.time, db: uuid(), etcd: uuid(), ch: uuid(), df: uuid(), jwt: uuid(), conn: None, in_tx: false, backend: None, cursors: HashMap::new(), etcd_client: None, leases: HashMap::new() }
    }

    /// The objects a call is handed by name: DB, ETCD, CH, JWT - each where the node has it
    pub(crate) fn objects(&self) -> Vec<(&'static str, MontyObject)> {
        let mut v = Vec::new();
        if self.s.db.is_some() { v.push(("DB", instance("Connection", self.db))); }
        if self.s.etcd.is_some() { v.push(("ETCD", instance("Etcd3Client", self.etcd))); }
        if self.s.ch_url.is_some() { v.push(("CH", instance("Client", self.ch))); }
        #[cfg(feature = "monty-df")]
        if self.s.df_url.is_some() { v.push(("DF", instance("FlightSqlClient", self.df))); }
        if !self.s.jwt.is_empty() { v.push(("JWT", instance("Jwt", self.jwt))); }
        v
    }

    /// whether `id` is one of these objects: a connection, a cursor, a client, a lease
    pub(crate) fn owns(&self, id: MontyUuid) -> bool {
        id == self.db || id == self.etcd || id == self.ch || id == self.df || (id == self.jwt && !self.s.jwt.is_empty())
            || self.cursors.contains_key(&id) || self.leases.contains_key(&id)
    }

    /// A method of one of these objects - within the call's time: a slow database, etcd or
    /// scheduler raises TimeoutError, it never holds the call past its limit
    pub(crate) async fn call(&mut self, id: MontyUuid, name: &str, args: &CallArgs) -> ResumeValue {
        if !self.owns(id) {
            return ResumeValue::NotFound;
        }
        let time = self.limits.time;
        let r = match tokio::time::timeout_at(self.deadline, self.dispatch(id, name, args)).await {
            Ok(r) => r,
            Err(_) => {
                // a statement cut short: cancelled on the server - its connection busy until then
                // - and its transaction dropped, rolled back. Only while this call's transaction
                // holds its connection: its backend is this call's, no other's
                if let Some(c) = self.cursors.get_mut(&id) {
                    *c = Cursor::default();
                }
                if (id == self.db || self.cursors.contains_key(&id)) && self.conn.is_some() {
                    if let (Some(pid), Some(url)) = (self.backend.take(), self.s.db_url.clone()) {
                        let _ = tokio::time::timeout(Duration::from_secs(3), async move {
                            use sqlx::Connection;
                            let mut c = sqlx::PgConnection::connect(&url).await?;
                            sqlx::query("select pg_cancel_backend($1)").bind(pid).execute(&mut c).await
                        }).await;
                    }
                    // the connection given back, its transaction rolled back by the reset
                    self.conn = None;
                    self.in_tx = false;
                }
                self.backend = None;
                Err(err(ExcType::TimeoutError, tr!("monty.host_time", ms = time.as_millis())))
            }
        };
        match r {
            Ok(v) => ResumeValue::Return(v),
            Err(e) => ResumeValue::Error(e),
        }
    }

    async fn dispatch(&mut self, id: MontyUuid, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        if id == self.db {
            self.db_call(name, args).await
        } else if let Some(_) = self.cursors.get(&id) {
            self.cursor_call(id, name, args).await
        } else if id == self.etcd {
            self.etcd_call(name, args).await
        } else if let Some(lease) = self.leases.get(&id).copied() {
            self.lease_call(lease, name).await
        } else if id == self.ch {
            self.ch_call(name, args).await
        } else if id == self.df {
            self.df_call(name, args).await
        } else if id == self.jwt {
            self.jwt_call(name, args)
        } else {
            Err(err(ExcType::AttributeError, tr!("monty.no_method", name = name)))
        }
    }

    /// An attribute of one of these objects: a cursor's rowcount and description, a lease's id
    pub(crate) fn attr(&self, id: MontyUuid, name: &str) -> Option<MontyObject> {
        if let Some(c) = self.cursors.get(&id) {
            return match name {
                "rowcount" => Some(MontyObject::int(c.rowcount)),
                "arraysize" => Some(MontyObject::int(1)),
                "description" => Some(if c.names.is_empty() { MontyObject::none() } else {
                    MontyObject::list(c.names.iter().map(|n| MontyObject::tuple([MontyObject::string(n.clone()),
                        MontyObject::none(), MontyObject::none(), MontyObject::none(), MontyObject::none(), MontyObject::none(), MontyObject::none()])))
                }),
                _ => None,
            };
        }
        match (self.leases.get(&id), name) {
            (Some(l), "id") => Some(MontyObject::int(*l)),
            _ => None,
        }
    }

    /// The call is over: what it left uncommitted is rolled back, as a psycopg2 connection closed;
    /// the connection given back, reset (sandbox_db)
    pub(crate) async fn end(&mut self) {
        self.backend = None;
        if self.in_tx {
            let _ = tokio::time::timeout(Duration::from_secs(5), self.tx_end("ROLLBACK")).await;
        }
        self.conn = None;
    }

    /// COMMIT or ROLLBACK of the call's open transaction, if one is
    async fn tx_end(&mut self, how: &'static str) -> Result<(), MontyException> {
        if !std::mem::take(&mut self.in_tx) {
            return Ok(());
        }
        let conn = self.conn.as_mut().ok_or_else(|| err(ExcType::RuntimeError, tr!("monty.no_service", name = "DB")))?;
        sqlx::raw_sql(how).execute(&mut **conn).await.map(|_| ()).map_err(|e| err(ExcType::RuntimeError, e.to_string()))
    }

    // ── DB ──────────────────────────────────────────────────────────────────────────────────────

    async fn db_call(&mut self, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        match name {
            "cursor" => {
                let id = uuid();
                self.cursors.insert(id, Cursor::default());
                Ok(instance("Cursor", id))
            }
            "commit" => {
                self.tx_end("COMMIT").await?;
                Ok(MontyObject::none())
            }
            "rollback" => {
                self.tx_end("ROLLBACK").await?;
                Ok(MontyObject::none())
            }
            "close" => Ok(MontyObject::none()),
            "__enter__" => Ok(instance("Connection", self.db)),
            // `with DB:` commits its block, or rolls it back when it raised (psycopg2's)
            "__exit__" => {
                let raised = args.arg(0).map(|a| a.type_name() != "NoneType").unwrap_or(false);
                self.tx_end(if raised { "ROLLBACK" } else { "COMMIT" }).await?;
                Ok(MontyObject::bool(false))
            }
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("DB.{}", name)))),
        }
    }

    async fn cursor_call(&mut self, id: MontyUuid, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        match name {
            "execute" => {
                let sql = args.arg(0).or_else(|| args.kwarg("query")).and_then(|a| String::try_from(a).ok())
                    .ok_or_else(|| err(ExcType::TypeError, tr!("monty.sql")))?;
                let sql = interpolate(&sql, args.arg(1).or_else(|| args.kwarg("vars")))?;
                let (rows, names, affected) = self.run_sql(&sql).await?;
                let c = self.cursors.entry(id).or_default();
                c.rowcount = if rows.is_empty() { affected } else { rows.len() as i64 };
                c.rows = rows;
                c.names = names;
                c.at = 0;
                Ok(MontyObject::none())
            }
            "fetchone" => {
                let c = self.cursors.entry(id).or_default();
                Ok(match c.rows.get(c.at) { Some(r) => { c.at += 1; r.clone() } None => MontyObject::none() })
            }
            "fetchall" | "fetchmany" => {
                let n = if name == "fetchmany" {
                    args.arg(0).or_else(|| args.kwarg("size")).and_then(|a| a.as_int()).unwrap_or(1).max(0) as usize
                } else { usize::MAX };
                let c = self.cursors.entry(id).or_default();
                let end = c.rows.len().min(c.at.saturating_add(n));
                let out: Vec<MontyObject> = c.rows[c.at..end].to_vec();
                c.at = end;
                Ok(MontyObject::list(out))
            }
            "close" => {
                self.cursors.insert(id, Cursor::default());
                Ok(MontyObject::none())
            }
            "__enter__" => Ok(instance("Cursor", id)),
            "__exit__" => Ok(MontyObject::bool(false)),
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("cursor.{}", name)))),
        }
    }

    /// `sql` in the call's transaction (begun now if not yet): its rows, their columns' names, and
    /// the rows it changed
    async fn run_sql(&mut self, sql: &str) -> Result<(Vec<MontyObject>, Vec<String>, i64), MontyException> {
        if let Some(word) = transaction_control(sql) {
            return Err(err(ExcType::PermissionError, tr!("monty.tx_control", word = word)));
        }
        let pool = self.s.db.as_ref().map(|d| d.read().unwrap_or_else(|e| e.into_inner()).1.clone())
            .ok_or_else(|| err(ExcType::RuntimeError, tr!("monty.no_service", name = "DB")))?;
        let cap = self.limits.result_bytes;
        let e = |x: sqlx::Error| err(ExcType::RuntimeError, x.to_string());
        if self.conn.is_none() {
            // the call's connection, its backend kept to cancel a statement that runs on past
            // the call's time
            let mut c = pool.acquire().await.map_err(e)?;
            self.backend = Some(sqlx::query_scalar::<_, i32>("select pg_backend_pid()").fetch_one(&mut *c).await.map_err(e)?);
            self.conn = Some(c);
        }
        let ms = self.limits.time.as_millis().saturating_sub(100).max(100);
        let conn = self.conn.as_mut().expect("acquired above");
        // its encoding UTF-8 again, before every statement: transaction_control read the SQL as such
        // (a call may SET client_encoding); a transaction open, the server stopping a statement
        // itself just short of the call's time
        let begin = if self.in_tx { "set client_encoding = 'UTF8'".to_string() }
            else { format!("set client_encoding = 'UTF8'; begin; set local statement_timeout = {}", ms) };
        sqlx::raw_sql(sqlx::AssertSqlSafe(begin)).execute(&mut **conn).await.map_err(e)?;
        self.in_tx = true;
        let mut stream = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string())).fetch_many(&mut **conn);
        let (mut rows, mut names, mut affected, mut bytes) = (Vec::new(), Vec::new(), 0i64, 0usize);
        let time = self.limits.time;
        // the server's own stop at the call's time (statement_timeout: 57014) reads as the host's
        let db_err = |e: sqlx::Error| match e.as_database_error().and_then(|d| d.code()).as_deref() {
            Some("57014") => err(ExcType::TimeoutError, tr!("monty.host_time", ms = time.as_millis())),
            _ => err(ExcType::RuntimeError, e.to_string()),
        };
        while let Some(item) = stream.next().await {
            match item.map_err(db_err)? {
                Either::Left(done) => affected += done.rows_affected() as i64,
                Either::Right(row) => {
                    if names.is_empty() {
                        names = row.columns().iter().map(|c| c.name().to_string()).collect();
                    }
                    // the rows a call holds in this process: its result's text, capped
                    bytes += (0..row.len()).map(|i| row.try_get_raw(i).ok().and_then(|v| v.as_str().ok()).map(str::len).unwrap_or(0) + CELL_COST).sum::<usize>();
                    if bytes > cap {
                        return Err(err(ExcType::MemoryError, tr!("monty.result_size", mb = cap >> 20)));
                    }
                    rows.push(MontyObject::tuple((0..row.len()).map(|i| value(&row, i))));
                }
            }
        }
        Ok((rows, names, affected))
    }

    // ── ETCD ────────────────────────────────────────────────────────────────────────────────────

    async fn client(&mut self) -> Result<&mut etcd_client::Client, MontyException> {
        if self.etcd_client.is_none() {
            let (host, port) = self.s.etcd.clone().ok_or_else(|| err(ExcType::RuntimeError, tr!("monty.no_service", name = "ETCD")))?;
            let c = tokio::time::timeout(Duration::from_secs(10), etcd_client::Client::connect([format!("{}:{}", host, port)], None)).await
                .map_err(|_| err(ExcType::OSError, format!("etcd {}:{}", host, port)))?
                .map_err(|e| err(ExcType::OSError, e.to_string()))?;
            self.etcd_client = Some(c);
        }
        Ok(self.etcd_client.as_mut().expect("connected above"))
    }

    async fn etcd_call(&mut self, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        let value = |i: usize, kw: &str| args.arg(i).or_else(|| args.kwarg(kw)).and_then(text_or_bytes)
            .ok_or_else(|| err(ExcType::TypeError, tr!("monty.etcd_key")));
        // [ceilings] a key - or a prefix, for get_prefix and delete_prefix - inside the prefixes
        // this instance reaches: a prefix inside one holds only keys inside it
        let prefixes = self.s.etcd_prefixes.clone();
        let db = self.s.db_name.clone();
        let key = |i: usize, kw: &str| value(i, kw).map(|k| own_queue(&db, k)).and_then(|k| if reaches(&prefixes, &k) { Ok(k) } else {
            Err(err(ExcType::PermissionError, tr!("monty.etcd_prefix", key = String::from_utf8_lossy(&k), prefixes = prefixes.join(", "))))
        });
        let e = |x: etcd_client::Error| err(ExcType::RuntimeError, x.to_string());
        match name {
            "get" => {
                let k = key(0, "key")?;
                let r = self.client().await?.get(k, None).await.map_err(e)?;
                Ok(MontyObject::tuple([r.kvs().first().map(|kv| MontyObject::bytes(kv.value().to_vec())).unwrap_or_else(MontyObject::none), MontyObject::none()]))
            }
            "get_prefix" => {
                let k = key(0, "key_prefix")?;
                let r = self.client().await?.get(k, Some(etcd_client::GetOptions::new().with_prefix().with_limit(PREFIX_KEYS))).await.map_err(e)?;
                let bytes: usize = r.kvs().iter().map(|kv| kv.key().len() + kv.value().len()).sum();
                if r.more() || bytes > self.limits.result_bytes {
                    return Err(err(ExcType::MemoryError, tr!("monty.result_size", mb = self.limits.result_bytes >> 20)));
                }
                Ok(MontyObject::list(r.kvs().iter().map(|kv| MontyObject::tuple([MontyObject::bytes(kv.value().to_vec()), MontyObject::none()]))))
            }
            "put" => {
                let (k, v) = (key(0, "key")?, value(1, "value")?);
                let lease = match args.arg(2).or_else(|| args.kwarg("lease")) {
                    None => None,
                    Some(l) if l.type_name() == "NoneType" => None,
                    Some(l) => Some(self.lease_of(l).ok_or_else(|| err(ExcType::PermissionError, tr!("monty.etcd_lease")))?),
                };
                let opts = lease.map(|l| etcd_client::PutOptions::new().with_lease(l));
                self.client().await?.put(k, v, opts).await.map_err(e)?;
                Ok(MontyObject::none())
            }
            "delete" => {
                let k = key(0, "key")?;
                let r = self.client().await?.delete(k, None).await.map_err(e)?;
                Ok(MontyObject::bool(r.deleted() > 0))
            }
            "delete_prefix" => {
                let k = key(0, "prefix")?;
                let r = self.client().await?.delete(k, Some(etcd_client::DeleteOptions::new().with_prefix())).await.map_err(e)?;
                Ok(MontyObject::int(r.deleted()))
            }
            "lease" => {
                let ttl = args.arg(0).or_else(|| args.kwarg("ttl")).and_then(|a| a.as_int())
                    .ok_or_else(|| err(ExcType::TypeError, tr!("monty.etcd_ttl")))?;
                let r = self.client().await?.lease_grant(ttl, None).await.map_err(e)?;
                let id = uuid();
                self.leases.insert(id, r.id());
                Ok(instance("Lease", id))
            }
            "close" => Ok(MontyObject::none()),
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("ETCD.{}", name)))),
        }
    }

    // ── [jwt] JWT ───────────────────────────────────────────────────────────────────────────────

    /// JWT.verify(token[, audience]): the token's claims, a dict, when it verifies against the
    /// issuers the embedder named (jwt.rs); else PermissionError (ValueError: not a JWT)
    fn jwt_call(&mut self, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        match name {
            "verify" => {
                let token = args.arg(0).or_else(|| args.kwarg("token")).and_then(|a| String::try_from(a).ok())
                    .ok_or_else(|| err(ExcType::TypeError, tr!("monty.jwt_token")))?;
                let audience = match args.arg(1).or_else(|| args.kwarg("audience")) {
                    None => None,
                    Some(a) if a.type_name() == "NoneType" => None,
                    Some(a) => Some(String::try_from(a).map_err(|_| err(ExcType::TypeError, tr!("monty.jwt_token")))?),
                };
                crate::jwt::verify(&token, &self.s.jwt, audience.as_deref(), chrono::Utc::now().timestamp())
                    .map(|claims| json(&serde_json::Value::Object(claims)))
                    .map_err(|e| match e {
                        crate::jwt::JwtError::Malformed(m) => err(ExcType::ValueError, m),
                        crate::jwt::JwtError::Refused(m) => err(ExcType::PermissionError, m),
                    })
            }
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("JWT.{}", name)))),
        }
    }

    /// a lease this call made, by its object or its id - never another client's
    fn lease_of(&self, l: ObjectRef<'_>) -> Option<i64> {
        if let Some(id) = l.as_int() {
            return self.leases.values().any(|own| *own == id).then_some(id);
        }
        let owned = l.to_owned();
        let (graph, node) = monty_types::unstable::graph_parts(&owned);
        match graph.node(node) {
            monty_types::unstable::MontyNode::ClassInstance { instance_id, .. } => self.leases.get(instance_id).copied(),
            _ => None,
        }
    }

    async fn lease_call(&mut self, lease: i64, name: &str) -> Result<MontyObject, MontyException> {
        let e = |x: etcd_client::Error| err(ExcType::RuntimeError, x.to_string());
        match name {
            "refresh" => { self.client().await?.lease_keep_alive(lease).await.map_err(e)?; Ok(MontyObject::none()) }
            "revoke" => { self.client().await?.lease_revoke(lease).await.map_err(e)?; Ok(MontyObject::none()) }
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("lease.{}", name)))),
        }
    }

    // ── DF ──────────────────────────────────────────────────────────────────────────────────────

    /// DF.sql(query): its rows, by Flight SQL (monty_df.rs); without the monty-df feature, no DF
    async fn df_call(&mut self, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        let url = self.s.df_url.clone().ok_or_else(|| err(ExcType::RuntimeError, tr!("monty.no_service", name = "DF")))?;
        match name {
            #[cfg(feature = "monty-df")]
            "sql" => {
                let q = args.arg(0).or_else(|| args.kwarg("query")).and_then(|a| String::try_from(a).ok())
                    .ok_or_else(|| err(ExcType::TypeError, tr!("monty.sql")))?;
                crate::monty_df::sql(&url, &q, self.limits.result_bytes).await
            }
            "close" => { let _ = (url, args); Ok(MontyObject::none()) }
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("DF.{}", name)))),
        }
    }

    // ── CH ──────────────────────────────────────────────────────────────────────────────────────

    async fn ch_call(&mut self, name: &str, args: &CallArgs) -> Result<MontyObject, MontyException> {
        let url = self.s.ch_url.clone().ok_or_else(|| err(ExcType::RuntimeError, tr!("monty.no_service", name = "CH")))?;
        let text = |i: usize, kw: &str| args.arg(i).or_else(|| args.kwarg(kw)).and_then(|a| String::try_from(a).ok())
            .ok_or_else(|| err(ExcType::TypeError, tr!("monty.sql")));
        let cap = self.limits.result_bytes;
        match name {
            "command" => {
                let body = ch_post(&url, &text(0, "cmd")?, "", cap).await?;
                let t = body.trim().to_string();
                Ok(t.parse::<i64>().map(MontyObject::int).unwrap_or_else(|_| MontyObject::string(t)))
            }
            "query" => {
                let body = ch_post(&url, &format!("{} FORMAT JSONCompact", text(0, "query")?.trim_end().trim_end_matches(';')), "", cap).await?;
                // the answer's objects cost more than its text: counted again as such
                if body.len().saturating_mul(3) > cap {
                    return Err(err(ExcType::MemoryError, tr!("monty.result_size", mb = cap >> 20)));
                }
                let j: serde_json::Value = serde_json::from_str(&body).map_err(|e| err(ExcType::ValueError, e.to_string()))?;
                let names: Vec<MontyObject> = j["meta"].as_array().map(|m| m.iter().map(|c| MontyObject::string(c["name"].as_str().unwrap_or("").to_string())).collect()).unwrap_or_default();
                let rows: Vec<MontyObject> = j["data"].as_array().map(|d| d.iter().map(|r| MontyObject::tuple(r.as_array().map(|c| c.iter().map(json).collect::<Vec<_>>()).unwrap_or_default())).collect()).unwrap_or_default();
                Ok(MontyObject::named_tuple("QueryResult", ["result_rows".to_string(), "column_names".to_string()],
                    [MontyObject::list(rows), MontyObject::tuple(names)]))
            }
            "insert" => {
                let table = ch_name(&text(0, "table")?, true)?;
                let rows = args.arg(1).or_else(|| args.kwarg("data")).and_then(|d| d.items()).unwrap_or_default();
                let cols: Option<Vec<String>> = args.arg(2).or_else(|| args.kwarg("column_names"))
                    .and_then(|c| c.items()).map(|c| c.iter().filter_map(|n| n.as_str().map(str::to_string)).collect());
                let mut body = String::new();
                for r in &rows {
                    let vals: Vec<serde_json::Value> = r.items().unwrap_or_default().iter().map(|v| to_json(*v)).collect();
                    body.push_str(&serde_json::Value::Array(vals).to_string());
                    body.push('\n');
                }
                let cols = match cols {
                    Some(c) => format!(" ({})", c.iter().map(|n| ch_name(n, false)).collect::<Result<Vec<_>, _>>()?.join(", ")),
                    None => String::new(),
                };
                ch_post(&url, &format!("INSERT INTO {}{} FORMAT JSONCompactEachRow", table, cols), &body, cap).await?;
                Ok(MontyObject::int(rows.len() as i64))
            }
            "close" => Ok(MontyObject::none()),
            _ => Err(err(ExcType::AttributeError, tr!("monty.no_method", name = format!("CH.{}", name)))),
        }
    }
}

/// A row's column as a Python value, from its text (the simple query protocol's)
fn value(row: &sqlx::postgres::PgRow, i: usize) -> MontyObject {
    let Ok(raw) = row.try_get_raw(i) else { return MontyObject::none() };
    if raw.is_null() {
        return MontyObject::none();
    }
    let ty = raw.type_info().name().to_ascii_uppercase();
    let Ok(t) = raw.as_str() else { return MontyObject::none() };
    match ty.as_str() {
        "INT2" | "INT4" | "INT8" | "OID" => t.parse::<i64>().map(MontyObject::int).unwrap_or_else(|_| MontyObject::string(t)),
        "FLOAT4" | "FLOAT8" => t.parse::<f64>().map(MontyObject::float).unwrap_or_else(|_| MontyObject::string(t)),
        "BOOL" => MontyObject::bool(t == "t" || t == "true"),
        "NUMERIC" => MontyObject::decimal(t),
        "BYTEA" => t.strip_prefix("\\x").and_then(hex).map(MontyObject::bytes).unwrap_or_else(|| MontyObject::string(t)),
        "JSON" | "JSONB" => serde_json::from_str::<serde_json::Value>(t).map(|j| json(&j)).unwrap_or_else(|_| MontyObject::string(t)),
        _ => MontyObject::string(t),
    }
}

fn hex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 { return None; }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok()).collect()
}

/// JSON as a Python value
fn json(j: &serde_json::Value) -> MontyObject {
    match j {
        serde_json::Value::Null => MontyObject::none(),
        serde_json::Value::Bool(b) => MontyObject::bool(*b),
        serde_json::Value::Number(n) => n.as_i64().map(MontyObject::int).unwrap_or_else(|| MontyObject::float(n.as_f64().unwrap_or(0.0))),
        serde_json::Value::String(s) => MontyObject::string(s.clone()),
        serde_json::Value::Array(a) => MontyObject::list(a.iter().map(json)),
        serde_json::Value::Object(o) => MontyObject::dict(o.iter().map(|(k, v)| (MontyObject::string(k.clone()), json(v)))),
    }
}

/// A Python value as JSON (a row CH takes)
fn to_json(v: ObjectRef<'_>) -> serde_json::Value {
    if v.type_name() == "NoneType" { return serde_json::Value::Null; }
    if let Some(b) = v.as_bool() { if v.type_name() == "bool" { return serde_json::Value::Bool(b); } }
    if let Some(i) = v.as_int() { return serde_json::Value::from(i); }
    if let Some(f) = v.as_float() { return serde_json::Value::from(f); }
    if let Some(s) = v.as_str() { return serde_json::Value::String(s.to_string()); }
    if let Some(items) = v.items() { return serde_json::Value::Array(items.iter().map(|i| to_json(*i)).collect()); }
    serde_json::Value::String(v.to_owned().py_repr())
}

/// a str's or a bytes' content
pub(crate) fn text_or_bytes(v: ObjectRef<'_>) -> Option<Vec<u8>> {
    if let Ok(s) = String::try_from(v) {
        return Some(s.into_bytes());
    }
    let owned = v.to_owned();
    let (graph, id) = monty_types::unstable::graph_parts(&owned);
    match graph.node(id) {
        monty_types::unstable::MontyNode::Bytes(b) => Some(b.clone()),
        _ => None,
    }
}

/// `sql` with its `%s` placeholders given `params` as SQL literals - psycopg2's own way: a str
/// quoted (E'', its quotes and backslashes doubled), bytes as a bytea literal, a tuple as a
/// parenthesised list (for IN), a list as an ARRAY, None as NULL; `%%` is a `%`
pub(crate) fn interpolate(sql: &str, params: Option<ObjectRef<'_>>) -> Result<String, MontyException> {
    let values: Vec<ObjectRef<'_>> = match params {
        None => Vec::new(),
        Some(p) if p.type_name() == "NoneType" => Vec::new(),
        Some(p) => p.items().ok_or_else(|| err(ExcType::TypeError, tr!("monty.params")))?,
    };
    let mut out = String::with_capacity(sql.len());
    let mut next = values.iter();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '%' {
            match chars.peek() {
                Some('%') => { chars.next(); out.push('%'); }
                Some('s') => {
                    chars.next();
                    let v = next.next().ok_or_else(|| err(ExcType::IndexError, tr!("monty.params_few")))?;
                    out.push_str(&literal_sql(*v)?);
                }
                _ => out.push('%'),
            }
        } else {
            out.push(c);
        }
    }
    if next.next().is_some() {
        return Err(err(ExcType::TypeError, tr!("monty.params_many")));
    }
    Ok(out)
}

/// a Python value as an SQL literal
fn literal_sql(v: ObjectRef<'_>) -> Result<String, MontyException> {
    match v.type_name() {
        "NoneType" => Ok("NULL".into()),
        "bool" => Ok(if v.as_bool().unwrap_or(false) { "true" } else { "false" }.into()),
        "int" => Ok(v.as_int().map(|i| i.to_string()).unwrap_or_else(|| v.to_owned().py_repr())),
        "float" => Ok(v.as_float().map(|f| if f.is_finite() { format!("{:?}", f) } else { format!("'{}'::float8", if f.is_nan() { "NaN" } else if f > 0.0 { "Infinity" } else { "-Infinity" }) }).unwrap_or_default()),
        "decimal.Decimal" | "Decimal" => {
            let d = v.as_decimal().unwrap_or("0");
            let plain = !d.is_empty() && d.chars().all(|c| c.is_ascii_digit() || matches!(c, '-' | '+' | '.' | 'e' | 'E'));
            let special = matches!(d.trim_start_matches(['-', '+']).to_ascii_lowercase().as_str(), "nan" | "infinity" | "inf");
            if plain || special { Ok(format!("'{}'::numeric", d)) } else { Err(err(ExcType::TypeError, tr!("monty.param_type", kind = "Decimal"))) }
        }
        "str" => Ok(quote(v.as_str().unwrap_or(""))),
        "bytes" => Ok(format!("decode('{}', 'hex')", text_or_bytes(v).unwrap_or_default().iter().map(|b| format!("{:02x}", b)).collect::<String>())),
        "tuple" => Ok(format!("({})", v.items().unwrap_or_default().iter().map(|i| literal_sql(*i)).collect::<Result<Vec<_>, _>>()?.join(", "))),
        "list" => Ok(format!("ARRAY[{}]", v.items().unwrap_or_default().iter().map(|i| literal_sql(*i)).collect::<Result<Vec<_>, _>>()?.join(", "))),
        other => Err(err(ExcType::TypeError, tr!("monty.param_type", kind = other))),
    }
}

/// a string as an E'' literal: its backslashes and quotes doubled, whatever the server's
/// standard_conforming_strings
fn quote(s: &str) -> String {
    format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// A POST to ClickHouse's HTTP interface: `query` in the URL, `body` sent; its answer, or the
/// server's error. http:// only - over HTTP/1.0, so the answer is the rest of the stream
pub(crate) async fn ch_post(url: &str, query: &str, body: &str, cap: usize) -> Result<String, MontyException> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let shown = url.split_once("://").map(|(s, r)| format!("{}://{}", s, r.rsplit_once('@').map(|(_, h)| h).unwrap_or(r))).unwrap_or_else(|| "?".into());
    let rest = url.strip_prefix("http://").ok_or_else(|| err(ExcType::ValueError, tr!("monty.ch_http", url = shown)))?;
    let (hostport, base) = match rest.split_once('/') { Some((h, p)) => (h, format!("/{}", p)), None => (rest, "/".to_string()) };
    let (auth, hostport) = match hostport.rsplit_once('@') { Some((a, h)) => (Some(a), h), None => (None, hostport) };
    let addr = if hostport.contains(':') { hostport.to_string() } else { format!("{}:8123", hostport) };
    let mut path = base.trim_end_matches('/').to_string();
    path.push_str("/?output_format_json_quote_64bit_integers=0&query=");
    path.push_str(&percent(query));
    let mut req = format!("POST {} HTTP/1.0\r\nHost: {}\r\nContent-Length: {}\r\nContent-Type: text/plain\r\n", path, hostport, body.len());
    if let Some(a) = auth {
        let (user, pwd) = a.split_once(':').unwrap_or((a, ""));
        req.push_str(&format!("X-ClickHouse-User: {}\r\nX-ClickHouse-Key: {}\r\n", user, pwd));
    }
    req.push_str("\r\n");
    req.push_str(body);
    let io = async {
        let mut s = tokio::net::TcpStream::connect(&addr).await?;
        s.write_all(req.as_bytes()).await?;
        // the answer up to the call's result size (and its headers), past it only to know it is past
        let mut answer = Vec::new();
        (&mut s).take(cap as u64 + 1024).read_to_end(&mut answer).await?;
        Ok::<_, std::io::Error>(answer)
    };
    let answer = tokio::time::timeout(Duration::from_secs(60), io).await
        .map_err(|_| err(ExcType::TimeoutError, format!("ClickHouse {}", addr)))?
        .map_err(|e| err(ExcType::OSError, format!("ClickHouse {}: {}", addr, e)))?;
    if answer.len() > cap + 1023 {
        return Err(err(ExcType::MemoryError, tr!("monty.result_size", mb = cap >> 20)));
    }
    let text = String::from_utf8_lossy(&answer);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let ok = head.lines().next().map(|l| l.split_whitespace().nth(1) == Some("200")).unwrap_or(false);
    if ok { Ok(body.to_string()) } else { Err(err(ExcType::RuntimeError, format!("ClickHouse: {}", body.trim()))) }
}

/// a ClickHouse table (`db.table` allowed) or column name, back-quoted: letters, digits and `_`
/// only, so a value made into a name never changes the statement
fn ch_name(n: &str, dotted: bool) -> Result<String, MontyException> {
    let parts: Vec<&str> = if dotted { n.split('.').collect() } else { vec![n] };
    if parts.len() > 2 || parts.iter().any(|p| p.is_empty() || !p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')) {
        return Err(err(ExcType::ValueError, tr!("monty.ch_name", name = n)));
    }
    Ok(parts.iter().map(|p| format!("`{}`", p)).collect::<Vec<_>>().join("."))
}

/// The keys a get_prefix answers at most (and the result size): past it, MemoryError
const PREFIX_KEYS: i64 = 10_000;

/// [monty] The statement of `sql` that would end or begin a transaction - BEGIN, START, COMMIT,
/// END, ROLLBACK, ABORT, SAVEPOINT, RELEASE, PREPARE TRANSACTION: a call's transaction is
/// DB.commit()'s and DB.rollback()'s, what it did not commit is rolled back. Statements split on
/// `;` outside quotes, dollar quotes and comments
pub(crate) fn transaction_control(sql: &str) -> Option<String> {
    // and PREPARE, DEALLOCATE: a prepared statement would outlive the call on its connection
    const WORDS: [&str; 10] = ["BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE", "PREPARE", "DEALLOCATE"];
    // split as the server reads it either way: with standard_conforming_strings on and off (a
    // call may SET it) - a statement either reading finds is refused
    [false, true].into_iter().flat_map(|backslash| statements_of(sql, backslash)).find_map(|st| {
        let first: String = st.trim_start().chars().take_while(|c| c.is_ascii_alphabetic()).collect::<String>().to_ascii_uppercase();
        WORDS.contains(&first.as_str()).then_some(first)
    })
}

/// `sql`'s statements, its comments out; `backslash`: a backslash escapes in every string (as with
/// standard_conforming_strings off) - in an E'' string it always does
fn statements_of(sql: &str, backslash: bool) -> Vec<String> {
    let (b, mut out, mut cur, mut i) = (sql.as_bytes(), Vec::new(), String::new(), 0);
    while i < b.len() {
        let rest = &sql[i..];
        if rest.starts_with("--") {
            // to the line's end: a newline or a carriage return, as the server's scanner reads it
            i += rest.find(['\n', '\r']).map(|n| n + 1).unwrap_or(rest.len());
            cur.push(' ');
        } else if rest.starts_with("/*") {
            i += rest.find("*/").map(|n| n + 2).unwrap_or(rest.len());
            cur.push(' ');
        } else if b[i] == b'\'' || b[i] == b'"' {
            // a quoted string or name to its closing quote (a doubled quote stays inside; in an
            // E'' string, or every string when backslashes escape, a backslash escapes the next)
            let q = b[i];
            let e_string = q == b'\'' && i > 0 && (b[i - 1] == b'E' || b[i - 1] == b'e')
                && (i < 2 || !(b[i - 2].is_ascii_alphanumeric() || b[i - 2] == b'_'));
            let escapes = q == b'\'' && (backslash || e_string);
            let mut j = i + 1;
            while j < b.len() {
                if escapes && b[j] == b'\\' { j += 2; continue; }
                if b[j] == q {
                    if b.get(j + 1) == Some(&q) { j += 2; continue; }
                    break;
                }
                j += 1;
            }
            let end = (j + 1).min(b.len());
            cur.push_str(&sql[i..end]);
            i = end;
        } else if b[i] == b'$' && !(i > 0 && (b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_' || b[i - 1] == b'$')) {
            // a dollar quote: $tag$ ... $tag$ - not a $ inside a name (a$b$), and a tag starts
            // with no digit ($1 is a parameter)
            let tag_end = rest[1..].find('$').map(|n| n + 2);
            match tag_end.filter(|t| rest[1..t - 1].chars().all(|c| c.is_alphanumeric() || c == '_')
                && !rest[1..t - 1].starts_with(|c: char| c.is_ascii_digit())) {
                Some(t) => {
                    let tag = &rest[..t];
                    let close = rest[t..].find(tag).map(|n| t + n + tag.len()).unwrap_or(rest.len());
                    cur.push_str(&rest[..close]);
                    i += close;
                }
                None => { cur.push('$'); i += 1; }
            }
        } else if b[i] == b';' {
            out.push(std::mem::take(&mut cur));
            i += 1;
        } else {
            let c = rest.chars().next().unwrap_or(' ');
            cur.push(c);
            i += c.len_utf8();
        }
    }
    out.push(cur);
    out.into_iter().filter(|s| !s.trim().is_empty()).collect()
}

/// [monty] What DISCARD ALL resets, but its DEALLOCATE ALL: sqlx keeps its prepared statements
/// cached on the connection, and one deallocated under it aborts the next call's transaction
const RESET_SESSION: &str = "CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL; UNLISTEN *; \
    SELECT pg_advisory_unlock_all(); DISCARD PLANS; DISCARD TEMP; DISCARD SEQUENCES";

/// [monty] The sandbox's own database pool: the node's database and role, as CPython's psycopg2
/// connects to it - never the node's own pool, and every connection given back reset (as DISCARD
/// ALL does, RESET_SESSION), so what a call SET is gone before the next one takes it
#[cfg(test)]
pub(crate) fn sandbox_db(url: &str, connections: u32) -> Result<Pool<Postgres>, String> {
    sandbox_db_as(url, connections, "")
}

/// [tenant-fn] An instance's sandbox pool, shared by all its contexts: the role its SQL runs as
/// (`RppdConfig::db_role`) and the pool of it - made again when the role changes (`follow_role`), so a context made
/// before takes the new pool at its next statement, never the old role's
pub(crate) type SandboxDb = std::sync::Arc<std::sync::RwLock<(String, Pool<Postgres>)>>;

pub(crate) fn shared(role: &str, pool: Pool<Postgres>) -> SandboxDb {
    std::sync::Arc::new(std::sync::RwLock::new((role.to_string(), pool)))
}

/// [tenant-fn] The shared pool made again, of the same size, when it runs as another role than `role`
pub(crate) fn follow_role(db: &SandboxDb, url: &str, role: &str) -> Result<(), String> {
    let size = {
        let g = db.read().unwrap_or_else(|e| e.into_inner());
        if g.0 == role {
            return Ok(());
        }
        g.1.options().get_max_connections()
    };
    let pool = sandbox_db_as(url, size, role)?;
    *db.write().unwrap_or_else(|e| e.into_inner()) = (role.to_string(), pool);
    Ok(())
}

/// [tenant-fn] what a connection of a role's pool runs first: the role entered with the YT extension's session lock
pub(crate) const ENTER: &str = "SELECT yt_session_enter($1, '{}')";

/// [tenant-fn] The sandbox's pool whose SQL runs as `role` (`RppdConfig::db_role`): each connection entered as it
/// with the YT extension's session lock at its start - no call changes it (SET ROLE, RESET ROLE, RESET ALL refused;
/// a role changed in a function ends the connection) - and dropped after its call (no reset undoes a call's
/// settings there). `role` empty: `sandbox_db`'s
pub(crate) fn sandbox_db_as(url: &str, connections: u32, role: &str) -> Result<Pool<Postgres>, String> {
    let options = sqlx::postgres::PgPoolOptions::new().max_connections(connections.max(1));
    let options = if role.is_empty() {
        options.after_release(|c, _| Box::pin(async move {
            sqlx::raw_sql(RESET_SESSION).execute(&mut *c).await.map(|_| true)
        }))
    } else {
        let role = role.to_string();
        options
            .after_connect(move |c, _| {
                let role = role.clone();
                Box::pin(async move {
                    sqlx::query(ENTER).bind(role).execute(&mut *c).await.map(|_| ())
                })
            })
            .after_release(|_, _| Box::pin(async move { Ok(false) }))
    };
    options.connect_lazy(url).map_err(|e| tr!("cfg.connect_db", url = url, err = e))
}

fn percent(s: &str) -> String {
    s.bytes().map(|b| match b {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
        _ => format!("%{:02X}", b),
    }).collect()
}

#[cfg(test)]
#[path = "monty_svc_test.rs"]
mod tests;
