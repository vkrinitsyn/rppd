// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
/*%LPH%*/
#![allow(unused_imports)]


use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU16, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use chrono::Utc;
#[allow(unused_imports)] #[cfg(feature = "tracer")] use opentelemetry_sdk::trace::SdkTracer;
#[allow(unused_imports)] #[cfg(feature = "tracer")] use opentelemetry::trace::{Tracer, Span};
use slog::{crit, debug, error, info, trace, warn, Logger};
use sqlx::{Pool, Postgres};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio::sync::mpsc::{Receiver, Sender};
use tonic::Request;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;
use rppd_common::protogen::rppc::pk_column::PkValue::*;
use rppd_common::protogen::rppc::{status_request, DbAction, DbEventRequest, PkColumn, StatusRequest};
use rppd_common::protogen::rppd::MessageRequest;
use rppd_common::protogen::rppd::rppd_node_client::RppdNodeClient;
use rppd_common::protogen::rppd::rppd_node_server::RppdNode;
use crate::arg_config::*;
use crate::cron::CronContext;
use crate::engine::Engine;
use crate::rd_etcd::EtcdConnector;
use crate::rd_fn::*;
use crate::rd_monitor::ClusterStat;
use crate::rd_queue::QueueType;
use crate::rd_rpc::ScheduleResult;
use crate::LP;


// use only on start_monitoring on standalon mode
#[cfg(not(feature = "lib-embedded"))]
pub(crate) const SELECT_MASTER: &str = "select id from %SCHEMA%.%TABLE% where master";
// use only on standalon mode
#[cfg(not(feature = "lib-embedded"))]
const INSERT_HOST: &str = "insert into %SCHEMA%.%TABLE% (host, host_name, master) values ($1, $2, $3) returning id";
// use only on standalon mode
#[cfg(not(feature = "lib-embedded"))]
pub(crate) const UP_MASTER: &str = "update %SCHEMA%.%TABLE% set master = true where id = $1";
// use only on standalon mode

#[cfg(not(feature = "lib-embedded"))]
pub(crate) const DWN_MASTER: &str = "update %SCHEMA%.%TABLE% set master = NULL where master and id = $1";

/// connection timeout. also sleep timeout on monitoring
pub(crate) const TIMEOUT_MS: u64 = 1000;
/// [own-tables] how many of the monitor's ticks reload a changed table: its writer's
/// transaction may not have committed by the first
pub(crate) const RELOAD_TICKS: u8 = 3;
/// [own-tables] every so many ticks (5 s each) rppd's tables are reloaded whole, told or not: a
/// writer may commit after RELOAD_TICKS, a reload may fail, and YT Cluster has no trigger to tell
pub(crate) const WHOLE_RELOAD_TICKS: u32 = 12;

/// [own-tables] one tick of the whole reload's clock: true when it is time
pub(crate) fn whole_tick(clock: &AtomicU32) -> bool {
    clock.fetch_add(1, Ordering::Relaxed).wrapping_add(1).is_multiple_of(WHOLE_RELOAD_TICKS)
}

/// [own-tables] one tick of a table marked stale: true while it is to be reloaded
pub(crate) fn stale_tick(stale: &AtomicU8) -> bool {
    let n = stale.load(Ordering::Relaxed);
    // told again just now: that one counts, from its next tick
    n > 0 && stale.compare_exchange(n, n - 1, Ordering::Relaxed, Ordering::Relaxed).is_ok()
}

/// [own-tables] a load of every row, not of one row's key: only such a load can tell a
/// function is gone
pub(crate) fn reloads_all(x: &Option<DbEventRequest>) -> bool {
    x.as_ref().is_none_or(|x| x.pks.is_empty())
}
/// how long before coming back for an event shelved because the pool was busy
const RETRY_DRIVE_MS: u64 = 50;
/// max errors including timeout, each attemnt after sleep of timeout, before
#[cfg(not(feature = "lib-embedded"))]
pub(crate) const MAX_ERRORS: u8 = 2;


/// Rust Python Host
///
#[derive(sqlx::FromRow, Debug, Clone)]
pub struct RpHost {
    pub(crate) id: i32,
    pub(crate) host: String,
    pub(crate) host_name: String,
    pub(crate) active_since: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) master: Option<bool>,
    pub(crate) max_db_connections: i32,
}

impl RpHost {

    /// use on init and reload hosts
    fn select_active(cfg: &RppdConfig) -> String {
        format!("select id, host, host_name, active_since, master, max_db_connections \
            from {}.{} where active_since is not null", cfg.schema, cfg.table)
    }

    pub(crate) async fn connect(&self) -> Result<Mutex<RppdNodeClient<Channel>>, String> {
        let path = format!("http://{}", self.host);
        RppdNodeClient::connect(Duration::from_millis(TIMEOUT_MS),
                            Endpoint::from_str(path.as_str())
                                .map_err(|e| tr!("cfg.connect_path", path = path, err = e))?)
            .await
            .map(|c| Mutex::new(c))
            .map_err(|e| tr!("cfg.connect", err = e))
    }
}


/// on column @extschema@.rppd_function.topic
/// is '"": queue per table; => schema.table
/// ".{column_name}": queue per value of the column in this table; => schema.table.column
/// "{any_name}": global queue'; => ..name
pub(crate) type TopicType = String;

/// The connections to the other nodes, by node id: a client, or why there is none
pub(crate) type NodeConnections = Arc<RwLock<BTreeMap<i32, Result<Mutex<RppdNodeClient<Channel>>, String>>>>;

/// Topic definition extracted from topic type and event
pub(crate) type TopicDef = String;


/// String of schema.table
pub(crate) type SchemaTableType = String;

/// String of host:port
pub(crate) type HostType = String;


#[derive(Clone)]
pub struct RppdNodeCluster {
    /// parsed configs
    pub(crate) cfg: Arc<RwLock<RppdConfig>>,
    /// config loaded from DB - table exists
    pub(crate) cfg_db: bool,
    /// is the instance play master, receive trigger calls, schedule and call others
    pub(crate) master: Arc<AtomicBool>,
    /// [cadence] bumped on every promotion to master (`set_master`): runtimes kept
    /// from an earlier term are dropped, see `CronContext::new_term`
    pub(crate) master_epoch: Arc<AtomicU64>,
    /// is the node loaded all logs
    pub(crate) started: Arc<AtomicBool>,
    /// [rppd-spare] takes queue messages: see `RppdConfig::consume`, `set_consume`
    pub(crate) consume: Arc<AtomicBool>,
    pub(crate) node_id: Arc<AtomicI32>,
    pub(crate) master_id: Arc<AtomicI32>,
    /// configured
    pub(crate) max_db_connections: Arc<AtomicU16>,
    /// contents created
    pub(crate) max_context: Arc<AtomicU16>,
    /// currently running functions
    pub(crate) running: Arc<AtomicI32>,
    /// a delayed "pick the next queued event" is already scheduled, see respawn_drive()
    retry_pending: Arc<AtomicBool>,
    /// [db-tag] stopped by its embedder (`stop`): the monitor ends, the queues are
    /// no longer watched, nothing is run
    pub(crate) stopped: Arc<AtomicBool>,

    /// postgres connection pool use by sqlx on init
    pub(crate) db: Pool<Postgres>,

    /// to nodes, mostly use by master
    pub(crate) nodes: Arc<RwLock<BTreeMap<i32, RpHost>>>,
    /// queued, in_proc
    pub(crate) stat: Arc<RwLock<ClusterStat>>,

    /// connections to nodes
    pub(crate) node_connections: NodeConnections,

    /// connections to nodes, mostly use by master
    /// host to node_id
    #[allow(unused)]
    pub(crate) node_ids: Arc<RwLock<HashMap<HostType, i32>>>,

    /// common queue to trigger bg dispatcher
    pub(crate) sender: Sender<Option<RpFnLog>>,

    /// common queue to trigger bg dispatcher
    pub(crate) kv_sender: Sender<MessageRequest>,

    #[allow(dead_code)]
    /// common queue to trigger bg dispatcher
    pub reconfiguration: Sender<ConfigurationRequest>,

    #[allow(dead_code)]
    /// common queue to trigger bg dispatcher
    pub event: Sender<DbEventRequest>,

    /// queue(tablename) -> watcher_id
    pub(crate) watchers: Arc<RwLock<HashMap<SchemaTableType, WatcherW>>>,

    /// Python functions execution by fn id
    /// internal fn topics and queues
    pub(crate) fns: Arc<RwLock<BTreeMap<i32, RpFn>>>,
    /// [test] the functions whose test runs now (rd_test.rs), one at a time each
    pub(crate) testing: Arc<std::sync::Mutex<HashSet<i32>>>,
    /// [test] one test at a time on this instance: a context and a connection each
    pub(crate) test_slots: Arc<tokio::sync::Semaphore>,
    /// [own-tables] ticks left to reload rppd_function, rppd_cron, the roster: a change was told
    pub(crate) fns_stale: Arc<AtomicU8>,
    pub(crate) cron_stale: Arc<AtomicU8>,
    pub(crate) hosts_stale: Arc<AtomicU8>,
    /// [own-tables] the whole reload's clock
    pub(crate) reload_clock: Arc<AtomicU32>,

    /// tablename -> topic
    pub(crate) fn_tt: Arc<RwLock<HashMap<SchemaTableType, HashSet<TopicType>>>>,

    /// topic -> function id (priority)
    pub(crate) fn_id: Arc<RwLock<HashMap<TopicType, BTreeSet<RpFnId>>>>,

    /// max is max_concurrent
    pub(crate) exec: Arc<RwLock<VecDeque<Mutex<Engine>>>>,
    /// [monty] the node's sandbox workers, made at its first RustSandbox call (engine.rs)
    #[cfg(feature = "monty")]
    pub(crate) monty: Arc<tokio::sync::OnceCell<Arc<monty_pool::Pool>>>,
    /// [monty] the sandbox's own database pool, reset on release (monty_svc.rs sandbox_db); [tenant-fn] its role's,
    /// made again when the config names another (`RppdConfig::db_role`)
    #[cfg(feature = "monty")]
    pub(crate) monty_db: Arc<tokio::sync::OnceCell<crate::monty_svc::SandboxDb>>,
    /// [ceilings] this instance's calls of the day, for `Ceilings::calls_a_day`
    pub(crate) calls_day: Arc<std::sync::Mutex<crate::ceilings::DayCount>>,

    /// currently executing queues per topic as generated name. None value means the RpFnLog is in progress as a queue set
    pub(crate) queue: Arc<RwLock<QueueType>>,

    pub(crate) cron: Arc<RwLock<CronContext>>,
    /// [cadence] arrivals per queue on this node
    pub(crate) cadence_seen: Arc<std::sync::Mutex<crate::cadence::SeenMap>>,
    pub(crate) etcd: Arc<RwLock<EtcdConnector>>,
    /// [breaker] each function's breaker on this node and the events it holds
    /// (rd_breaker.rs); a plain mutex, never held across an await
    pub(crate) breakers: Arc<std::sync::Mutex<crate::rd_breaker::Breakers>>,
    /// [breaker] rppd_function_state exists: transitions are stored there
    pub(crate) breaker_store: Arc<AtomicBool>,
    /// [shaper] each function's shaper on this node and the calls waiting for a
    /// slot (rd_shaper.rs); a plain mutex, never held across an await
    pub(crate) shapers: Arc<std::sync::Mutex<crate::rd_shaper::Shapers>>,
    /// [otel] rppd's instruments, on the host's meter (metrics.rs)
    #[cfg(feature = "tracer")]
    pub(crate) metrics: Arc<std::sync::RwLock<Option<crate::metrics::Instruments>>>,
    pub(crate) log: Logger,
    #[cfg(feature = "tracer")] pub(crate) tracer: Arc<RwLock<Option<SdkTracer>>>,
}
#[cfg(feature = "etcd-external")]
pub(crate) struct WatcherW {
    pub(crate) sender: etcd_client::WatchRequestSender,
    pub(crate) watch_id: i64,
    /// [q-dead] which watch stream this is: its reader watches again through
    /// this sender only while it is still the queue's (`rd_etcd::consume_external`)
    pub(crate) stream: u64,
}

#[cfg(not(feature = "etcd-external"))]
pub(crate) struct  WatcherW {
    pub(crate) sender: Sender<etcds::etcdpb::etcdserverpb::WatchRequest>,
    pub(crate) watch_id: etcds::cluster::WatcherId,
}

/// [routing] The functions an event on `table` fires: that table's OWN
/// functions, no others.
///
/// `fn_id` is keyed by topic, and a topic is an ORDERING key - '' a line per
/// table, '.col' a line per value, a name one line shared by several tables -
/// never a subscription. Taking every function of each of the table's topics
/// therefore also fired every OTHER table's function with the same topic, and
/// with the default '' that is every function there is: one message on
/// `/q/cad_deadline` ran the `/q/cad_watch` observer too (topology 92c - an
/// 'ok' sent to the deadline queue was counted on the watch queue as well),
/// and every queue message ran all seven of that test's functions.
pub(crate) fn own_fns(table: &str, topics: &HashSet<TopicType>,
                      by_topic: &HashMap<TopicType, BTreeSet<RpFnId>>,
                      fns: &BTreeMap<i32, RpFn>) -> BTreeMap<i32, RpFnId> {
    let mut fn_ids = BTreeMap::new();
    for topic in topics {
        if let Some(t) = by_topic.get(topic) {
            for fid in t {
                // also drops an id left in `fn_id` after its function was removed
                if fns.get(&fid.id).map(|f| f.schema_table == table).unwrap_or(false) {
                    fn_ids.insert(fid.id, fid.clone());
                }
            }
        }
    }
    fn_ids
}

#[inline]
fn make_sql_cnd(input: &[PkColumn]) -> String {
    let mut sql = String::new();
    for (idx, c) in input.iter().enumerate() {
        if idx > 0 { sql.push_str(" and "); }
        sql.push_str(format!("{} = ${}", c.column_name, idx + 1).as_str());
    }
    sql
}
/// [skv] The host's opener for its secret store (ytserv skv-secrets.md, P6): a
/// secret's name -> its value, in-process. Given to rppd as a handle, the way the
/// tracer is; a function reaches it as `SECRET`, for the names it lists in
/// `rppd_function.secret_names` only (py.rs).
pub type SecretOpener = std::sync::Arc<dyn Fn(&str) -> Result<Vec<u8>, String> + Send + Sync>;

/// [rotate-key] The host's check of a value presented to a function against a secret:
/// (name, value) -> is it the secret's. While ytserv rotates the secret (`ytctl
/// --rotate_key`) the old and the new value both are, and a match of the new one is
/// its use there; compared by the host, in constant time. A function reaches it as
/// `SECRET.check`, for the names it lists only (py.rs).
pub type SecretChecker = std::sync::Arc<dyn Fn(&str, &[u8]) -> Result<bool, String> + Send + Sync>;

/// [tenant-fn] The host's opener of a database's own secrets: (database, name) -> None when that database keeps
/// none of its own (the `SecretOpener` and `SecretChecker` answer, as before), else its own answer - a database
/// that keeps its own never reaches the store. A sandbox (Monty) function names its instance's database
/// (`RppdConfig::db_tag`; the default instance's is ""), never another's, for the names it lists.
pub type DbSecretOpener = std::sync::Arc<dyn Fn(&str, &str) -> Option<Result<Vec<u8>, String>> + Send + Sync>;

// the variants stay unboxed: an embedder (ytserv) builds them, and a Box would change that public API
#[allow(clippy::large_enum_variant)]
pub enum ConfigurationRequest {
    #[cfg(feature = "tracer")] Tracer(Option<SdkTracer>),
    /// [otel] the host's meter for rppd's instruments (metrics.rs); `None` takes them away
    #[cfg(feature = "tracer")] Meter(Option<opentelemetry::metrics::Meter>),
    Config(RppdConfig),
    /// [skv] the secret store's opener; `None` takes it away
    Secrets(Option<SecretOpener>),
    /// [rotate-key] the secret store's check; `None` takes it away
    SecretCheck(Option<SecretChecker>),
    /// [tenant-fn] the opener of a database's own secrets; `None` takes it away
    DbSecrets(Option<DbSecretOpener>),
}

impl RppdNodeCluster {
    pub(crate) fn db(&self) -> Pool<Postgres> {
        self.db.clone()
    }

    async fn re_confgiure(&self, x: ConfigurationRequest) -> Result<(), String> {
        match x{
            #[cfg(feature = "tracer")]
            ConfigurationRequest::Tracer(t) => {
                *self.tracer.write().await = t;
            }
            #[cfg(feature = "tracer")]
            ConfigurationRequest::Meter(m) => {
                let i = m.as_ref().map(|m| crate::metrics::Instruments::new(m, self));
                if let Ok(mut g) = self.metrics.write() { *g = i; }
            }
            ConfigurationRequest::Config(cfg) => {
                // [tenant-fn] the sandbox's SQL as the role the config names from now on, its contexts' too
                #[cfg(feature = "monty")]
                if let Some(db) = self.monty_db.get() {
                    crate::monty_svc::follow_role(db, &cfg.db_url(), &cfg.db_role)?;
                }
                *self.cfg.write().await = cfg;
            }
            ConfigurationRequest::Secrets(o) => crate::secret::set_secret_opener(o),
            ConfigurationRequest::SecretCheck(c) => crate::secret::set_secret_checker(c),
            ConfigurationRequest::DbSecrets(o) => crate::secret::set_db_secret_opener(o),
        }
        Ok(())
    }


    #[inline]
    pub(crate) async fn reload_hosts(&self, x: &DbEventRequest) -> Result<(), String> {
        let (host, sql) = {
            let cfg = self.cfg.read().await;
            (format!("{}:{}", cfg.bind, cfg.port), RpHost::select_active(&cfg))
        };

        let sql = if x.pks.is_empty() { sql } else { format!("{} and {}", sql, make_sql_cnd(&x.pks)) };
        let mut r = sqlx::query_as::<_, RpHost>(sqlx::AssertSqlSafe(sql));
        // PK ID set for Hosts is redundant, because config table has only one int PK, but use of common struct dictate to perform this way
        for x in &x.pks {
            if let Some(x) = &x.pk_value {
                match x {
                    IntValue(x) => { r = r.bind(*x); }
                    BigintValue(x) => { r = r.bind(*x); }
                    StringValue(x) => {r = r.bind(x.clone());}
                }
            }
        }

        let rs = r.fetch_all(&self.db()).await
            .map_err(|e| e.to_string())?;
        let mut loaded = BTreeSet::new();

        for n in rs {
            loaded.insert(n.id);
            if n.host == host { // this host
                self.node_id.store(n.id, Ordering::Relaxed);
                self.max_db_connections.store(n.max_db_connections as u16, Ordering::Relaxed);
            } else {
                if n.active_since.is_none() { // remove?
                    //
                }
                // [own-tables] no guard held across the writes below: it would wait for itself
                let known = self.nodes.read().await.get(&n.id).map(|nx| nx.host.clone());
                if known.as_ref() != Some(&n.host) { // new, or the node changed
                    let c = n.connect().await;
                    self.node_connections.write().await.insert(n.id, c);
                    self.nodes.write().await.insert(n.id, n);
                }
            }
        }

        // [own-tables] who is no longer active goes, by a load of every row only
        if x.pks.is_empty() {
            self.nodes.write().await.retain(|k, _v| loaded.contains(k));
            self.node_connections.write().await.retain(|k, _v| loaded.contains(k));
        }

        Ok(())
    }

    /// [own-tables] The monitor's tick: a table told changed, whole again, for a few ticks - a
    /// writer has usually committed by then - and every table now and then, for one who has not.
    /// `|`, not `||`: a table's ticks count on through a whole reload.
    pub(crate) async fn reload_stale(&self) {
        let whole = whole_tick(&self.reload_clock);
        if stale_tick(&self.fns_stale) | whole
            && let Err(e) = self.reload_fs(&None).await {
                warn!(self.log, "{}{}", LP, e);
            }
        if stale_tick(&self.cron_stale) | whole
            && let Err(e) = self.reload_cron(&None).await {
                warn!(self.log, "{}{}", LP, e);
            }
        // embedded, the cluster's own roster is told over its own path
        if stale_tick(&self.hosts_stale) | (whole && cfg!(not(feature = "lib-embedded")))
            && let Err(e) = self.reload_hosts(&DbEventRequest::default()).await {
                warn!(self.log, "{}{}", LP, e);
            }
    }

    /// load all or reload one or remove one function, include load/remove fs_logs
    #[inline]
    pub(crate) async fn reload_fs(&self, x: &Option<DbEventRequest>) -> Result<(), String> {
        let schema = self.cfg.read().await.schema.clone();
        // [skv], [breaker] the optional columns, where the table has them (SELECT_FN). Not read:
        // no load, as defaults would take the settings of every function
        let has = crate::rd_test::table_columns(&self.db(), &schema, "rppd_function").await
            .map_err(|e| tr!("cfg.load_fns", sql = "information_schema.columns", err = e))?;
        let sql = select_fn(schema.as_str(), &has);
        let sql = if x.is_none() || x.as_ref().unwrap().pks.is_empty() { sql } else {
            format!("{} where {}", sql, make_sql_cnd(&x.as_ref().unwrap().pks))
        };
        let mut r = sqlx::query_as::<_, RpFn>(sqlx::AssertSqlSafe(sql.as_str()));

        if let Some(x) = &x {
            for column in &x.pks {
                if let Some(pk) = &column.pk_value {
                    match pk {
                        IntValue(x) => { r = r.bind(*x); }
                        BigintValue(x) => { r = r.bind(*x); }
                        StringValue(x) => {r = r.bind(x.clone());}
                    }
                }
            }
        }

        let r = r.fetch_all(&self.db()).await
            .map_err(|e| tr!("cfg.load_fns", sql = sql, err = e))?;
        let mut loaded = BTreeSet::new();
        // [monty] rows whose runtime is unknown or not built here: held back, the reason in `error`
        let mut held = Vec::new();
        let mut runs = Vec::new();
        // [ceilings] the embedder's: each function's shaper settings under them
        // [tenant-fn] a tenant's instance: the sandbox alone
        let (ceilings, role) = { let c = self.cfg.read().await; (c.ceilings, c.db_role.clone()) };
        for mut f in r {
            ceilings.cap(&mut f);
            if let Some(why) = crate::engine::held_back(&f, &role) {
                warn!(self.log, "{}{}", LP, why);
                self.fns.write().await.remove(&f.id);
                held.push((f.id, why));
                continue;
            }
            runs.push(f.id);
            loaded.insert(RpFnId::fromf(&f));
            let mut map = self.fns.write().await;
            match map.get_mut(&f.id) {
                None => {
                    let mut fmap = self.fn_tt.write().await;
                    match fmap.get_mut(&f.schema_table) {
                        None => {
                            let mut submap = HashSet::new();
                            submap.insert(f.topic.clone());
                            fmap.insert(f.schema_table.clone(), submap);
                        }
                        Some(submap) => {
                            submap.insert(f.topic.clone());
                        }
                    }
                    //
                    let mut fmap = self.fn_id.write().await;
                    match fmap.get_mut(&f.topic) {
                        None => {
                            let mut submap = BTreeSet::new();
                            submap.insert(RpFnId::fromf(&f));
                            fmap.insert(f.topic.clone(), submap);
                        }
                        Some(submap) => {
                            submap.insert(RpFnId::fromf(&f));
                        }
                    }
                    map.insert(f.id, f.watch_init(self).await);
                }
                Some(fx) => {
                    fx.merge(f, self).await;
                }
            }
        }
        // [monty] one writer of the reasons, the master: nodes of different builds sharing the
        // table would each write their own view, and its trigger would flip it between them
        if has.contains("error") && self.master.load(Ordering::Relaxed) {
            self.held_back_errors(&schema, &held, &runs).await;
        }
        // [own-tables] one row's load keeps the other functions
        if reloads_all(x) {
            self.fns.write().await.retain(|k, _v| loaded.contains(&RpFnId { id: *k, ..RpFnId::default() }));
            self.unwatch_unused().await;
        }
        info!(self.log, "{}{}", LP, tr!("cfg.loaded", fns = self.fns.read().await.len(), tables = self.fn_tt.read().await.len(), topics = self.fn_id.read().await.len()));
        trace!(self.log, "{}{}", LP, tr!("cfg.loaded_all", fns = format!("{:?}", self.fns.read().await), tables = format!("{:?}", self.fn_tt.read().await), topics = format!("{:?}", self.fn_id.read().await)));
        Ok(())
    }


    /// [monty] `rppd_function.error` for the rows this load held back (their reason), and cleared for
    /// the rows it loaded that were held back before - only a held-back reason of rppd's own
    /// (RPPD-E175, RPPD-E176): a deploy's reason is never overwritten nor cleared. Written only
    /// when it changes: the row's own trigger brings it back to this load, which then writes
    /// nothing. The master's alone (reload_fs).
    async fn held_back_errors(&self, schema: &str, held: &[(i32, String)], runs: &[i32]) {
        for (id, why) in held {
            if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(format!(
                "update {}.rppd_function set error = $2 where id = $1 and error is distinct from $2 \
                 and (error is null or error like 'RPPD-E175 %' or error like 'RPPD-E176 %')", schema)))
                .bind(id).bind(why).execute(&self.db()).await {
                error!(self.log, "{}{}", LP, tr!("cfg.load_fns", sql = "rppd_function.error", err = e));
            }
        }
        if !runs.is_empty() {
            if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(format!(
                "update {}.rppd_function set error = null where id = any($1) and (error like 'RPPD-E175 %' or error like 'RPPD-E176 %')", schema)))
                .bind(runs).execute(&self.db()).await {
                error!(self.log, "{}{}", LP, tr!("cfg.load_fns", sql = "rppd_function.error", err = e));
            }
        }
    }

    /// init
    pub async fn init(
        c: RppdConfig,
        #[cfg(feature = "etcd-provided")] etcd: etcds::cluster::EtcdNode,
        log: Logger,
        #[cfg(feature = "tracer")] tracer: Option<SdkTracer>,
    ) -> Result<Self, String> {
        let pool = PgPoolOptions::new()
            .max_connections(1)  // use only on init
            // its one connection waits on no row for long: the triggers' calls need it within
            // 100 ms (rppd.h), and the monitor its master check
            .after_connect(|c, _| Box::pin(async move {
                sqlx::query("set lock_timeout = '5s'").execute(&mut *c).await.map(|_| ())
            }))
            .connect(c.db_url().as_str()).await
            .map_err(|e| tr!("cfg.connect_db", url = c.db_url(), err = e))?;
        // [breaker] an installed rppd's tables brought up to date from rppd.yaml
        crate::schema::upgrade(&pool, c.db_url().as_str(), c.schema.as_str(), &log).await;
        // getting cluster
        let mut nodes = BTreeMap::new();
        let mut node_connections = BTreeMap::new();
        let mut node_id = HashMap::new();
        let sql = RpHost::select_active(&c); // init
        let mut cfg_db = true;
        let r = match sqlx::query_as::<_, RpHost>(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(&pool).await
            .map_err(|e| tr!("cfg.load_nodes", sql = sql, err = e)) {
            Ok(r) => r,
            Err(e) => {
                warn!(log, "[py] {}", e);
                cfg_db = false;
                vec![]
            }
        };
        debug!(log, "{}{}", LP, tr_lazy!("cfg.loaded_for", what = format!("{:?}", r), name = c.name));
        let mut master = false; // master is present and up
        let mut found_self = false; // is self registered
        let mut found_self_master = false; // is self registered
        let mut id = 0;
        let mut master_id = 0;
        // Match self by bind address as well as by name. Embedded in a cluster,
        // the rppd_config rows are written from the cluster's own node roster,
        // where every node knows its peers' host:port but not their local
        // `name` - so host is the only identity every writer can supply.
        let self_host = format!("{}:{}", c.bind, c.port);
        for n in r {
            if n.master.unwrap_or(false) {
                master_id = n.id;
            }
            if n.host_name == c.name || n.host == self_host {
                found_self = true;
                id = n.id;
                found_self_master = n.master.unwrap_or(false);
                master = master || found_self_master
            } else {
                let node = n.connect().await;
                master = master || n.master.unwrap_or(false) && node.is_ok();
                node_connections.insert(n.id, node);
                node_id.insert(n.host.clone(), n.id);
                nodes.insert(n.id, n);
            }
        }

        let (sender, rsvr) = mpsc::channel(c.max_queue_size);
        let (cfg_sender, cfg_rsvr) = mpsc::channel(c.max_queue_size);
        let (kv_sender, kv_rsvr) = mpsc::channel(c.max_queue_size);
        let (event, event_rsvr) = mpsc::channel(c.max_queue_size);

        #[cfg(feature = "etcd-embeded")]
        let etcd = EtcdConnector::init(&c, &log, #[cfg(feature = "tracer")] tracer.clone()).await;
        #[cfg(feature = "etcd-provided")]
        let etcd = EtcdConnector::new(etcd, &c, &log).await;
        #[cfg(feature = "etcd-external")]
        let etcd = EtcdConnector::connect(&c, &log).await;


        let consume = c.consume;
        let cluster = RppdNodeCluster {
            cfg: Arc::new(RwLock::new(c)),
            cfg_db,
            master: Arc::new(AtomicBool::new(false)),
            master_epoch: Arc::new(AtomicU64::new(0)),
            started: Arc::new(AtomicBool::new(false)),
            consume: Arc::new(AtomicBool::new(consume)),
            node_id: Arc::new(AtomicI32::new(id)),
            master_id: Arc::new(AtomicI32::new(master_id)),
            max_db_connections: Arc::new(AtomicU16::new(10)),
            max_context: Arc::new(AtomicU16::new(0)),
            running: Arc::new(AtomicI32::new(0)),
            retry_pending: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            db: pool,
            nodes: Arc::new(RwLock::new(nodes)),
            stat: Arc::new(RwLock::new(ClusterStat::default())),
            node_connections: Arc::new(RwLock::new(node_connections)),
            node_ids: Arc::new(RwLock::new(node_id)),
            sender,
            reconfiguration: cfg_sender,
            queue: Arc::new(Default::default()),
            fns: Arc::new(Default::default()),
            testing: Arc::new(Default::default()),
            test_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            fns_stale: Arc::new(AtomicU8::new(0)),
            cron_stale: Arc::new(AtomicU8::new(0)),
            hosts_stale: Arc::new(AtomicU8::new(0)),
            reload_clock: Arc::new(AtomicU32::new(0)),
            fn_tt: Arc::new(Default::default()),
            fn_id: Arc::new(Default::default()),
            exec: Arc::new(Default::default()),
            #[cfg(feature = "monty")]
            monty: Arc::new(tokio::sync::OnceCell::new()),
            #[cfg(feature = "monty")]
            monty_db: Arc::new(tokio::sync::OnceCell::new()),
            calls_day: Arc::new(Default::default()),
            cron: Arc::new(RwLock::new(CronContext {
                crons: BTreeMap::new(),
                jobs: Default::default(),
                log: log.clone(),
                started: chrono::Utc::now(),
                cadence_on: false,
                cadence_epoch: 0,
            })),
            cadence_seen: Arc::new(std::sync::Mutex::new(Default::default())),
            etcd: Arc::new(RwLock::new(etcd)),
            breakers: Arc::new(std::sync::Mutex::new(Default::default())),
            breaker_store: Arc::new(AtomicBool::new(false)),
            shapers: Arc::new(std::sync::Mutex::new(Default::default())),
            #[cfg(feature = "tracer")]
            metrics: Arc::new(std::sync::RwLock::new(None)),
            kv_sender,
            event,
            watchers: Arc::new(Default::default()),
            log,
            #[cfg(feature = "tracer")] tracer: Arc::new(RwLock::new(tracer)),
        };

        cluster.run(rsvr, cfg_rsvr, kv_rsvr, event_rsvr,
                    !found_self, !master && !found_self_master).await;
        info!(cluster.log, "{}{}", LP, tr!("cfg.created"));
        Ok(cluster)
    }

    /// prepare to run code on startup and background
    async fn run(&self,
                 mut rsvr: Receiver<Option<RpFnLog>>,
                 mut cfg_rsvr: Receiver<ConfigurationRequest>,
                 mut kv_rsvr: Receiver<MessageRequest>,
                 mut event_rsvr: Receiver<DbEventRequest>,
                 self_register: bool,
                 self_master: bool) {
        let ctx = self.clone();
        let ctxm = self.clone();

        tokio::spawn(async move { // will execute as background, but will try to connect to this host
            if let Err(e) = ctx.start_bg(self_register, self_master).await {
                crit!(ctx.log, "[rppd] {}", tr!("cfg.start_failed", err = e));
            } else {
                tokio::spawn(async move {
                    ctxm.start_monitoring().await;
                });
                while let Some(ci) = rsvr.recv().await {
                    ctx.execute(ci).await
                }
            }
        });
        let cfg_ctx = self.clone();
        tokio::spawn(async move {
            while let Some(m) = cfg_rsvr.recv().await {
                if let Err(e) = cfg_ctx.re_confgiure(m).await {
                    error!(cfg_ctx.log, "{}{}", LP, e);
                }
            }
        });
        let ctx = self.clone();
        tokio::spawn(async move {
            while let Some(m) = kv_rsvr.recv().await {
                if let Err(e) = ctx.message(Request::new(m)).await {
                    error!(ctx.log, "{}{}", LP, e);
                }
            }
        });
        let ectx = self.clone();
        tokio::spawn(async move {
            while let Some(m) = event_rsvr.recv().await {
                if let Err(e) = ectx.event_impl(m).await {
                    error!(ectx.log, "{}{}", LP, e);
                }
            }
        });
    }

    /// Make sure something comes back for a queued event.
    ///
    /// The executor is token driven: every completed execution sends `None`,
    /// which picks the next queued item. Each path that shelves an event because
    /// the context pool is at capacity used to return WITHOUT putting a token
    /// back, so every such event destroyed one. Once the in-flight executions
    /// drained, the token count reached zero and the node stopped executing
    /// anything at all while its queue still held work - until a restart. That
    /// is why throughput tracked `max_db_connections` and then simply stopped.
    ///
    /// Only one retry is kept outstanding, so a burst of shelved events does not
    /// turn into a burst of wake-ups.
    pub(crate) fn respawn_drive(&self) {
        if self.retry_pending.swap(true, Ordering::Relaxed) {
            return; // one is already on its way
        }
        let sender = self.sender.clone();
        let pending = self.retry_pending.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(RETRY_DRIVE_MS)).await;
            pending.store(false, Ordering::Relaxed);
            let _ = sender.send(None).await;
        });
    }

    /// Drop python contexts that have aged out of the pool and hand their slots
    /// back, returning how many were retired. `max_context` counts contexts that
    /// EXIST, so it has to come down when they are retired or the pool can never
    /// recover. Safe to call at any time: it only removes contexts nobody holds.
    async fn reap_contexts(&self) -> u16 {
        let mut rm = 0;
        self.exec.write().await
            .retain(|p| if let Ok(pp) = p.try_lock() {
                if pp.alive() { true } else {
                    rm += 1;
                    false
                }
            } else { true });
        if rm > 0 {
            let max = self.max_context.load(Ordering::Relaxed);
            self.max_context.store(max.saturating_sub(rm), Ordering::Relaxed);
        }
        rm
    }

    pub(crate) async fn check_fn(&self, table_name: &String) -> BTreeMap<i32, RpFnId> {
        // fns first: reload_fs and merge write fn_tt/fn_id only while holding
        // fns for write, so this order cannot deadlock against them
        let fns = self.fns.read().await;
        let topics = match self.fn_tt.read().await.get(table_name) {
            Some(t) => t.clone(),
            None => return BTreeMap::new(),
        };
        trace!(self.log, "{}", tr!("cfg.topics", topics = format!("{:?}", topics), table = table_name));
        let by_topic = self.fn_id.read().await;
        own_fns(table_name, &topics, &by_topic, &fns)
    }

    /// find topic, fnb_id and node_id by table
    /// synchroniously on client DB transaction store log, if configured
    // TODO if requested from master, than perform queueing
    #[inline]
    pub(crate) async fn prepare(&self,
                                fn_ids: BTreeMap<i32, RpFnId>,
                                pks: &Vec<PkColumn>,
                                event: DbAction,
                                value: &Option<(String, Vec<u8>)>,
                                traceparent: &str,
    ) -> Result<ScheduleResult, String>
    {
        debug_assert!(!fn_ids.is_empty());
        let mut non_pk_column = vec![];
        let mut fn_logs = vec![];
        let mut trig_value = HashMap::new();
        for p in pks {
            if let Some(pk) = &p.pk_value {
                trig_value.insert(p.column_name.clone(), match pk {
                    IntValue(v) => v.to_string(),
                    BigintValue(v) => v.to_string(),
                    StringValue(v) => v.clone(),
                });
            }
        }
        let node_id = self.node_id.load(Ordering::Relaxed);

        let map = self.fns.read().await;
        for (fn_id, rn_fn_id) in &fn_ids {
            if let Some(f) = map.get(fn_id) {
                let is_dot = f.is_dot();

                if is_dot && !trig_value.contains_key(&f.topic.clone().split_off(1)) {
                    non_pk_column.push(f.to_repeat_result());
                }

                if non_pk_column.is_empty() {
                    fn_logs.push(RpFnLog {
                        id: 0,
                        node_id,
                        fn_id: f.id,
                        took_ms: None,
                        uuid: None,
                        key: value.as_ref().map(|(k, _)| k.clone()), // None for db trigger, one
                        value: value.as_ref().map(|(_, v)| v.clone()), // None for db trigger, one
                        rn_fn_id: Some(rn_fn_id.clone()),
                        attempt: 0,
                        shaped: false,
                        parked: None,
                        granted: None,
                        traceparent: Some(traceparent.to_string()).filter(|t| !t.is_empty()), // [otel]
                        refused: false,
                        trig_type: event as i32,
                        trig_value: Some(sqlx::types::Json::from(trig_value.clone())),
                        started_at: Utc::now(),
                        error_msg: None,
                        output: None,
                        fn_idp: Some(RpFnId::fromf(f)),
                        started: Some(Instant::now()),
                    }
                    );
                }
            }
        }

        // not held across the inserts below: a reload's write waits for it, this for the one
        // connection, and whoever holds that may have its own trigger's call waiting behind the write
        drop(map);

        if !non_pk_column.is_empty() {
            trace!(self.log, "{}", tr!("cfg.repeat", columns = format!("{:?}", non_pk_column)));
            return Ok(ScheduleResult::Repeat(non_pk_column));
        }
        let schema = &self.cfg.read().await.schema.clone();
        let mut res = Vec::with_capacity(fn_logs.len());
        for fl in fn_logs {
            if let Some(ref rn) = fl.rn_fn_id {
                if rn.save {
                    let r = if rn.trig_value {
                        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(RpFnLog::insert_v(schema)))
                            .bind(fl.node_id)
                            .bind(fl.fn_id)
                            .bind(fl.trig_type)
                            .bind(fl.trig_value.clone())
                            .fetch_one(&self.db()).await.map_err(|e| e.to_string())?
                    } else {
                        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(RpFnLog::insert(schema)))
                            .bind(fl.node_id)
                            .bind(fl.fn_id)
                            .bind(fl.trig_type)
                            .fetch_one(&self.db()).await.map_err(|e| e.to_string())?
                    };
                    res.push(RpFnLog { id: r, ..fl });
                } else {
                    res.push(RpFnLog { uuid: Some(Uuid::new_v4()), ..fl });
                };
            }
        }
        trace!(self.log, "{}", tr!("cfg.prepared", n = res.len()));
        Ok(ScheduleResult::Some(res))
    }


    /// try to self register as master if needed, return node_id
    #[allow(unused)]
    async fn start_bg(&self, insert: bool, master: bool) -> Result<(), String> {
        let pool = self.db();
        let (schema, table, name, host) = { let cfg = self.cfg.read().await;
            (cfg.schema.clone(), cfg.table.clone(), cfg.name.clone(), format!("{}:{}", cfg.bind, cfg.port))
        };

        #[cfg(not(feature = "lib-embedded"))]
        {
            // [monty] no master role for a node that lacks a runtime its functions need, while a
            // live peer has them (rd_monitor.rs master_defers)
            let master = master && match self.master_defers().await {
                Some(why) => { info!(self.log, "{}{}", LP, why); false }
                None => true,
            };
            if insert {
                info!(self.log, "{}{}", LP, if master { tr!("cfg.register_master", host = host, name = name) } else { tr!("cfg.register", host = host, name = name) });
                let sql = INSERT_HOST
                    .replace("%SCHEMA%", schema.as_str())
                    .replace("%TABLE%", table.as_str());
                let id = sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(sql))
                    .bind(&host)
                    .bind(&name)
                    .bind(if master { Some(true) } else { None })
                    .fetch_one(&self.db()).await
                    .map_err(|e| tr!("cfg.register_failed", err = e))?;

                self.node_id.store(id, Ordering::Relaxed);
                info!(self.log, "{}{}", LP, tr!("cfg.registered", host = host));
            }
            let id = self.node_id.load(Ordering::Relaxed);
            self.write_runtimes(id).await;

            if !insert && master {
                info!(self.log, "{}{}", LP, tr!("cfg.mark_master", host = host, name = name));
                let sql = UP_MASTER
                    .replace("%SCHEMA%", schema.as_str())
                    .replace("%TABLE%", table.as_str());
                if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).execute(&pool).await {
                    error!(self.log, "{}{}", LP, e);
                }
            }

            let sql = "select master from %SCHEMA%.%TABLE% where id = $1"
                .replace("%SCHEMA%", schema.as_str())
                .replace("%TABLE%", table.as_str())
                ;

            // [master] true or NULL (pg_setup.sql: unique): a node that is not the master reads
            // NULL - decoded as a bool it stopped the second node's start (RPPD-E025)
            let master = sqlx::query_scalar::<_, Option<bool>>(sqlx::AssertSqlSafe(sql))
                .bind(id)
                .fetch_one(&pool).await
                .map_err(|e| e.to_string())?
                .unwrap_or(false);
            if master {
                self.master.store(true, Ordering::Relaxed);
                self.master_id.store(id, Ordering::Relaxed);
            }
        }

        debug!(self.log, "{}{}", LP, tr_lazy!("cfg.loading_fns"));
        self.reload_fs(&None).await?;
        // [breaker] this node's open breakers as it left them
        self.breaker_restore().await;

        // load messages to internal queue from fn_log, check timeout and execution status,
        // [test] a test's row is no event: not run again
        let tests = if crate::rd_test::table_columns(&self.db(), &schema, "rppd_function_log").await.unwrap_or_default().contains("test_level") {
            " and test_level is null" } else { "" };
        for l in sqlx::query_as::<_, RpFnLog>(
            sqlx::AssertSqlSafe(format!("{} where took_ms is null{} order by id", RpFnLog::select(&schema), tests)))
            .fetch_all(&self.db()).await.map_err(|e| e.to_string())? {
            self.queueing(l, false).await; // append loaded on startup
        }

        debug!(self.log, "{}{}", LP, tr_lazy!("cfg.loading_cron"));
        let _ = self.reload_cron(&None).await;

        // set STARTED
        self.started.store(true, Ordering::Relaxed);
        Ok(())
    }


    /// primary loop of event execution. If None, then take from queue
    /// call by receive
    #[inline]
    async fn execute(&self, f: Option<RpFnLog>) {
        trace!(self.log, "{}", tr!("cfg.invoke", what = format!("{:?}", f)));
        let (schema, db_url) = { let cfg = self.cfg.read().await;
            (cfg.schema.clone(), cfg.db_url.clone())
        };
        let f = match f {
            None => match self.queue.write().await.pick_one() {
                None => { // nothing to execute from topics or not ready as a queue
                    self.reap_contexts().await;
                    return;
                }
                Some(f) => f
            }
            Some(f) => f
        };

        if f.took_ms.is_some() { // the function execution already completed
            // [breaker] its line's in-progress mark goes first, then its breaker
            // counts it and the event is acknowledged, retried or dead-lettered
            let topic = self.fns.read().await.get(&f.fn_id).map(|fc| fc.to_topic(&f));
            if let Some(topic) = topic {
                self.queue.write().await.done(&f, topic);
            }
            self.breaker_done(&f).await;
            // [shaper] a slot frees: the limit adapts, a waiting call goes
            self.shaper_done(&f).await;
            if !self.master.load(Ordering::Relaxed)
                && let Some(node) = self.node_connections.read().await.get(&self.master_id.load(Ordering::Relaxed))
                    && let Ok(master) = node {
                        // notify master about completion of function execution and trigger to pick a next event in a queue
                        let _ = master.lock().await.complete(self.peer(StatusRequest {
                            config_schema_table: schema.clone(),
                            node_id: self.node_id.load(Ordering::Relaxed),
                            fn_log: Some(
                                if f.id > 0 {
                                    status_request::FnLog::FnLogId(f.id)
                                } else {
                                    status_request::FnLog::Uuid(f.uuid.unwrap_or(Uuid::new_v4()).to_string())
                                }
                            ),
                        }).await).await;
                    }
            // info!("re-send1");
            if let Err(e) = self.sender.send(None).await {
                warn!(self.log, "{}{}", LP, e);
            }
            return;
        }

        let max_con_cfg = self.max_db_connections.load(Ordering::Relaxed);
        // [monty] removed, or held back by its runtime since it was queued: the call's log row says
        // so, not the node's log alone - written with no lock of the functions held
        if !self.fns.read().await.contains_key(&f.fn_id) {
            let e = tr!("cfg.no_fn", id = f.fn_id);
            error!(self.log, "{}{}", LP, e);
            f.update_err(e, self.db(), &schema, &self.log).await;
            return;
        }
        match self.fns.read().await.get(&f.fn_id) {
            None => {
                error!(self.log, "{}{}", LP, tr!("cfg.no_fn", id = f.fn_id));
            }
            Some(fc) => {
                // [shaper] within the function's limit and rate cap, then [breaker]
                // past its breaker - a call the breaker holds gives its slot back
                let f = match self.shaper_gate(fc, f).await {
                    Some(f) => f,
                    None => return,
                };
                let f = match self.breaker_gate(fc, f).await {
                    Some(f) => f,
                    None => { self.shaper_undo(fc).await; return; }
                };
                // [ceilings] one of the instance's calls of the day, taken now: past them the call
                // fails without running - its log row says why; it is done with (acknowledged, its
                // line freed) but neither retried nor counted by its breaker and shaper
                let day_cap = self.cfg.read().await.ceilings.calls_a_day;
                let day = crate::ceilings::today();
                if day_cap > 0 && !self.calls_day.lock().unwrap_or_else(|p| p.into_inner()).take(day, day_cap) {
                    let e = tr!("cfg.day_full", calls = day_cap);
                    warn!(self.log, "{}{}", LP, e);
                    self.breaker_undo(fc.id);
                    f.update(0, Err(e.clone()), self.db(), &schema, &self.log).await;
                    if let Err(x) = self.sender.send(Some(RpFnLog { took_ms: Some(0), error_msg: Some(e), refused: true, ..f })).await {
                        warn!(self.log, "{}{}", LP, x);
                    }
                    return;
                }
                // [ceilings] a call taken above that does not run after all gives it back
                let give_back = || if day_cap > 0 { self.calls_day.lock().unwrap_or_else(|p| p.into_inner()).give_back(day); };
                let started = Instant::now();

                // [monty] a context of this function's own runtime
                let rt = crate::engine::Runtime::of(&fc.runtime).unwrap_or(crate::engine::Runtime::CPython);
                let mut c = self.pop_context(rt).await;
                if c.is_none() {
                    // No free context. Retire the ones that aged out BEFORE
                    // refusing: `max_context` counts contexts that exist, and the
                    // only other place it comes down needs the queue to be empty
                    // at that instant - which sustained load never reaches. Once
                    // it reached max_db_connections every event re-queued forever
                    // and the node stopped executing anything until a restart.
                    if self.reap_contexts().await > 0 {
                        c = self.pop_context(rt).await;
                    }
                }
                if c.is_none() && max_con_cfg <= self.max_context.load(Ordering::Relaxed) {
                    give_back();
                    self.breaker_undo(fc.id); // [breaker] not run after all
                    self.shaper_undo(fc).await; // [shaper] its slot back; it asks again
                    let f = RpFnLog { shaped: false, ..f };
                    let _ = self.queueing(f, true).await; // re-queing, put back to queue
                    self.respawn_drive(); // ...and come back for it
                    return;
                }
                let p = match c {
                    None => {
                        // CPython's failure is a connection's (E028); a build with no runtime says so itself (E175)
                        let p = match self.new_context(fc).await
                            .map_err(|e| if cfg!(feature = "python") { tr!("cfg.connect_py", url = &db_url, err = e) } else { e }) {
                            Ok(p) => p,
                            Err(e) => {
                                give_back();
                                self.breaker_undo(fc.id); // [breaker] not run after all
                                self.shaper_undo(fc).await;
                                error!(self.log, "{}{}", LP, e);
                                f.update_err(e, self.db(), &schema, &self.log).await;
                                return;
                            }
                        };
                        self.max_context.fetch_add(1, Ordering::Relaxed);
                        Mutex::new(p)
                    }
                    Some(p) => p
                };
                // [shaper] it starts now: a token taken earlier - a context made
                // on the way - is dated here
                self.shaper_started(fc, &f);
                self.running.fetch_add(1, Ordering::Relaxed);

                // thread this >
                let exec = self.exec.clone();
                let db = self.db();
                let schema = self.cfg.read().await.schema.clone();
                let queue = self.sender.clone();
                let fc = fc.clone();
                let run = self.running.clone();
                let log = self.log.clone();
                let _name = fc.schema_table.clone();
                // [otel] the call's span: a child of the trace its event continues (the
                // committing transaction's), and TRACE in Python is the span's own
                #[cfg(feature = "tracer")]
                let mut s = self.tracer.read().await.as_ref().map(|t| crate::trace::pp_span(t, _name, &f, fc.id,
                    self.node_id.load(Ordering::Relaxed)));
                #[cfg(feature = "tracer")]
                let f = RpFnLog { traceparent: s.as_ref().and_then(crate::trace::traceparent_of).or(f.traceparent), ..f };
                tokio::spawn(async move {
                    // invoke() runs the Python function SYNCHRONOUSLY. Calling it
                    // straight from an async task blocks a whole runtime worker
                    // for the duration, and on a small node (one core = one
                    // worker) that starves every other task: the completions that
                    // would return contexts to the pool and send the next drive
                    // token, the gRPC server, and the cluster ping/apply loops.
                    // block_in_place hands the rest of the runtime to another
                    // thread while Python runs.
                    let r = {
                        let mut ctx = p.lock().await;
                        tokio::task::block_in_place(|| ctx.invoke(&f, &fc))
                    };

                    // [breaker] the etcd message is acknowledged once the event is
                    // done with (breaker_done): a retried one is not yet
                    match &r {
                        Ok(_) => debug!(log, "{}{}", LP, tr_lazy!("cfg.ran", table = fc.schema_table, topic = fc.topic)),
                        Err(e) => {
                            #[cfg(feature = "tracer")] {
                                let event = e.clone();
                                let _ = s.as_mut()
                                    .map(|s| s.add_event(event, vec![]));
                            }
                            error!(log, "{}{}", LP, tr!("cfg.run_failed", table = fc.schema_table, topic = fc.topic, err = e))
                        },
                    }
                    
                    let sec = started.elapsed().as_millis() as i64;
                    #[cfg(feature = "tracer")] let _ = s.as_mut().map(|s| s.add_event("log", vec![]));
                    if RppdNodeCluster::will_retry(&fc, &f, r.is_err()) {
                        // [breaker] retried: the log row keeps took_ms null, so a
                        // restart still has the event
                        f.update_err(r.clone().err().unwrap_or_default(), db, &schema, &log).await;
                    } else {
                        f.update(sec, r.clone(), db, &schema, &log).await;
                    }
                    exec.write().await.push_front(p);
                    run.fetch_sub(1, Ordering::Relaxed);
                    if let Err(e) =
                        queue.send(Some(RpFnLog { took_ms: Some(sec), error_msg: r.err(), ..f })).await {
                        warn!(log, "{}{}", LP, e);
                    }
                });
            }
        }
    }


    /// prepare to execute: put into queue or send to
    // TODO link the queue (if use) to the node, if that node no longer available, than link to another one
    #[inline]
    pub(crate) async fn queueing(&self, l: RpFnLog, push_back: bool) {
        trace!(self.log, "{}", tr!("cfg.queueing", what = format!("{:?}", l)));
        let (topic, fn_id, tbl) = if let Some(f) = self.fns.read().await.get(&l.fn_id) {
            (f.to_topic(&l), l.fn_idp.to_owned().unwrap_or(RpFnId::fromf(f)), f.schema_table.clone())
        } else { ("".to_string(), RpFnId::default(), "".to_string()) }; // should not happens

        if push_back { // queue not ready to pick next
            let mut queues = self.queue.write().await;
            match &l.started {
                None => queues.put_one(l, topic, fn_id, true),
                Some(_uid) => queues.return_back(l, topic)
            }
        } else {
            match self.pick_node().await {
                None => {
                    if self.max_db_connections.load(Ordering::Relaxed) > self.max_context.load(Ordering::Relaxed) {
                        let _ = self.sender.send(Some(l)).await; // queueing()
                    } else {
                        self.queue.write().await.put_one(l, topic, fn_id, false);
                        self.respawn_drive(); // parked at capacity - come back for it
                    }
                }
                Some(node_id) => if let Some(node) = self.node_connections.read().await.get(&node_id)
                    && let Ok(node) = node {
                        let node_id = self.node_id.load(Ordering::Relaxed);
                        match node.lock().await.event(self.peer(l.to_event(tbl, node_id)).await).await {
                            Ok(_) => {}
                            Err(_) => {
                                // TODO mark node fail
                                self.queue.write().await.put_one(l, topic, fn_id, false);
                            }
                        }
                    }
            }
        }
    }
}


#[cfg(test)]
mod tests {
    #![allow(warnings, unused)]


  #[tokio::test]
    async fn test_p() {
        let mut cnt = 0;
        let mut v = vec![1, 2, 3];
        v.retain(|x| if *x > 2 { true } else {
            cnt += 1;
            false
        });
        assert_eq!(v, vec![3]);
        assert_eq!(cnt, 2);
    }

    /// [own-tables] a table told changed reloads for RELOAD_TICKS ticks, then not; told
    /// again, again. Only a load of every row can tell a function is gone
    #[test]
    fn a_changed_table_reloads_for_a_few_ticks() {
        use std::sync::atomic::{AtomicU8, Ordering};
        let stale = AtomicU8::new(0);
        assert!(!super::stale_tick(&stale), "not told");
        stale.store(super::RELOAD_TICKS, Ordering::Relaxed);
        for _ in 0..super::RELOAD_TICKS {
            assert!(super::stale_tick(&stale));
        }
        assert!(!super::stale_tick(&stale), "done");
        assert!(super::reloads_all(&None));
        let key = rppd_common::protogen::rppc::PkColumn::default();
        let mut one = rppd_common::protogen::rppc::DbEventRequest::default();
        assert!(super::reloads_all(&Some(one.clone())), "no key: every row");
        one.pks.push(key);
        assert!(!super::reloads_all(&Some(one)), "one row's: the others stay");
    }

    /// [own-tables] told or not, a whole reload comes every WHOLE_RELOAD_TICKS: nothing a slow
    /// writer committed stays unseen
    #[test]
    fn the_tables_are_reloaded_whole_now_and_then() {
        let clock = std::sync::atomic::AtomicU32::new(0);
        let whole: Vec<u32> = (1..=2 * super::WHOLE_RELOAD_TICKS).filter(|_| super::whole_tick(&clock)).collect();
        assert_eq!(whole, vec![super::WHOLE_RELOAD_TICKS, 2 * super::WHOLE_RELOAD_TICKS]);
    }

    fn f(id: i32, table: &str, topic: &str) -> super::RpFn {
        super::RpFn { id, code: String::new(), checksum: String::new(), schema_table: table.to_string(),
            topic: topic.to_string(), queue: true, cleanup_logs_min: 0, priority: 1,
            fn_logging: false, verbose_debug: false, secret_names: None,
            breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900,
            max_attempts: 0, notify_q: None, dlq: None,
            max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1, max_backlog: 0,
            test_level: None, test_timestamp: None, runtime: "CPython".into() }
    }

    /// the maps reload_fs builds: table -> topics, topic -> functions, id -> function
    fn maps(list: &[super::RpFn]) -> (HashMap<String, HashSet<String>>, HashMap<String, BTreeSet<super::RpFnId>>, BTreeMap<i32, super::RpFn>) {
        let (mut tt, mut ti, mut fns) = (HashMap::new(), HashMap::new(), BTreeMap::new());
        for x in list {
            tt.entry(x.schema_table.clone()).or_insert_with(HashSet::new).insert(x.topic.clone());
            ti.entry(x.topic.clone()).or_insert_with(BTreeSet::new).insert(super::RpFnId::fromf(x));
            fns.insert(x.id, x.clone());
        }
        (tt, ti, fns)
    }

    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

    #[test]
    fn an_event_fires_only_its_own_tables_functions() {
        // topology 92c: seven functions, all on the default topic ''
        let list = [f(9201, "/q/cad_pp", ""), f(9206, "/q/cad_watch", ""), f(9207, "/q/cad_deadline", ""),
            f(9205, "public.cad_plain", ""), f(1, "public.a", "shared"), f(2, "public.b", "shared"),
            f(3, "public.a", ".id")];
        let (tt, ti, fns) = maps(&list);
        let fire = |t: &str| super::own_fns(t, tt.get(t).unwrap(), &ti, &fns).keys().cloned().collect::<Vec<i32>>();
        assert_eq!(fire("/q/cad_deadline"), vec![9207]);
        assert_eq!(fire("/q/cad_watch"), vec![9206]);
        assert_eq!(fire("/q/cad_pp"), vec![9201]);
        // a shared named topic is one ordering line, not a fan-out across tables
        assert_eq!(fire("public.a"), vec![1, 3]);
        assert_eq!(fire("public.b"), vec![2]);
    }

    #[test]
    fn a_removed_function_does_not_fire() {
        let list = [f(1, "/q/a", ""), f(2, "/q/a", "")];
        let (tt, ti, mut fns) = maps(&list);
        fns.remove(&2); // reload_fs retains fns but leaves fn_id as it was
        assert_eq!(super::own_fns("/q/a", tt.get("/q/a").unwrap(), &ti, &fns).len(), 1);
    }
}
#[cfg(test)]
#[path = "rd_config_cov_test.rs"]
mod cov_test;
