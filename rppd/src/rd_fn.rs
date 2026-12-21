// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
/*%LPH%*/

#![allow(unused_variables)]

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
#[cfg(feature = "python")]
use std::ffi::CString;
use std::time::Instant;

use chrono::Utc;
#[cfg(feature = "python")]
use pyo3::PyErr;
#[cfg(feature = "python")]
use pyo3::exceptions::PyTypeError;
use slog::{error, Logger};
use sqlx::{Pool, Postgres};
use uuid::Uuid;
use rppd_common::protogen::rppc::{db_event_request, pk_column, DbEventRequest, PkColumn};
use crate::call::FnCall;
use crate::rd_config::{RppdNodeCluster, TopicType};
use crate::LP;

/// `%OPTIONAL%`: the columns of `OPTIONAL_FN_COLUMNS`, each read where the table
/// has it and its default where it does not - they are declared in rppd.yaml
/// (SchemaGuard adds them, schema.rs), but an install made by the extension's
/// CREATE-only script, or by hand, may lack them, and a select naming a missing
/// column would load no function at all (rd_config.rs `reload_fs`).
pub(crate) const SELECT_FN: &str = "select id, code, checksum, schema_table, topic, queue, cleanup_logs_min, priority, fn_logging, verbose_debug, %OPTIONAL% from %SCHEMA%.rppd_function ";

/// (column, its value where the table lacks it): [skv] secret_names; [breaker] the
/// breaker's settings, off by default; [test] no test
pub(crate) const OPTIONAL_FN_COLUMNS: [(&str, &str); 17] = [
    ("secret_names", "null::text"),
    ("breaker_fails", "0"),
    ("breaker_slow_ms", "0"),
    ("breaker_open_sec", "30"),
    ("breaker_open_max_sec", "900"),
    ("max_attempts", "0"),
    ("notify_q", "null::varchar"),
    ("dlq", "null::varchar"),
    ("max_parallel", "0"),
    ("min_parallel", "1"),
    ("target_ms", "0"),
    ("rate_per_sec", "0"),
    ("burst", "1"),
    ("max_backlog", "0"),
    // [monty] the runtime: an install without the column runs every function as before, on CPython
    ("runtime", "'CPython'::varchar"),
    ("test_level", "null::int"),
    ("test_timestamp", "null::timestamptz"),
];

/// SELECT_FN for a table with these columns
pub(crate) fn select_fn(schema: &str, has: &HashSet<String>) -> String {
    // [test] both test columns, or no test: a level without its timestamp would never be
    // stamped, and tested at every start
    let tests = has.contains("test_level") && has.contains("test_timestamp");
    let optional: Vec<String> = OPTIONAL_FN_COLUMNS.iter()
        .map(|(c, def)| if has.contains(*c) && (tests || !c.starts_with("test_")) { c.to_string() } else { format!("{} as {}", def, c) })
        .collect();
    SELECT_FN.replace("%SCHEMA%", schema).replace("%OPTIONAL%", optional.join(", ").as_str())
}

/// Rust Python Function
#[derive(sqlx::FromRow, Debug, Clone)]
pub struct RpFn {
    pub(crate) id: i32,
    pub(crate) code: String,
    pub(crate) checksum: String,
    /// The rppd_event() must trigger on the corresponding "schema_table" to fire the function, 
    /// see topic to identify execution order';
    pub(crate) schema_table: String,
    /// Options are:
    /// - "": queue/topic per table (see schema_table);
    /// - ".{column}": queue per value of the column "id" in this table, the value type must be int;
    /// - "{any_name}": global queue i.e. multiple tables can share the same queue/topic';
    pub(crate) topic: String,
    /// max concurrent event execution on the topic to make queue
    /// 'if queue, then perform consequence events execution for the same topic. 
    /// Ex: if the "topic" is ".id" and not queue, then events for same row will execute in parallel';
    pub(crate) queue: bool,
    pub(crate) cleanup_logs_min: i32,
    /// queue priority
    pub(crate) priority: i32,
    pub(crate) fn_logging: bool,
    #[cfg_attr(not(feature = "python"), allow(dead_code))] // [monty] read by err_msg, a runtime's
    pub(crate) verbose_debug: bool,
    /// [skv] the secret store's names this function may open as `SECRET`,
    /// separated by commas or whitespace (py.rs)
    pub(crate) secret_names: Option<String>,
    /// [breaker] failures in a row that open the breaker; 0 = none (breaker.rs)
    pub(crate) breaker_fails: i32,
    /// [breaker] a call slower than this counts as failed; 0 = off
    pub(crate) breaker_slow_ms: i32,
    pub(crate) breaker_open_sec: i32,
    pub(crate) breaker_open_max_sec: i32,
    /// [breaker] attempts per event before it is dead-lettered; 0 = no retry
    pub(crate) max_attempts: i32,
    /// [breaker] the breaker's transitions go to this /q/ queue
    pub(crate) notify_q: Option<String>,
    /// [breaker] events that failed max_attempts times go to this /q/ queue
    pub(crate) dlq: Option<String>,
    /// [shaper] the adaptive limit's ceiling; 0 = no shaping (shaper.rs)
    pub(crate) max_parallel: i32,
    pub(crate) min_parallel: i32,
    /// [shaper] the latency target; 0 = learned
    pub(crate) target_ms: i32,
    /// [shaper] a hard cap of calls per second; 0 = none
    pub(crate) rate_per_sec: i32,
    pub(crate) burst: i32,
    /// [shaper] waiting events over this send a backlog notice; 0 = none
    pub(crate) max_backlog: i32,
    /// [test] the level test(level) of the code runs at - on deploy, and while
    /// `test_timestamp` is NULL (rd_test.rs); None: no test
    pub(crate) test_level: Option<i32>,
    /// [test] when test(level) last ran on deploy; None with a level: due at once - a new
    /// function, or one deployed with test_timestamp = null
    pub(crate) test_timestamp: Option<chrono::DateTime<Utc>>,
    /// [monty] the runtime it runs in: CPython or RustSandbox (engine.rs Runtime); another, or one
    /// not built into this rppd, holds the row back (reload_fs)
    pub(crate) runtime: String,
    // env json, -- TODO reserved for future usage: db pool (read only)/config python param name prefix (mapping)
    // sign json -- TODO reserved for future usage: approve sign, required RSA private key on startup config

}

impl RpFnId {
    pub(crate) fn fromf(f: &RpFn) -> Self {
        RpFnId {
            id: f.id,
            queue: f.queue,
            priority: f.priority,
            save: f.fn_logging,
            trig_value: f.is_dot(),
        }
    }
}

#[derive(Debug, Clone)]
#[allow(unused_variables, dead_code)]
#[derive(Default)]
pub struct RpFnId {
    pub(crate) id: i32,
    pub(crate) queue: bool,
    pub(crate) priority: i32,
    pub(crate) save: bool,
    /// The value of column to trigger if topic is ".{column}". 
    /// Use stored value to load on restore queue on startup and continue. 
    /// Must be column type int to continue otherwise will save null and not able to restore.
    pub(crate) trig_value: bool,
}



impl Ord for RpFnId {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.id.cmp(&other.id)
    }

    #[inline]
    fn max(self, other: Self) -> Self where Self: Sized {
        if self.id < other.id { self } else { other }
    }

    #[inline]
    fn min(self, other: Self) -> Self where Self: Sized {
        if self.id > other.id { self } else { other }
    }

    #[inline]
    fn clamp(self, min: Self, max: Self) -> Self where Self: Sized, Self: PartialOrd {
        if self.id < min.id { min } else if self.id > max.id { max } else { self }
    }
}

impl PartialOrd for RpFnId {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RpFnId {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for RpFnId {}

/// Rust Python Function Log
#[derive(sqlx::FromRow, PartialEq, Debug, Clone)]
pub struct RpFnLog {
    pub(crate) id: i64,
    /// the host where the even been executed
    pub(crate) node_id: i32,
    /// schema.table (topic)
    pub(crate) fn_id: i32,
    #[sqlx(skip)] /// ID or uuid. Must set while queue executing
    pub(crate) started: Option<Instant>,
    #[sqlx(skip)] /// ID or uuid. Must set while queue executing
    pub(crate) uuid: Option<Uuid>,
    #[sqlx(skip)] /// transient copy from RpFn
    pub(crate) fn_idp: Option<RpFnId>,

    pub(crate) took_ms: Option<i64>,

    pub(crate) trig_value: Option<sqlx::types::Json<HashMap<String, String>>>,
    #[sqlx(skip)] /// use for etcd KV
    pub(crate) key: Option<String>,
    #[sqlx(skip)] /// use for etcd KV
    pub(crate) value: Option<Vec<u8>>,
    #[sqlx(skip)] /// transient copy from RpFn
    pub(crate) rn_fn_id: Option<RpFnId>,
    #[sqlx(skip)] /// [breaker] how many times this event has run and failed
    pub(crate) attempt: u32,
    #[sqlx(skip)] /// [shaper] released by the shaper with its slot already taken
    pub(crate) shaped: bool,
    #[sqlx(skip)] /// [otel] when the shaper parked it, for `rppd.shaper.wait`
    pub(crate) parked: Option<Instant>,
    #[sqlx(skip)] /// [shaper] when the shaper let it start - its rate-cap token taken
    pub(crate) granted: Option<Instant>,
    #[sqlx(skip)] /// [otel] the trace this event continues: its producer's, then the call's own
    pub(crate) traceparent: Option<String>,
    #[sqlx(skip)] /// [ceilings] refused by the day's calls (RPPD-E197): it did not run - its breaker,
    /// shaper and retries leave it alone
    pub(crate) refused: bool,

    /// DbAction
    pub(crate) trig_type: i32,
    pub(crate) started_at: chrono::DateTime<Utc>,
    pub(crate) error_msg: Option<String>,
    pub(crate) output: Option<String>,
}

impl Default for RpFnLog {
    fn default() -> Self {
        RpFnLog {
            id: 0,
            node_id: 0,
            fn_id: 0,
            started: None,
            uuid: None,
            fn_idp: Some(RpFnId::default()),
            took_ms: None,
            trig_value: None,
            key: None,
            value: None,
            rn_fn_id: None,
            attempt: 0,
            shaped: false,
            parked: None,
            granted: None,
            traceparent: None,
            refused: false,
            trig_type: 0,
            started_at: Utc::now(),
            output: None,
            error_msg: None,
        }
    }
}


/// [test] The level `f`'s test is due at now: a level set, and `test_timestamp` NULL - a
/// new function, or one deployed (or asked to test again) with test_timestamp = null
pub(crate) fn test_due(f: &RpFn) -> Option<i32> {
    f.test_level.filter(|_| f.test_timestamp.is_none())
}

impl RpFn {
    /// [breaker] this function's breaker settings
    pub(crate) fn breaker_cfg(&self) -> crate::breaker::Cfg {
        crate::breaker::Cfg {
            fails: self.breaker_fails.max(0) as u32,
            slow_ms: self.breaker_slow_ms.max(0) as u32,
            open_sec: self.breaker_open_sec.max(1) as u32,
            open_max_sec: self.breaker_open_max_sec.max(0) as u32,
        }
    }

    /// [shaper] this function's shaper settings
    pub(crate) fn shaper_cfg(&self) -> crate::shaper::Cfg {
        crate::shaper::Cfg {
            max_parallel: self.max_parallel.max(0) as u32,
            min_parallel: self.min_parallel.max(1) as u32,
            target_ms: self.target_ms.max(0) as u32,
            rate_per_sec: self.rate_per_sec.max(0) as u32,
            burst: self.burst.max(1) as u32,
            max_backlog: self.max_backlog.max(0) as u32,
        }
    }

    /// topic starts with dot, means topic value required
    #[inline]
    pub(crate) fn is_dot(&self) -> bool {
        !self.topic.is_empty() && self.topic.as_bytes()[0] == b'.'
    }

    #[inline]
    pub(crate) fn to_pk_names(&self) -> HashSet<String> {
        let mut names = HashSet::new();
        let n: Vec<&str> = self.topic.split(".").collect();
        for pk in n {
            if !pk.is_empty() {
                names.insert(pk.to_string());
            }
        }
        names
    }

    /// create real topic name
    #[inline]
    pub(crate) fn to_topic(&self, l: &RpFnLog) -> TopicType {
        if self.topic.is_empty() {
            self.schema_table.clone()
        } else if self.is_dot() {
            let mut name = String::new();
            if let Some(v) = &l.trig_value {
                let names = self.to_pk_names();
                for (k, v) in &v.0 {
                    if names.contains(k) {
                        name.push_str(format!(".{}={}", k, v).as_str());
                    }
                }
            }
            if name.is_empty() {
                format!("{}{}=NULL", self.schema_table, self.topic)
            } else {
                format!("{}{}", self.schema_table, name)
            }
        } else {
            self.topic.clone()
        }
    }

    #[inline]
    pub(crate) fn to_repeat_result(&self) -> PkColumn {
        PkColumn {
            column_name: self.topic.clone().split_off(1),
            column_type: 0,
            pk_value: None,
        }
    }

    #[inline]
    pub(crate) async fn merge(&mut self, f: RpFn, cluster: &RppdNodeCluster) {
        if f.topic != self.topic {
            self.topic = f.topic;
            let mut map = cluster.fn_id.write().await;
            match map.get_mut(&self.topic) {
                None => {
                    let mut set = BTreeSet::new();
                    set.insert(RpFnId::fromf(self));
                    map.insert(self.topic.clone(), set);
                }
                Some(set) => {
                    set.insert(RpFnId::fromf(self));
                }
            }
        }

        if f.schema_table != self.schema_table {
            self.watch_merge(Some(&f.schema_table), cluster).await;
            
            self.schema_table = f.schema_table;
            let mut map = cluster.fn_tt.write().await;
            match map.get_mut(&self.schema_table) {
                None => {
                    let mut set = HashSet::new();
                    set.insert(self.topic.clone());
                    map.insert(self.schema_table.clone(), set);
                }
                Some(set) => {
                    set.insert(self.topic.clone());
                }
            }
        }

        let code_changed = f.code != self.code;
        if code_changed {
            self.code = f.code;
        }
        // [skv], [breaker] plain settings
        self.secret_names = f.secret_names;
        self.breaker_fails = f.breaker_fails;
        self.breaker_slow_ms = f.breaker_slow_ms;
        self.breaker_open_sec = f.breaker_open_sec;
        self.breaker_open_max_sec = f.breaker_open_max_sec;
        self.max_attempts = f.max_attempts;
        self.notify_q = f.notify_q;
        self.dlq = f.dlq;
        self.max_parallel = f.max_parallel;
        self.min_parallel = f.min_parallel;
        self.target_ms = f.target_ms;
        self.rate_per_sec = f.rate_per_sec;
        self.burst = f.burst;
        self.max_backlog = f.max_backlog;
        // [test] its row's own: test_timestamp NULL is a deploy, its test due
        self.test_level = f.test_level;
        self.test_timestamp = f.test_timestamp;
        // [monty] reload_fs held a row of a runtime not here back before it got here
        self.runtime = f.runtime;
        if code_changed {
            // [breaker] the operator's fix: an open breaker probes it at once
            cluster.breaker_code_changed(self);
        }
        if f.cleanup_logs_min != self.cleanup_logs_min {
            self.cleanup_logs_min = f.cleanup_logs_min;
        }
        if f.queue != self.queue {
            self.queue = f.queue;
        }
        if f.checksum != self.checksum {
            self.checksum = f.checksum;
        }
    }

    #[inline]
    /// [monty] `err`: whatever the runtime raised, as text
    #[cfg_attr(not(feature = "python"), allow(dead_code))]
    pub(crate) fn err_msg(&self, err: impl std::fmt::Display, log: &RpFnLog) -> String {
        let mut input = String::new();
        match &log.trig_value {
            None => { input = "".to_string(); }
            Some(map) => for (k, v) in map.0.iter() {
                if !input.is_empty() {
                    input.push_str(", ");
                }
                input.push_str(format!("{}={}", k, v).as_str());
            }
        };
        let msg = if self.verbose_debug {
            tr!("fn.code", code = self.code, input = input)
        } else {
            "".to_string()
        };
        tr!("fn.run", err = err, table = self.schema_table, topic = self.topic, more = msg)
    }

    #[inline]
    #[cfg(feature = "python")]
    pub(crate) fn code(&self) -> Result<CString, PyErr> {
        CString::new(self.code.as_str())
            .map_err(|e| PyErr::new::<PyTypeError, _>(tr!("fn.read_code", id = self.id, err = e)))
    }
}

// `output` must be listed: RpFnLog has the field, so FromRow looks for it and a
// startup restore fails with "no column found for name: output" the moment
// rppd_function_log has any row to restore. The node then never sets `started`,
// and every later event is refused (RPPD-E122 "not started"; older rppd said "not a master").
const SELECT_LOG: &str = "select id, node_id, fn_id, trig_value, trig_type, started_at, took_ms, output, error_msg from %SCHEMA%.rppd_function_log ";

const INSERT_LOG_V: &str = "insert into %SCHEMA%.rppd_function_log (node_id, fn_id, trig_type, trig_value) values ($1, $2, $3, $4) returning id";
const INSERT_LOG: &str = "insert into %SCHEMA%.rppd_function_log (node_id, fn_id, trig_type) values ($1, $2, $3) returning id";

pub(crate) const DELETE_LOG: &str = "delete from %SCHEMA%.rppd_function_log fnl using %SCHEMA%.rppd_function fn \
 where fnl.fn_id = fn.id and cleanup_logs_min > 0 and started_at < current_timestamp - make_interval(mins => cleanup_logs_min)";

impl RpFnLog {
    #[inline]
    pub(crate) fn insert_v(schema: &str) -> String {
        INSERT_LOG_V.replace("%SCHEMA%", schema)
    }
    #[inline]
    pub(crate) fn insert(schema: &str) -> String {
        INSERT_LOG.replace("%SCHEMA%", schema)
    }

    #[inline]
    pub(crate) fn select(schema: &str) -> String {
        SELECT_LOG.replace("%SCHEMA%", if schema.is_empty() { "public" } else { schema })
    }

    /// prefix is " where " OR " and "
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn select_sql(&self, prefix: &str) -> String {
        let mut sql = String::new();
        if let Some(map) = &self.trig_value {
            let mut b = false;
            for (k, v) in map.iter() {
                if !b {
                    sql.push_str(prefix); // " where "
                    sql.push(' ');
                    b = true;
                } else {
                    sql.push_str(" and ");
                }
                sql.push_str(k.as_str());
                sql.push_str(" = '");
                sql.push_str(esca(v).as_str());
                sql.push_str("' ");
            }
        }
        sql
    }

    #[inline]
    pub(crate) async fn update(&self, took: i64, r: Result<String, String>, db: Pool<Postgres>, schema: &str, log: &Logger) {
        if self.id == 0 { return; }
        let sql = "update %SCHEMA%.rppd_function_log set took_ms = $1, output = $2, error_msg = $3 where id = $4";
        let sql = sql.replace("%SCHEMA%", schema);
        if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(took)
            .bind(r.as_ref().ok())
            .bind(r.as_ref().err())
            .bind(self.id)
            .execute(&db).await {
            error!(log, "{}{}", LP, tr!("fn.update", err = e));
        }
    }

    #[inline]
    pub(crate) async fn update_err(&self, r: String, db: Pool<Postgres>, schema: &str, log: &Logger) {
        // the error itself is logged where it happened (cfg.run_failed, cfg.connect_py)
        if self.id == 0 { return; }
        let sql = "update %SCHEMA%.rppd_function_log set error_msg = $1 where id = $2";
        let sql = sql.replace("%SCHEMA%", schema);
        if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(Some(r))
            .bind(self.id)
            .execute(&db).await {
            error!(log, "{}{}", LP, tr!("fn.update_err", err = e));
        }
    }

    #[inline]
    pub(crate) fn is_queue(&self, def: bool) -> bool {
        match &self.fn_idp {
            None => def,
            Some(f) => f.queue
        }
    }

    #[inline]
    pub(crate) fn into_line(self) -> VecDeque<FnCall> {
        let mut line = VecDeque::new();
        line.push_front(FnCall::Local(self));
        line
    }

    #[inline]
    pub(crate) fn to_event(&self, table_name: String, node_id: i32) -> DbEventRequest {
        let mut pks = Vec::new();
        if let Some(val) = &self.trig_value {
            for (c, v) in val.0.iter() {
                let (column_type, pk_value) = match v.parse::<i32>() {
                    Ok(v) => (0, Some(pk_column::PkValue::IntValue(v))),
                    Err(_) => match v.parse::<i64>() {
                        Ok(v) => (1, Some(pk_column::PkValue::BigintValue(v))),
                        Err(_) => (0, None)
                    }
                };
                pks.push(PkColumn {
                    column_name: c.clone(),
                    column_type,
                    pk_value,
                });
            }
        }
        DbEventRequest {
            table_name,
            event_type: self.trig_type,
            id_value: true,
            pks,
            optional_caller: Some(db_event_request::OptionalCaller::CallBy(node_id)),
            traceparent: self.traceparent.clone().unwrap_or_default(), // [otel]
        }
    }
}

#[inline]
#[allow(dead_code)]
fn esca(input: &String) -> String {
    if input.is_empty() {
        "".to_string()
    } else if input.as_str() == "'" {
        "''".to_string()
    } else {
        let i: Vec<&str> = input.split("'").collect();
        if i.len() == 1 {
            input.to_string()
        } else {
            let mut x = String::new();
            for (a, part) in i.iter().enumerate() {
                if !(a == 0 && part.is_empty()) {
                    x.push_str("''");
                    x.push_str(part);
                }
            }
            x
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(warnings, unused)]

    use std::fs;

    /// [test] a function's test is due with a level set and no test_timestamp - new, or
    /// deployed with it NULL; not without a level, nor once it ran
    #[test]
    fn a_test_is_due_on_deploy_only() {
        let f = |level: Option<i32>, stamped: bool| super::RpFn {
            id: 1, code: String::new(), checksum: String::new(), schema_table: "public.t".into(),
            topic: String::new(), queue: true, cleanup_logs_min: 0, priority: 1,
            fn_logging: false, verbose_debug: false, secret_names: None,
            breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900,
            max_attempts: 0, notify_q: None, dlq: None,
            max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1, max_backlog: 0,
            test_level: level, test_timestamp: stamped.then(chrono::Utc::now), runtime: "CPython".into() };
        assert_eq!(super::test_due(&f(Some(2), false)), Some(2), "test_timestamp NULL: at once");
        assert_eq!(super::test_due(&f(Some(0), false)), Some(0), "level 0 is a level");
        assert_eq!(super::test_due(&f(Some(1), true)), None, "run, and not deployed since");
        assert_eq!(super::test_due(&f(None, false)), None, "no level: no test");
    }

    /// [test] the test columns read where the table has them, NULL where it does not; a
    /// cron select names test_level either way, no placeholder left
    #[test]
    fn the_test_columns_are_optional() {
        let none = super::select_fn("s", &Default::default());
        assert!(none.contains("null::int as test_level") && none.contains("null::timestamptz as test_timestamp"), "{}", none);
        let has: std::collections::HashSet<String> = ["test_level", "test_timestamp"].iter().map(|c| c.to_string()).collect();
        let both = super::select_fn("s", &has);
        assert!(both.contains(", test_level, test_timestamp from s.rppd_function"), "{}", both);
        let half: std::collections::HashSet<String> = ["test_level"].iter().map(|c| c.to_string()).collect();
        assert!(super::select_fn("s", &half).contains("null::int as test_level"), "a level without its timestamp is no test");
        for (sql, test) in [(crate::cron::SELECT_CRON, "test_level"), (crate::cron::SELECT_CRON, "null::int as test_level")] {
            let q = sql.replace("%SCHEMA%", "s").replace("%TEST%", test);
            assert!(!q.contains('%') && q.contains(&format!("attempt, {} from s.rppd_cron", test)), "{}", q);
        }
    }

    use sqlx::postgres::PgPoolOptions;

    use super::*;

    const DB_URL_FILE: &str = "test_db_url.local";

    #[tokio::test]
    async fn test_p() {
        let v = "a".to_string();
        assert_eq!(esca(&v).as_str(), "a");

        let v = "'a'".to_string();
        assert_eq!(esca(&v).as_str(), "''a''");

        let v = "'a''".to_string();
        assert_eq!(esca(&v).as_str(), "''a''''");

        let v = "'a''b'".to_string();
        assert_eq!(esca(&v).as_str(), "''a''''b''");
    }

    // #[tokio::test]
    #[allow(clippy::absurd_extreme_comparisons)] // its `r.len() >= 0` is always true: the select ran (fetch_all is Ok)
    async fn test_db() -> Result<(), String> {
        let url = fs::read_to_string(DB_URL_FILE)
            .map_err(|e| format!("{}\n\nAdd a one text file with \"postgresql://$USER:PWD@localhost/$DB\" to {} ox exclude from testing", e, DB_URL_FILE))?;
        let pool = PgPoolOptions::new()
            .connect(url.as_str()).await
            .map_err(|e| e.to_string())?;

        let r = sqlx::query_as::<_, RpFnLog>(sqlx::AssertSqlSafe(RpFnLog::select(&"".to_string())))
            .fetch_all(&pool).await.map_err(|e| e.to_string())?;
        assert!(r.len() >= 0);

        let mut v = HashMap::new();
        let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(RpFnLog::insert_v(&"public".to_string())))
            .bind(0)
            .bind(0)
            .bind(0)
            .bind(Some(sqlx::types::Json(v.clone())))
            .fetch_one(&pool).await.map_err(|e| e.to_string())?;

        v.insert("id".to_string(), id.to_string());
        sqlx::query("update rppd_function_log set trig_value = $1 where id = $2")
            .bind(Some(sqlx::types::Json(v.clone())))
            .bind(id)
            .execute(&pool).await.map_err(|e| e.to_string())?;

        let r = sqlx::query_as::<_, RpFnLog>("select * from rppd_function_log where id = $1")
            .bind(id)
            .fetch_one(&pool).await
            .map_err(|e| e.to_string())?;

        assert_eq!(r.id, id);
        assert!(r.trig_value.is_some());
        assert_eq!(r.trig_value.as_ref().unwrap().len(), v.len());
        println!("{:?}", r);

        let r2 = sqlx::query_as::<_, RpFnLog>(sqlx::AssertSqlSafe(format!("select * from rppd_function_log {} "
                                                      , r.select_sql("where")))) // instead of .bind()
            .fetch_one(&pool).await
            .map_err(|e| e.to_string())?;

        assert_eq!(r, r2);

        sqlx::query("delete from rppd_function_log where id = $1").bind(id)
            .execute(&pool).await.map_err(|e| e.to_string())?;

        Ok(())
    }
}

#[cfg(test)]
#[path = "rd_fn_cov_test.rs"]
mod cov_test;
