// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! Coverage of the node's start, its host and function reloads, prepare and execute, against a
//! throwaway PostgreSQL and an embedded-etcd node.
#![cfg(feature = "etcd-embeded")]

use super::*;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;
use rppd_common::protogen::rppc::{DbAction, DbEventRequest, PkColumn};
use rppd_common::protogen::rppc::pk_column::PkValue;

/// A throwaway PostgreSQL of the newest installed version (PG_BIN overrides), on 127.0.0.1 and a
/// free port, no unix socket. Stopped and removed when dropped. None without one: the test
/// says so and passes.
struct Pg {
    bin: PathBuf,
    dir: PathBuf,
    url: String,
}

impl Pg {
    fn start(name: &str) -> Option<Pg> {
        let bin = match std::env::var("PG_BIN") {
            Ok(b) => PathBuf::from(b),
            Err(_) => {
                let mut v: Vec<(u32, PathBuf)> = std::fs::read_dir("/usr/lib/postgresql").ok()?
                    .filter_map(|e| e.ok())
                    .filter_map(|e| Some((e.file_name().to_str()?.parse().ok()?, e.path().join("bin"))))
                    .filter(|(_, b): &(u32, PathBuf)| b.join("initdb").exists())
                    .collect();
                v.sort();
                match v.pop() {
                    Some((_, b)) => b,
                    None => {
                        eprintln!("no PostgreSQL installed (PG_BIN, /usr/lib/postgresql): skipped");
                        return None;
                    }
                }
            }
        };
        let dir = std::env::temp_dir().join(format!("rppd-cfg-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let port = free_port();
        let run = |c: &mut std::process::Command| c.output().map(|o| o.status.success()).unwrap_or(false);
        assert!(run(std::process::Command::new(bin.join("initdb")).args(["-A", "trust", "-U", "postgres", "-E", "UTF8", "--no-locale", "-N", "-D"])
            .arg(dir.join("data"))), "initdb");
        let pg = Pg { bin, dir: dir.clone(), url: format!("postgres://postgres@127.0.0.1:{}/postgres", port) };
        let opts = format!("-c listen_addresses=127.0.0.1 -c port={} -c fsync=off -c unix_socket_directories=''", port);
        assert!(run(std::process::Command::new(pg.bin.join("pg_ctl")).args(["-w", "-t", "60", "-l"]).arg(dir.join("log"))
            .arg("-D").arg(dir.join("data")).arg("-o").arg(opts).arg("start")),
            "pg_ctl start: {}", std::fs::read_to_string(dir.join("log")).unwrap_or_default());
        Some(pg)
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        let _ = std::process::Command::new(self.bin.join("pg_ctl")).args(["-w", "-m", "immediate", "-D"])
            .arg(self.dir.join("data")).arg("stop").output();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn log() -> Logger {
    Logger::root(slog::Discard, slog::o!())
}

/// the schema's tables made, and a node on `schema` started; its port is `port`
async fn node(pg: &Pg, schema: &str, port: u16) -> RppdNodeCluster {
    let pool = sqlx::PgPool::connect(&pg.url).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("create schema {}", schema))).execute(&pool).await.unwrap();
    pool.close().await;
    crate::ensure_schema(&pg.url, schema).await.expect("tables");
    let _env = crate::cov_lock::env_read();   // [test] not while another test sets a variable
    let c = RppdConfig {
        name: "cov-cfg".into(),
        user: "postgres".into(),
        schema: schema.into(),
        db_url: pg.url.clone(),
        bind: "127.0.0.1".into(),
        port,
        ..Default::default()
    };
    drop(_env);
    let cl = RppdNodeCluster::init(c, log(), #[cfg(feature = "tracer")] None).await.expect("init");
    for _ in 0..400 {
        if cl.is_started() { break; }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cl
}

/// a function row of the test schema, on table `public.t`
async fn add_fn(db: &Pool<Postgres>, schema: &str, id: i32, code: &str, topic: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "insert into {}.rppd_function (id, code, checksum, schema_table, topic, queue, cleanup_logs_min, priority, fn_logging, verbose_debug) \
         values ($1, $2, 'c', 'public.t', $3, true, 0, 1, false, false)", schema)))
        .bind(id).bind(code).bind(topic)
        .execute(db).await.expect("function row");
}

#[tokio::test]
async fn a_node_that_cannot_reach_its_database_does_not_start() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("noconn") else { return };
    let closed = format!("postgres://postgres@127.0.0.1:{}/postgres", free_port());
    let _env = crate::cov_lock::env_read();   // [test] not while another test sets a variable
    let c = RppdConfig { db_url: closed, schema: "rppd_cfg0".into(), ..Default::default() };
    drop(_env);
    let r = tokio::time::timeout(Duration::from_secs(15), RppdNodeCluster::init(c, log(), #[cfg(feature = "tracer")] None)).await;
    assert!(!matches!(r, Ok(Ok(_))), "no database, no node");
    drop(pg);
}

// [monty] its rows are CPython's: held back where the python feature is off
#[cfg(feature = "python")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_function_merges_and_its_log_row_is_written() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("merge") else { return };
    let cl = node(&pg, "rppd_cfg2", free_port()).await;
    let db = cl.db();
    let schema = "rppd_cfg2";
    add_fn(&db, schema, 4, "def f():\n    return 1\n", "").await;
    cl.reload_fs(&None).await.expect("functions");
    // topic and table change: the merge re-indexes both
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set topic = '.id', schema_table = 'public.u' where id = 4", schema)))
        .execute(&db).await.unwrap();
    let one = DbEventRequest { pks: vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(4)) }], ..Default::default() };
    cl.reload_fs(&Some(one)).await.expect("merge");
    assert!(!cl.check_fn(&"public.u".to_string()).await.is_empty(), "re-indexed under its new table");

    // a log row: written by the call, then its outcome set, then its error
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "insert into {}.rppd_function_log (node_id, fn_id, trig_type) values (1, 4, 1) returning id", schema)))
        .fetch_one(&db).await.expect("log row");
    let row = RpFnLog { id, ..RpFnLog::default() };
    row.update(7, Ok("out".into()), db.clone(), schema, &log()).await;
    row.update(8, Err("bad".into()), db.clone(), schema, &log()).await;
    row.update_err("again".into(), db.clone(), schema, &log()).await;
    // a call with no log row is not written
    RpFnLog::default().update(1, Ok(String::new()), db.clone(), schema, &log()).await;
    RpFnLog::default().update_err(String::new(), db.clone(), schema, &log()).await;
    // a second change: a new topic and table, the queue and the cleanup settings change
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set topic = 'fresh', schema_table = 'public.v', queue = false, cleanup_logs_min = 5 where id = 4", schema)))
        .execute(&db).await.unwrap();
    cl.reload_fs(&Some(DbEventRequest { pks: vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(4)) }], ..Default::default() })).await.expect("merge again");
    assert!(!cl.check_fn(&"public.v".to_string()).await.is_empty());
    // a log row whose table is not there: the failure is logged, the call goes on
    row.update(9, Err("gone".into()), db.clone(), "no_such_schema", &log()).await;
    row.update_err("gone".into(), db.clone(), "no_such_schema", &log()).await;
    let took: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("select took_ms from {}.rppd_function_log where id = {}", schema, id)))
        .fetch_one(&db).await.unwrap();
    assert_eq!(took, Some(8));
    cl.stop().await;
}

/// [monty] a RustSandbox function through the node: loaded, its event queued and run in the
/// sandbox's worker, its output and its end in rppd_function_log - as a CPython function's
/// (RPPD_MONTY_WORKER: the worker; not there, said and passed)
#[cfg(all(feature = "monty", not(feature = "lib-embedded")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sandbox_function_runs_through_the_node_and_its_log_is_written() {
    if !std::env::var("RPPD_MONTY_WORKER").map(|w| std::path::Path::new(&w).exists()).unwrap_or(false) {
        eprintln!("no Monty worker (RPPD_MONTY_WORKER): skipped");
        return;
    }
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("monty") else { return };
    let cl = node(&pg, "rppd_mty1", free_port()).await;
    let db = cl.db();
    let schema = "rppd_mty1";
    add_fn(&db, schema, 21, "import os\nprint('sandbox', os.getenv('RPPD_RUNTIME'), TABLE, ID)\n", "").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set runtime = 'RustSandbox', fn_logging = true where id = 21", schema)))
        .execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    let fns = cl.check_fn(&"public.t".to_string()).await;
    assert!(fns.contains_key(&21), "the sandbox function is loaded");
    let pks = vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(7)) }];
    if let Ok(crate::rd_rpc::ScheduleResult::Some(logs)) = cl.prepare(fns.clone(), &pks, DbAction::Insert, &None, "").await {
        for l in logs {
            cl.queueing(l, false).await;
        }
    }
    let mut out: Option<String> = None;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        out = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(format!(
            "select output from {}.rppd_function_log where fn_id = 21 and took_ms is not null", schema)))
            .fetch_optional(&db).await.unwrap().flatten();
        if out.is_some() { break; }
    }
    let out = out.expect("its call ran to its end, its output kept");
    assert!(out.contains("sandbox RustSandbox public.t 7"), "{}", out);
    assert!(cl.exec.read().await.iter().any(|m| m.try_lock().map(|e| e.runtime() == crate::engine::Runtime::RustSandbox).unwrap_or(false)),
        "its context back in the pool, a sandbox one");
    cl.stop().await;
}

/// [monty] DB and ETCD in the sandbox, through the node: psycopg2's and etcd3's common part on
/// the node's own database and etcd - what a call commits stays, what it does not is rolled back
#[cfg(all(feature = "monty", not(feature = "lib-embedded")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sandbox_function_uses_db_and_etcd_as_psycopg2_and_etcd3() {
    if !std::env::var("RPPD_MONTY_WORKER").map(|w| std::path::Path::new(&w).exists()).unwrap_or(false) {
        eprintln!("no Monty worker (RPPD_MONTY_WORKER): skipped");
        return;
    }
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("montysvc") else { return };
    let cl = node(&pg, "rppd_mty2", free_port()).await;
    // the node's server on its own port, its embedded etcd with it (lib_cov_test's way)
    let port = cl.cfg.read().await.port;
    cl.cfg.write().await.bind = format!("127.0.0.1:{}", port);
    cl.serve().await.expect("the node's server, its embedded etcd with it");
    let db = cl.db();
    sqlx::query("create table public.kept (id int, name text, data jsonb, raw bytea, amount numeric)").execute(&db).await.unwrap();
    let code = "cur = DB.cursor()\n\
cur.execute('insert into public.kept values (%s, %s, %s, %s, %s)', (1, \"O'Brien\", '{\"k\": [1, 2]}', b'\\x01', 2.5))\n\
print('inserted', cur.rowcount)\n\
DB.commit()\n\
cur.execute('insert into public.kept (id) values (%s)', (2,))\n\
cur.execute('select id, name, data, raw, amount from public.kept where id in %s order by id', ((1, 2),))\n\
print('rows', cur.rowcount, [d[0] for d in cur.description])\n\
print('one', cur.fetchone())\n\
print('rest', cur.fetchall())\n\
ETCD.put('/mty/a', 'va')\n\
ETCD.put('/mty/b', b'vb')\n\
print('get', ETCD.get('/mty/a')[0], ETCD.get('/mty/none')[0])\n\
print('prefix', sorted(v for v, _ in ETCD.get_prefix('/mty/')))\n\
lease = ETCD.lease(30)\n\
ETCD.put('/mty/leased', 'x', lease=lease)\n\
print('lease', lease.id > 0)\n\
print('deleted', ETCD.delete('/mty/a'), ETCD.delete_prefix('/mty/'))\n\
try:\n    ETCD.put('/mty/x', 'v', lease=12345)\nexcept PermissionError as e:\n    print('foreign lease refused')\n";
    let settings = crate::monty_rt::Settings::from_env();
    let pool = crate::monty_rt::new_pool(&settings).await.expect("workers");
    let (host, port) = { let e = cl.etcd.read().await; (e.host.clone(), e.port.clone()) };
    let ctx = crate::monty_rt::MontyContext::new(std::sync::Arc::new(pool), settings,
        crate::monty_svc::Services { db: Some(crate::monty_svc::shared("", db.clone())), db_url: None, etcd: Some((host, port)), ch_url: None, df_url: None, ..Default::default() });
    let mut fc = RpFn { id: 60, code: code.into(), checksum: String::new(), schema_table: "public.kept".into(), topic: String::new(),
        queue: true, cleanup_logs_min: 0, priority: 1, fn_logging: true, verbose_debug: false, secret_names: None,
        breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0,
        notify_q: None, dlq: None, max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1,
        max_backlog: 0, test_level: None, test_timestamp: None, runtime: "RustSandbox".into() };
    let out = ctx.run(&fc, crate::monty_rt::inputs(&RpFnLog::default(), &fc), &fc.code.clone()).await.expect("runs");
    assert!(out.contains("inserted 1"), "{}", out);
    assert!(out.contains("rows 2 ['id', 'name', 'data', 'raw', 'amount']"), "{}", out);
    assert!(out.contains("one (1, \"O'Brien\", {'k': [1, 2]}, b'\\x01', Decimal('2.5'))"), "{}", out);
    assert!(out.contains("rest [(2, None, None, None, None)]"), "{}", out);
    assert!(out.contains("get b'va' None"), "{}", out);
    assert!(out.contains("prefix [b'va', b'vb']"), "{}", out);
    assert!(out.contains("lease True"), "{}", out);
    assert!(out.contains("deleted True 2"), "{}", out);
    assert!(out.contains("foreign lease refused"), "a lease of another client's: {}", out);
    // committed: row 1 stays; not committed: row 2 rolled back at the call's end
    let ids: Vec<i32> = sqlx::query_scalar("select id from public.kept order by id").fetch_all(&db).await.unwrap();
    assert_eq!(ids, vec![1]);
    // a test sees DB too, and what it leaves is rolled back
    fc.code = "def test(level):\n    c = DB.cursor()\n    c.execute('insert into public.kept (id) values (3)')\n    c.execute('select count(*) from public.kept')\n    return c.fetchone()[0] - 2\n".into();
    let mut ctx = ctx;
    let (r, _) = tokio::task::block_in_place(|| ctx.test(&fc, 0));
    assert_eq!(r, Ok(()), "the test saw its own insert");
    let n: i64 = sqlx::query_scalar("select count(*) from public.kept").fetch_one(&db).await.unwrap();
    assert_eq!(n, 1, "the test's insert rolled back");
    cl.stop().await;
}

/// [monty] [review] DB's bounds in the sandbox: its own pool, reset on release (what a call SET
/// is gone for the next); no COMMIT of its own; a result too big refused; a statement past the
/// call's time stopped
#[cfg(all(feature = "monty", not(feature = "lib-embedded")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sandbox_functions_db_is_its_own_and_bounded() {
    if !std::env::var("RPPD_MONTY_WORKER").map(|w| std::path::Path::new(&w).exists()).unwrap_or(false) {
        eprintln!("no Monty worker (RPPD_MONTY_WORKER): skipped");
        return;
    }
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("montybound") else { return };
    let cl = node(&pg, "rppd_mty3", free_port()).await;
    let url = cl.cfg.read().await.db_url();
    let mut settings = crate::monty_rt::Settings::from_env();
    settings.timeout = Duration::from_millis(1500);
    settings.result_mb = 1;
    let pool = crate::monty_rt::new_pool(&settings).await.expect("workers");
    // one connection: the next call surely takes the one the last gave back
    let db = crate::monty_svc::sandbox_db(&url, 1).expect("the sandbox's pool");
    let ctx = crate::monty_rt::MontyContext::new(std::sync::Arc::new(pool), settings,
        crate::monty_svc::Services { db: Some(crate::monty_svc::shared("", db)), db_url: Some(url.clone()), etcd: None, ch_url: None, df_url: None, ..Default::default() });
    let run = |code: &str| {
        let fc = RpFn { id: 61, code: code.into(), checksum: String::new(), schema_table: "public.t".into(), topic: String::new(),
            queue: true, cleanup_logs_min: 0, priority: 1, fn_logging: true, verbose_debug: false, secret_names: None,
            breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0,
            notify_q: None, dlq: None, max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1,
            max_backlog: 0, test_level: None, test_timestamp: None, runtime: "RustSandbox".into() };
        let ctx = &ctx;
        async move { ctx.run(&fc, crate::monty_rt::inputs(&RpFnLog::default(), &fc), &fc.code.clone()).await }
    };
    run("c = DB.cursor()\nc.execute('set search_path = nowhere')\nDB.commit()\n").await.expect("runs");
    let out = run("c = DB.cursor()\nc.execute('show search_path')\nprint(c.fetchone()[0])\n").await.expect("runs");
    assert!(!out.contains("nowhere"), "reset before the next call took it: {}", out);
    let e = run("c = DB.cursor()\nc.execute('insert into rppd_mty3.rppd_config (host) values (%s); COMMIT', ('x',))\n").await.unwrap_err();
    assert!(e.contains("RPPD-E194") && e.contains("COMMIT"), "{}", e);
    let e = run("c = DB.cursor()\nc.execute('select repeat(%s, 1000) from generate_series(1, 5000)', ('x',))\n").await.unwrap_err();
    assert!(e.contains("RPPD-E193"), "a result past the cap: {}", e);
    let e = run("c = DB.cursor()\nc.execute('select pg_sleep(5)')\n").await.unwrap_err();
    assert!(e.contains("RPPD-E192") || e.contains("TimeoutError"), "stopped at the call's time: {}", e);
    // and the pool serves the next call after it
    assert!(run("c = DB.cursor()\nc.execute('select 1')\nprint(c.fetchone())\n").await.expect("runs").contains("(1,)"));
    // [review] a call keeps its connection past a commit, as psycopg2: what it SET stays for the call
    let out = run("c = DB.cursor()\nc.execute('set search_path = kept, public')\nDB.commit()\nc.execute('show search_path')\nprint(c.fetchone()[0])\n").await.expect("runs");
    assert!(out.contains("kept"), "kept past the commit, within the call: {}", out);
    // [review] a role SET and committed is gone for the next call too
    run("c = DB.cursor()\nc.execute('set role pg_monitor')\nDB.commit()\n").await.expect("runs");
    let out = run("c = DB.cursor()\nc.execute('select current_user')\nprint(c.fetchone()[0])\n").await.expect("runs");
    assert!(!out.contains("pg_monitor"), "the role reset: {}", out);
    // [review] one deadline for all of a call's host calls: two waits of 1 s past a 1.5 s call
    let e = run("c = DB.cursor()\nc.execute('select pg_sleep(1)')\nc.execute('select pg_sleep(1)')\n").await.unwrap_err();
    assert!(e.contains("RPPD-E192"), "the second ran past the call's time: {}", e);
    cl.stop().await;
}

/// [monty] a row whose runtime is not built here, or is no runtime at all, is held back: not
/// loaded, its reason in rppd_function.error; set to CPython it loads, and the reason goes
#[cfg(not(feature = "lib-embedded"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_of_a_runtime_not_here_is_held_back_with_its_reason() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("runtime") else { return };
    let cl = node(&pg, "rppd_rt1", free_port()).await;
    let db = cl.db();
    let schema = "rppd_rt1";
    add_fn(&db, schema, 1, "def f():\n    return 1\n", "").await;
    add_fn(&db, schema, 2, "def g():\n    return 2\n", "").await;
    add_fn(&db, schema, 3, "def h():\n    return 3\n", "").await;
    let set = |id: i32, runtime: &str| format!("update {}.rppd_function set runtime = '{}' where id = {}", schema, runtime, id);
    sqlx::query(sqlx::AssertSqlSafe(set(2, "RustSandbox"))).execute(&db).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(set(3, "Lua"))).execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    let error = |id: i32| {
        let db = db.clone();
        async move {
            sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(format!("select error from {}.rppd_function where id = {}", schema, id)))
                .fetch_one(&db).await.unwrap()
        }
    };
    {
        let fns = cl.fns.read().await;
        assert_eq!(fns.contains_key(&1), cfg!(feature = "python"), "CPython runs where the python feature is");
        assert_eq!(fns.contains_key(&2), cfg!(feature = "monty"), "the sandbox where the monty feature is");
        assert!(!fns.contains_key(&3), "no such runtime: held back everywhere");
    }
    if cfg!(feature = "monty") {
        assert_eq!(error(2).await, None, "loaded: no reason");
    } else {
        assert!(error(2).await.unwrap_or_default().starts_with("RPPD-E175"), "the sandbox is not built in");
    }
    assert!(error(3).await.unwrap_or_default().starts_with("RPPD-E176"), "no such runtime");
    // a deploy's own reason is never cleared by rppd
    sqlx::query(sqlx::AssertSqlSafe(format!("update {}.rppd_function set error = 'the deploy: schema 3.1 missing' where id = 1", schema)))
        .execute(&db).await.unwrap();
    // set to CPython, the held-back row loads where CPython is built, and rppd's reason goes
    sqlx::query(sqlx::AssertSqlSafe(set(2, "CPython"))).execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    if cfg!(feature = "python") {
        assert!(cl.fns.read().await.contains_key(&2));
        assert_eq!(error(2).await, None, "its held-back reason cleared");
    }
    // held back or loaded, a deploy's reason is the deploy's: never overwritten, never cleared
    assert_eq!(error(1).await.as_deref(), Some("the deploy: schema 3.1 missing"), "not rppd's to write or clear");
    // one writer, the master: a node that is not writes no reason (nodes of different builds
    // would flip it through the table's trigger)
    cl.master.store(false, Ordering::Relaxed);
    sqlx::query(sqlx::AssertSqlSafe(set(2, "Lua"))).execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    assert!(!cl.fns.read().await.contains_key(&2), "held back here all the same");
    assert!(!error(2).await.unwrap_or_default().starts_with("RPPD-E176"), "but its reason is the master's to write");
    cl.master.store(true, Ordering::Relaxed);
    cl.stop().await;
}

// standalone mode only: a node built into its host (lib-embedded) neither registers in the
// roster nor takes its master role from the database
// [monty] its rows are CPython's: held back where the python feature is off
#[cfg(feature = "python")]
#[cfg(not(feature = "lib-embedded"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_loads_its_hosts_and_functions_and_runs_one() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    let Some(pg) = Pg::start("load") else { return };
    let cl = node(&pg, "rppd_cfg1", free_port()).await;
    let db = cl.db();
    let schema = "rppd_cfg1";

    // the node registered itself in the roster, as master, and knows its own id
    assert!(cl.is_master(), "a lone node is the master");
    assert!(cl.node_id.load(Ordering::Relaxed) > 0);
    // a peer row, not this node: its connection is tried and refused, and kept as an error
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "insert into {}.rppd_config (host, host_name, active_since) values ('127.0.0.1:1', 'peer', now())", schema)))
        .execute(&db).await.unwrap();
    cl.reload_hosts(&DbEventRequest::default()).await.expect("hosts");
    assert!(cl.node_connections.read().await.values().any(|c| c.is_err()), "the peer is refused");
    // a load of one host row by its key
    let pk = PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(cl.node_id.load(Ordering::Relaxed))) };
    cl.reload_hosts(&DbEventRequest { pks: vec![pk], ..Default::default() }).await.expect("one host");
    // a function: loaded, then changed by a load of its row, then gone
    add_fn(&db, schema, 1, "def f():\n    return 1\n", "").await;
    add_fn(&db, schema, 2, "def g():\n    return 2\n", ".id").await;
    cl.reload_fs(&None).await.expect("functions");
    assert!(!cl.check_fn(&"public.t".to_string()).await.is_empty(), "the table's function is found");
    sqlx::query(sqlx::AssertSqlSafe(format!("update {}.rppd_function set code = 'def f():\n    return 3\n' where id = 1", schema)))
        .execute(&db).await.unwrap();
    let one = DbEventRequest { pks: vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(1)) }], ..Default::default() };
    cl.reload_fs(&Some(one)).await.expect("one function");
    cl.reload_stale().await;

    // a repeat (a dot topic with no value) and a plain event, prepared
    let fns = cl.check_fn(&"public.t".to_string()).await;
    let pks = vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(5)) }];
    let prepared = cl.prepare(fns.clone(), &pks, DbAction::Insert, &Some(("k".into(), b"v".to_vec())), "").await;
    assert!(prepared.is_ok());
    let none = cl.prepare(fns.clone(), &Vec::new(), DbAction::Insert, &None, "00-trace").await;
    assert!(none.is_ok());

    // a queued call runs the function on this node, and its completion is taken
    let f = RpFnLog { fn_idp: fns.values().next().cloned(), fn_id: 1, trig_type: 1, ..RpFnLog::default() };
    cl.queueing(f.clone(), false).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    cl.execute(Some(RpFnLog { took_ms: Some(3), fn_idp: f.fn_idp.clone(), ..f.clone() })).await;
    cl.execute(None).await;
    cl.queueing(f, true).await;
    cl.execute(None).await;

    cl.stop().await;
}

// [monty] on the CPython stand-ins: the python feature's
#[cfg(feature = "python")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_with_a_breaker_and_a_shaper_holds_its_events() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    crate::cov_lock::install_py_stand_ins();
    let Some(pg) = Pg::start("breaker") else { return };
    let cl = node(&pg, "rppd_cfg3", free_port()).await;
    let db = cl.db();
    let schema = "rppd_cfg3";
    add_fn(&db, schema, 5, "def f():\n    raise ValueError('x')\n", "").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set breaker_fails = 1, breaker_open_sec = 1, breaker_open_max_sec = 2, \
         max_parallel = 1, rate_per_sec = 1, burst = 1 where id = 5", schema)))
        .execute(&db).await.expect("breaker and shaper settings");
    cl.reload_fs(&None).await.expect("functions");
    let fns = cl.check_fn(&"public.t".to_string()).await;
    let f = RpFnLog { fn_idp: fns.values().next().cloned(), fn_id: 5, trig_type: 1, ..RpFnLog::default() };
    // events queued and taken while the breaker and the shaper hold them
    for _ in 0..4 {
        cl.queueing(f.clone(), false).await;
    }
    for _ in 0..6 {
        cl.execute(None).await;
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    cl.queueing(f.clone(), true).await;
    cl.execute(Some(f)).await;
    cl.stop().await;
}

// [monty] on the CPython stand-ins: the python feature's
#[cfg(feature = "python")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_events_run_on_the_python_stand_ins_and_their_logs_are_written() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    crate::cov_lock::install_py_stand_ins();
    let Some(pg) = Pg::start("exec") else { return };
    let cl = node(&pg, "rppd_cfg4", free_port()).await;
    let db = cl.db();
    let schema = "rppd_cfg4";
    // one function that runs, one that raises and opens its breaker after one failure
    add_fn(&db, schema, 9, "def f():\n    print('ran')\n", "").await;
    add_fn(&db, schema, 10, "raise ValueError('boom')\n", "").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set fn_logging = true where id in (9, 10)", schema)))
        .execute(&db).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set breaker_fails = 1, breaker_open_sec = 1, breaker_open_max_sec = 2 where id = 10", schema)))
        .execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    let fns = cl.check_fn(&"public.t".to_string()).await;
    let pks = vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(1)) }];
    // three rounds: each prepares a log row per function and queues it
    for _ in 0..3 {
        if let Ok(crate::rd_rpc::ScheduleResult::Some(logs)) = cl.prepare(fns.clone(), &pks, DbAction::Insert, &None, "").await {
            for l in logs {
                cl.queueing(l, false).await;
            }
        }
    }
    // a call put back to its line, and one taken by the loop with no event
    cl.queueing(RpFnLog { fn_id: 9, fn_idp: fns.get(&9).cloned(), trig_type: 1, ..RpFnLog::default() }, true).await;
    cl.execute(None).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let done: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select count(*) from {}.rppd_function_log where took_ms is not null", schema)))
        .fetch_one(&db).await.unwrap();
    assert!(done >= 1, "some events ran to their end: {}", done);
    cl.stop().await;
}

// [ceilings] on the CPython stand-ins: the python feature's
#[cfg(feature = "python")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_embedder_s_ceilings_cap_a_function_and_its_calls_of_the_day() {
    let _etcd = crate::cov_lock::ETCD_LOCK.lock().await;
    crate::cov_lock::install_py_stand_ins();
    let Some(pg) = Pg::start("ceil") else { return };
    let cl = node(&pg, "rppd_cfg9", free_port()).await;
    let db = cl.db();
    let schema = "rppd_cfg9";
    cl.cfg.write().await.ceilings = crate::ceilings::Ceilings { max_parallel: 2, rate_per_sec: 50, burst: 5, calls_a_day: 1, ..Default::default() };
    add_fn(&db, schema, 21, "def f():\n    print('ran')\n", "").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {}.rppd_function set fn_logging = true, max_parallel = 10, rate_per_sec = 0, burst = 40 where id = 21", schema)))
        .execute(&db).await.unwrap();
    cl.reload_fs(&None).await.expect("functions");
    {
        let fns = cl.fns.read().await;
        let f = fns.get(&21).expect("loaded");
        assert_eq!((f.max_parallel, f.rate_per_sec, f.burst), (2, 50, 5), "the function's settings under the ceilings");
    }
    let fns = cl.check_fn(&"public.t".to_string()).await;
    let pks = vec![PkColumn { column_name: "id".into(), column_type: 0, pk_value: Some(PkValue::IntValue(1)) }];
    // three calls: the first runs, the ones past the day's one fail without running
    for _ in 0..3 {
        if let Ok(crate::rd_rpc::ScheduleResult::Some(logs)) = cl.prepare(fns.clone(), &pks, DbAction::Insert, &None, "").await {
            for l in logs {
                cl.queueing(l, false).await;
            }
        }
        cl.execute(None).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    let mut refused = 0i64;
    for _ in 0..40 {
        refused = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select count(*) from {}.rppd_function_log where error_msg like 'RPPD-E197%'", schema)))
            .fetch_one(&db).await.unwrap();
        if refused >= 1 { break; }
        cl.execute(None).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(refused >= 1, "a call past the day's ceiling is refused, its row says why");
    let ran: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select count(*) from {}.rppd_function_log where took_ms is not null and error_msg is null", schema)))
        .fetch_one(&db).await.unwrap();
    assert!(ran <= 1, "one call of the day at most: {}", ran);
    cl.stop().await;
}
