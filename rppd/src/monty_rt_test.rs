// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] The sandbox runtime: what a test of a function keeps of its code, the literal check,
//! the call of its test, the OS calls and SECRET answered - none of these needs a worker; then
//! calls and tests on the real worker (RPPD_MONTY_WORKER: the `monty` binary of monty-runtime;
//! unset or not there, those tests say so and pass).

use super::*;

fn row(id: i32, code: &str, secrets: Option<&str>, logging: bool) -> RpFn {
    RpFn { id, code: code.into(), checksum: String::new(), schema_table: "public.t".into(), topic: "q1".into(),
        queue: true, cleanup_logs_min: 0, priority: 1, fn_logging: logging, verbose_debug: false,
        secret_names: secrets.map(|s| s.to_string()),
        breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0,
        notify_q: None, dlq: None, max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1,
        max_backlog: 0, test_level: None, test_timestamp: None, runtime: "RustSandbox".into() }
}

// ── no worker needed ────────────────────────────────────────────────────────────────────────────

/// only what defines and runs nothing is kept: imports, defs, classes (decorated too), literal
/// constants - never the body, a call, a name's value or an f-string
#[test]
fn a_test_keeps_the_definitions_and_never_the_body() {
    let code = "import os\nfrom json import dumps\nLIMIT = 3\nTABLES = ('a',\n    'b')\nMAP = {'k': [1, -2.5]}\nA, B = 1, 2\nN: int = 5\nRAW = rb'\\x00'\n\
        SIDE = BODY.append('ran')\nNAME = os.sep\nFMT = f'{LIMIT}'\nCMP = LIMIT == 3\n\n@decorate\ndef helper(x):\n    return x  # a comment ( \n\n\
        class C:\n    '''doc (\n    '''\n    x = 1\n\nasync def test(level):\n    return 0\n\nprint('the body')\nraise SystemExit('the body ran')\n";
    let kept = definitions(code);
    let firsts: Vec<&str> = kept.iter().map(|s| s.lines().next().unwrap_or("")).collect();
    assert_eq!(firsts, ["import os", "from json import dumps", "LIMIT = 3", "TABLES = ('a',", "MAP = {'k': [1, -2.5]}",
        "A, B = 1, 2", "N: int = 5", "RAW = rb'\\x00'", "@decorate", "class C:", "async def test(level):"]);
    assert!(kept.iter().any(|s| s.contains("    return x")), "a def keeps its block");
    assert!(kept.iter().all(|s| !s.contains("the body")), "the body never");
}

#[test]
fn a_literal_is_what_literal_eval_reads() {
    for ok in ["3", "-1", "1_000", "0x1f", "2.5e-3", "1j", "'a'", "\"a\"", "'''multi\nline'''", "b'x'", "r'\\d'", "None", "True",
        "(1, 'a')", "[1, [2]]", "{'k': (1, 2)}", "{1, 2}", "()"] {
        assert!(literal(ok), "{}", ok);
    }
    for no in ["x", "f'{x}'", "len('a')", "1 + x", "os.sep", "[i for i in x]", "lambda: 1", "'a' if x else 'b'", "@"] {
        assert!(!literal(no), "{}", no);
    }
}

/// test(level=...), test(level), test() as the function takes it; awaited when async; no test: None
#[test]
fn a_test_is_called_as_it_takes_its_level() {
    let call = |code: &str| test_code(code, 7).map(|c| c.lines().last().unwrap_or("").to_string());
    assert_eq!(call("def test(level):\n    return 0\n").as_deref(), Some("test(level=7)"));
    assert_eq!(call("def test(level: int = 0) -> int:\n    return 0\n").as_deref(), Some("test(level=7)"));
    assert_eq!(call("def test(*, level=0):\n    return 0\n").as_deref(), Some("test(level=7)"));
    assert_eq!(call("def test(n):\n    return 0\n").as_deref(), Some("test(7)"));
    assert_eq!(call("def test():\n    return 0\n").as_deref(), Some("test()"));
    assert_eq!(call("async def test(level):\n    return 0\n").as_deref(), Some("await test(level=7)"));
    assert_eq!(call("x = 1\nprint(x)\n"), None, "no test");
    assert_eq!(call("def tested(level):\n    return 0\n"), None, "another name");
}

/// the environment: the runtime, nothing of this process's; any other OS call refused
#[test]
fn the_sandbox_sees_its_runtime_and_nothing_else_of_the_host() {
    let mut a = CallArgs::new();
    a.push_arg(MontyObject::string(RUNTIME_ENV));
    match os_call("os.getenv", &a) {
        ResumeValue::Return(v) => assert_eq!(v.as_ref().as_str(), Some("RustSandbox")),
        other => panic!("{:?}", other),
    }
    let mut home = CallArgs::new();
    home.push_arg(MontyObject::string("HOME"));
    home.push_arg(MontyObject::string("unset"));
    match os_call("os.getenv", &home) {
        ResumeValue::Return(v) => assert_eq!(v.as_ref().as_str(), Some("unset"), "its default: the host's HOME never"),
        other => panic!("{:?}", other),
    }
    match os_call("os.environ", &CallArgs::new()) {
        ResumeValue::Return(v) => assert_eq!(v.as_ref().pairs().map(|p| p.len()), Some(1), "RPPD_RUNTIME alone"),
        other => panic!("{:?}", other),
    }
    for refused in ["Path.read_text", "Path.write_text", "os.listdir", "socket.connect"] {
        assert!(matches!(os_call(refused, &CallArgs::new()), ResumeValue::NotHandled), "{}", refused);
    }
}

/// SECRET in the sandbox: its names; a name not listed refused as CPython refuses it; no other
/// method; a call to anything else is no host's
#[test]
fn secret_answers_only_its_methods_for_its_names() {
    let host = Host::of(&row(1, "", Some("api_key"), false));
    assert!(host.secret_object().is_some());
    assert!(Host::of(&row(1, "", None, false)).secret_object().is_none(), "no names: no SECRET");
    match host.call("names", &CallArgs::new(), Some(host.secret)) {
        ResumeValue::Return(v) => assert_eq!(v.py_repr(), "['api_key']"),
        other => panic!("{:?}", other),
    }
    let mut other = CallArgs::new();
    other.push_arg(MontyObject::string("db_password"));
    match host.call("get", &other, Some(host.secret)) {
        ResumeValue::Error(e) => assert!(format!("{}", e).contains(&tr!("py.not_listed", name = format!("{:?}", "db_password")))),
        r => panic!("{:?}", r),
    }
    assert!(matches!(host.call("delete", &CallArgs::new(), Some(host.secret)), ResumeValue::Error(_)), "no such method");
    assert!(matches!(host.call("get", &other, None), ResumeValue::NotFound), "a plain function: no host's");
}

#[test]
fn its_settings_come_from_the_environment_with_defaults() {
    let s = Settings::from_env();
    assert!(!s.worker.is_empty() && s.timeout > Duration::ZERO && s.memory_mb > 0 && s.workers > 0);
    let l = s.limits();
    assert_eq!(l.max_memory, Some(s.memory_mb << 20));
    assert_eq!(l.max_feed_duration, Some(s.timeout));
}

// ── on the worker ───────────────────────────────────────────────────────────────────────────────

/// a context on the worker RPPD_MONTY_WORKER names; None (said) when there is none
async fn context(timeout_ms: u64) -> Option<MontyContext> {
    let worker = std::env::var("RPPD_MONTY_WORKER").ok().filter(|w| std::path::Path::new(w).exists());
    let Some(worker) = worker else {
        eprintln!("no Monty worker (RPPD_MONTY_WORKER: the monty binary of monty-runtime): skipped");
        return None;
    };
    let s = Settings { worker, timeout: Duration::from_millis(timeout_ms), memory_mb: 64, workers: 2, suspensions: 1000, output_kb: 64, result_mb: 4 };
    let pool = new_pool(&s).await.expect("the worker pool");
    Some(MontyContext::new(Arc::new(pool), s, crate::monty_svc::Services::default()))
}

fn call(ctx: &mut MontyContext, x: &RpFnLog, fc: &RpFn) -> Result<String, String> {
    tokio::task::block_in_place(|| ctx.invoke(x, fc))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_runs_in_the_sandbox_with_its_arguments() {
    let Some(mut ctx) = context(5000).await else { return };
    let fc = row(40, "import os\nprint('hello', TOPIC, TABLE, TRIG, ID, VALUE, TRACE)\nprint(os.getenv('RPPD_RUNTIME'), os.getenv('HOME'))\n", None, true);
    let mut trig = std::collections::HashMap::new();
    trig.insert("id".to_string(), "5".to_string());
    let x = RpFnLog { id: 1, fn_id: 40, trig_type: 2, trig_value: Some(sqlx::types::Json(trig)), value: Some(b"v".to_vec()),
        traceparent: Some("tp".into()), ..RpFnLog::default() };
    let out = call(&mut ctx, &x, &fc).expect("the call runs");
    assert!(out.contains("hello q1 public.t 2 5 b'v' tp"), "{}", out);
    assert!(out.contains("RustSandbox None"), "its runtime, and no host environment: {}", out);
    // no output kept when the function does not log, as CPython's
    let quiet = row(41, "print('x')\n", None, false);
    assert_eq!(call(&mut ctx, &x, &quiet).expect("runs"), "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_raises_or_reaches_out_fails_with_its_error() {
    let Some(mut ctx) = context(5000).await else { return };
    let x = RpFnLog { id: 2, fn_id: 42, ..RpFnLog::default() };
    let e = call(&mut ctx, &x, &row(42, "raise ValueError('boom')\n", None, false)).unwrap_err();
    assert!(e.contains("ValueError") && e.contains("boom"), "{}", e);
    let e = call(&mut ctx, &x, &row(43, "from pathlib import Path\nPath('/etc/passwd').read_text()\n", None, false)).unwrap_err();
    assert!(e.contains("Error"), "no file of the host: {}", e);
    let e = call(&mut ctx, &x, &row(44, "undefined_name\n", None, false)).unwrap_err();
    assert!(e.contains("NameError"), "{}", e);
    // and the context still serves the next call
    assert!(call(&mut ctx, &x, &row(45, "print(1)\n", None, true)).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_past_its_time_is_stopped() {
    let Some(mut ctx) = context(500).await else { return };
    let x = RpFnLog { id: 3, fn_id: 46, ..RpFnLog::default() };
    let started = Instant::now();
    let e = call(&mut ctx, &x, &row(46, "while True:\n    pass\n", None, false)).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(10), "stopped near its limit");
    assert!(!e.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secret_in_the_sandbox_opens_what_the_function_lists() {
    let Some(mut ctx) = context(5000).await else { return };
    let _g = crate::secret::TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    crate::secret::set_secret_opener(Some(Arc::new(|n: &str| if n == "api_key" { Ok(b"s3cret".to_vec()) } else { Err(format!("no secret named {}", n)) })));
    let x = RpFnLog { id: 4, fn_id: 47, ..RpFnLog::default() };
    let code = "print(SECRET.names(), SECRET.get('api_key'), SECRET.get_bytes('api_key'))\ntry:\n    SECRET.get('db_password')\nexcept PermissionError as e:\n    print('refused')\n";
    let out = call(&mut ctx, &x, &row(47, code, Some("api_key"), true));
    crate::secret::set_secret_opener(None);
    let out = out.expect("runs");
    assert!(out.contains("['api_key'] s3cret b's3cret'"), "{}", out);
    assert!(out.contains("refused"), "{}", out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_test_runs_its_definitions_and_never_the_body() {
    let Some(mut ctx) = context(5000).await else { return };
    let code = "LIMIT = 3\n\ndef test(level: int = 0) -> int:\n    print('level', level, TOPIC)\n    return 0 if level < LIMIT else 9\n\nprint('the body')\nraise SystemExit('the body ran')\n";
    let fc = row(48, code, None, false);
    let (r, out) = tokio::task::block_in_place(|| ctx.test(&fc, 2));
    assert_eq!(r, Ok(()), "{}", out);
    assert_eq!(out.trim(), "level 2 q1", "its own output, none of the body's");
    let (r, _) = tokio::task::block_in_place(|| ctx.test(&fc, 5));
    assert_eq!(r, Err(tr!("py.test_code", value = 9)));
    let (r, _) = tokio::task::block_in_place(|| ctx.test(&row(49, "x = 1\n", None, false), 0));
    assert_eq!(r, Err(tr!("py.no_test")));
    let (r, _) = tokio::task::block_in_place(|| ctx.test(&row(50, "def test(level):\n    raise ValueError('the sink is gone')\n", None, false), 0));
    assert!(r.unwrap_err().contains("ValueError"));
    let (r, out) = tokio::task::block_in_place(|| ctx.test(&row(51, "async def test(level):\n    return level\n", None, false), 0));
    assert_eq!(r, Ok(()), "an async test, awaited: {}", out);
}

// ── the services: quoting, ClickHouse's HTTP ─────────────────────────────────────────────────────

fn interp(sql: &str, params: MontyObject) -> Result<String, String> {
    crate::monty_svc::interpolate(sql, Some(params.as_ref())).map_err(|e| e.to_string())
}

/// psycopg2's own quoting: every value a literal, a str's quotes and backslashes safe
#[test]
fn parameters_are_quoted_as_psycopg2_quotes_them() {
    let p = MontyObject::tuple([MontyObject::string("O'Brien \\ x"), MontyObject::none(), MontyObject::bool(true),
        MontyObject::int(-7), MontyObject::float(2.5), MontyObject::bytes(b"\x00\xff".to_vec()),
        MontyObject::tuple([MontyObject::int(1), MontyObject::int(2)]), MontyObject::list([MontyObject::string("a")])]);
    assert_eq!(interp("select %s, %s, %s, %s, %s, %s, x in %s, %s, 100%%", p).unwrap(),
        "select E'O''Brien \\\\ x', NULL, true, -7, 2.5, decode('00ff', 'hex'), x in (1, 2), ARRAY[E'a'], 100%");
    assert_eq!(interp("select 1", MontyObject::none()).unwrap(), "select 1", "no parameters");
    assert!(interp("select %s, %s", MontyObject::tuple([MontyObject::int(1)])).is_err(), "too few");
    assert!(interp("select %s", MontyObject::tuple([MontyObject::int(1), MontyObject::int(2)])).is_err(), "too many");
    assert!(interp("select %s", MontyObject::int(1)).is_err(), "not a tuple or list");
    assert!(interp("select %s", MontyObject::tuple([MontyObject::dict([])])).is_err(), "no dict");
    // an injection stays a string
    let evil = interp("select %s", MontyObject::tuple([MontyObject::string("x'); drop table t; --")])).unwrap();
    assert_eq!(evil, "select E'x''); drop table t; --'");
}

/// a fake ClickHouse: answers each request with `answer`, and hands back what it was sent
async fn fake_ch(answer: &'static str) -> (String, tokio::task::JoinHandle<String>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://default:pw@{}", l.local_addr().unwrap());
    let h = tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut got = vec![0u8; 65536];
        let n = s.read(&mut got).await.unwrap();
        s.write_all(answer.as_bytes()).await.unwrap();
        String::from_utf8_lossy(&got[..n]).to_string()
    });
    (url, h)
}

#[tokio::test]
async fn clickhouse_is_asked_over_http_with_its_query_and_credentials() {
    let (url, h) = fake_ch("HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\n42\n").await;
    let out = crate::monty_svc::ch_post(&url, "select 42", "", 1 << 20).await.expect("its answer");
    assert_eq!(out.trim(), "42");
    let sent = h.await.unwrap();
    assert!(sent.starts_with("POST /?output_format_json_quote_64bit_integers=0&query=select%2042 HTTP/1.0"), "{}", sent);
    assert!(sent.contains("X-ClickHouse-User: default") && sent.contains("X-ClickHouse-Key: pw"), "{}", sent);
    let (url, _h) = fake_ch("HTTP/1.0 500 Internal Server Error\r\n\r\nCode: 60. Table x doesn't exist\n").await;
    let e = crate::monty_svc::ch_post(&url, "select * from x", "", 1 << 20).await.unwrap_err();
    assert!(format!("{}", e).contains("Table x doesn't exist"), "the server's error");
    assert!(crate::monty_svc::ch_post("https://ch:8443", "select 1", "", 1 << 20).await.is_err(), "http:// only");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ch_in_the_sandbox_queries_commands_and_inserts() {
    let Some(ctx) = context(5000).await else { return };
    let (url, h) = fake_ch("HTTP/1.0 200 OK\r\n\r\n{\"meta\":[{\"name\":\"n\",\"type\":\"UInt64\"},{\"name\":\"s\",\"type\":\"String\"}],\"data\":[[1,\"a\"],[2,\"b\"]],\"rows\":2}").await;
    let ctx = MontyContext::new(ctx.pool.clone(), ctx.settings.clone(),
        crate::monty_svc::Services { db: None, db_url: None, etcd: None, ch_url: Some(url), df_url: None, ..Default::default() });
    let fc = row(52, "r = CH.query('select n, s from t')\nprint(r.column_names, r.result_rows)\n", None, true);
    let out = ctx.run(&fc, inputs(&RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert_eq!(out.trim(), "('n', 's') [(1, 'a'), (2, 'b')]");
    assert!(h.await.unwrap().contains("FORMAT%20JSONCompact"));
}

// ── [review] the services' bounds ───────────────────────────────────────────────────────────────

/// a statement that would end or begin the call's transaction is refused - outside quotes,
/// dollar quotes and comments only
#[test]
fn transaction_control_is_found_in_any_statement_and_only_there() {
    use crate::monty_svc::transaction_control as tc;
    for sql in ["COMMIT", "commit;", "insert into t values (1); COMMIT; insert into t values (2)", "  end", "BEGIN",
        "start transaction", "rollback", "abort", "savepoint a", "release a", "PREPARE TRANSACTION 'x'", "select 1; /* c */ commit",
        // [review] an E-string's escaped quote, a $ inside a name, a backslash string read either way
        "SELECT E'\\''; COMMIT; SELECT E'x'", "SELECT 1 AS a$$; COMMIT; SELECT 1 AS b$$", "select '\\''; commit; select '\\''",
        // nothing outlives the call on its connection
        "prepare s as select 1", "deallocate s",
        // a line comment ends at a carriage return too
        "select 1 --x\r; commit"] {
        assert!(tc(sql).is_some(), "{}", sql);
    }
    for sql in ["select 'commit'", "select \"commit\" from t", "-- commit\nselect 1", "select $$commit$$", "select $a$ ; commit $a$",
        "insert into t (note) values ('it''s; commit')", "update t set x = 1", "select $1"] {
        assert_eq!(tc(sql), None, "{}", sql);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_calls_output_is_cut_at_its_cap() {
    let Some(ctx) = context(5000).await else { return };
    let mut s = ctx.settings.clone();
    s.output_kb = 1;
    let ctx = MontyContext::new(ctx.pool.clone(), s, crate::monty_svc::Services::default());
    let fc = row(53, "for i in range(1000):\n    print('x' * 100)\n", None, true);
    let out = ctx.run(&fc, inputs(&RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert!(out.len() < 1024 + 200, "kept to its cap: {}", out.len());
    assert!(out.contains("RPPD_MONTY_OUTPUT_KB"), "and says so");
}

/// a ClickHouse name made from a value never changes the statement: refused before any request
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ch_insert_takes_only_plain_names() {
    let Some(ctx) = context(5000).await else { return };
    let ctx = MontyContext::new(ctx.pool.clone(), ctx.settings.clone(),
        crate::monty_svc::Services { db: None, db_url: None, etcd: None, ch_url: Some("http://127.0.0.1:1".into()), df_url: None, ..Default::default() });
    let code = "for t in ['x SELECT 1 --', 'a.b.c', 'events`']:\n    try:\n        CH.insert(t, [(1,)])\n    except ValueError:\n        print('refused', t)\n";
    let fc = row(54, code, None, true);
    let out = ctx.run(&fc, inputs(&RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert_eq!(out.matches("refused").count(), 3, "{}", out);
}

/// [review] a Decimal is a number in the SQL, nothing else
#[test]
fn a_decimal_parameter_is_a_number_or_refused() {
    assert_eq!(interp("select %s", MontyObject::tuple([MontyObject::decimal("-1.5e3")])).unwrap(), "select '-1.5e3'::numeric");
    assert!(interp("select %s", MontyObject::tuple([MontyObject::decimal("1\\")])).is_err());
}

// ── [ceilings] [jwt] the instance's prefixes and the JWT object ───────────────────────────────

/// [ceilings] the embedder's ceilings under the environment's limits: the lower of the two
#[test]
fn settings_take_the_ceilings_under_the_environment_s() {
    let s = Settings { worker: "monty".into(), timeout: Duration::from_millis(30_000), memory_mb: 256, workers: 4, suspensions: 10, output_kb: 1, result_mb: 1 };
    let c = crate::ceilings::Ceilings { timeout_ms: 2_000, memory_mb: 64, ..Default::default() };
    let capped = s.clone().capped(&c);
    assert_eq!((capped.timeout, capped.memory_mb), (Duration::from_millis(2_000), 64));
    let loose = crate::ceilings::Ceilings { timeout_ms: 60_000, memory_mb: 1024, ..Default::default() };
    assert_eq!(s.clone().capped(&loose), s, "a ceiling above the environment's never raises it");
    assert_eq!(s.clone().capped(&Default::default()), s, "none: as before");
}

/// [ceilings] ETCD outside the instance's prefixes is refused before any connection is made
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn etcd_outside_the_instance_s_prefixes_is_refused() {
    let Some(ctx) = context(5000).await else { return };
    let services = crate::monty_svc::Services { etcd: Some(("127.0.0.1".into(), "1".into())),
        etcd_prefixes: Arc::new(vec!["/a/t/".into(), "/q/a_t/".into()]), ..Default::default() };
    let ctx = MontyContext::new(ctx.pool.clone(), ctx.settings.clone(), services);
    let code = "for k in ['/a/u/x', '/q/other/x', '/a/']:\n    try:\n        ETCD.get(k)\n    except PermissionError as e:\n        print('refused', k)\n";
    let fc = row(54, code, None, true);
    let out = ctx.run(&fc, inputs(&RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert_eq!(out.trim(), "refused /a/u/x\nrefused /q/other/x\nrefused /a/");
}

/// [jwt] JWT.verify in the sandbox: a token of the configured issuer gives its claims; a forged
/// one raises PermissionError
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jwt_verify_in_the_sandbox() {
    use base64::Engine as _;
    use ed25519_dalek::Signer;
    let Some(ctx) = context(5000).await else { return };
    let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let k = ed25519_dalek::SigningKey::from_bytes(&[3; 32]);
    let jwks = format!(r#"{{"keys":[{{"kty":"OKP","crv":"Ed25519","kid":"k","x":"{}"}}]}}"#, b64(k.verifying_key().as_bytes()));
    let claims = format!(r#"{{"iss":"https://id.test","sub":"u1","aud":"yt-mt","exp":{}}}"#, chrono::Utc::now().timestamp() + 600);
    let signed = format!("{}.{}", b64(br#"{"alg":"EdDSA","kid":"k"}"#), b64(claims.as_bytes()));
    let token = format!("{}.{}", signed, b64(&k.sign(signed.as_bytes()).to_bytes()));
    let issuers = vec![crate::arg_config::JwtIssuer { issuer: "https://id.test".into(), audience: "yt-mt".into(), jwks }];
    let ctx = MontyContext::new(ctx.pool.clone(), ctx.settings.clone(), crate::monty_svc::Services { jwt: Arc::new(issuers), ..Default::default() });
    // forged: other claims under the same signature - it does not verify (PermissionError);
    // malformed: a signature that is no base64url (its last symbol's spare bits set) - not a JWT (ValueError)
    let forged = format!("{}.{}.{}", b64(br#"{"alg":"EdDSA","kid":"k"}"#), b64(claims.replace("\"u1\"", "\"u2\"").as_bytes()),
        token.rsplit('.').next().unwrap_or_default());
    let code = format!("print(JWT.verify('{token}')['sub'])\ntry:\n    JWT.verify('{forged}')\nexcept PermissionError:\n    print('forged')\n\
        try:\n    JWT.verify('{token}x')\nexcept ValueError:\n    print('malformed')\n");
    let fc = row(55, &code, None, true);
    let out = ctx.run(&fc, inputs(&RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert_eq!(out.trim(), "u1\nforged\nmalformed");
}
