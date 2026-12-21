// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] The sandbox runtime (the `monty` feature): a function whose `rppd_function.runtime`
//! is RustSandbox runs in Monty - a Python subset interpreter written in Rust - in a worker
//! process of monty-pool, never in this one: a crash of the interpreter ends its worker only,
//! and this process keeps its no-unsafe claim (monty.md, owner 2026-11-30). The worker is the
//! stock `monty` binary (crates.io monty-runtime, MIT; its interpreter MIT AND Python-2.0.1),
//! found as RPPD_MONTY_WORKER (default: `monty` on PATH).
//!
//! A call is a session of its own: the function's code fed with what CPython hands a call
//! (TOPIC, TABLE, TRIG, the key columns upper-cased, VALUE, TRACE) and SECRET - a host object
//! whose methods secret.rs answers, as CPython's are. The sandbox's own requests are answered on
//! the way: os.getenv and os.environ give RPPD_RUNTIME=RustSandbox and nothing of this process's
//! environment; every other OS call (a file, the network) is refused; a name or function the
//! host does not have raises NameError. Its print() is the call's output, as CPython's is.
//!
//! Limits, from the environment - not RppdConfig fields, as an embedder builds that struct:
//! RPPD_MONTY_TIMEOUT_MS (30000) a call's time, RPPD_MONTY_MEMORY_MB (256) its memory,
//! RPPD_MONTY_WORKERS (4) the workers at once, RPPD_MONTY_SUSPENSIONS (10000) the host calls of one.
//! monty-types' unstable value access (a bytes argument) holds the version at =1.7.0 (Cargo.toml).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use monty_pool::{on_print_sync, Pool, PoolConfig, ReplConfig, ResumeValue, TurnEvent};
use monty_types::{CallArgs, ExcType, MontyException, MontyObject, MontyUuid, NameLookupResult, NamedValues, ResourceLimits};

use crate::rd_config::TIMEOUT_MS;
use crate::rd_fn::{RpFn, RpFnLog};
use crate::secret::{secret_names, SecretError};

/// [monty] the environment variable a function reads its runtime from (py.rs: RPPD_RUNTIME)
pub(crate) const RUNTIME_ENV: &str = "RPPD_RUNTIME";
const WORKER_ENV: &str = "RPPD_MONTY_WORKER";
const TIMEOUT_ENV: &str = "RPPD_MONTY_TIMEOUT_MS";
const MEMORY_ENV: &str = "RPPD_MONTY_MEMORY_MB";
const WORKERS_ENV: &str = "RPPD_MONTY_WORKERS";
const SUSPENSIONS_ENV: &str = "RPPD_MONTY_SUSPENSIONS";
const OUTPUT_ENV: &str = "RPPD_MONTY_OUTPUT_KB";
const RESULT_ENV: &str = "RPPD_MONTY_RESULT_MB";

/// What a call is handed, by the names CPython's are (py.rs)
const TOPIC: &str = "TOPIC";
const TABLE: &str = "TABLE";
const TRIG: &str = "TRIG";
const VALUE: &str = "VALUE";
const TRACE: &str = "TRACE";
const SECRET: &str = "SECRET";

/// The sandbox's settings: the worker binary and a call's limits
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Settings {
    pub(crate) worker: String,
    pub(crate) timeout: Duration,
    pub(crate) memory_mb: usize,
    pub(crate) workers: usize,
    pub(crate) suspensions: usize,
    /// a call's print() kept, in KB: past it, cut - held in this process, not the worker
    pub(crate) output_kb: usize,
    /// a service result (rows, a ClickHouse answer, DF's batches) a call may bring in, in MB
    pub(crate) result_mb: usize,
}

impl Settings {
    /// From the environment (above), each its default when unset or not a number
    pub(crate) fn from_env() -> Self {
        let num = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(default);
        Settings {
            worker: std::env::var(WORKER_ENV).ok().filter(|w| !w.trim().is_empty()).unwrap_or_else(|| "monty".into()),
            timeout: Duration::from_millis(num(TIMEOUT_ENV, 30_000).max(1)),
            // each kept to a size its unit shifts by without wrapping
            memory_mb: num(MEMORY_ENV, 256).clamp(1, 1 << 20) as usize,
            workers: num(WORKERS_ENV, 4).max(1) as usize,
            suspensions: num(SUSPENSIONS_ENV, 10_000).max(1) as usize,
            output_kb: num(OUTPUT_ENV, 1024).clamp(1, 1 << 20) as usize,
            result_mb: num(RESULT_ENV, 64).clamp(1, 1 << 20) as usize,
        }
    }

    /// [ceilings] The embedder's ceilings over the environment's: a call's time and memory the
    /// lower of the two
    pub(crate) fn capped(mut self, c: &crate::ceilings::Ceilings) -> Self {
        let ms = crate::ceilings::Ceilings::below(self.timeout.as_millis() as u64, c.timeout_ms).max(1);
        self.timeout = Duration::from_millis(ms);
        self.memory_mb = crate::ceilings::Ceilings::below(self.memory_mb as u64, c.memory_mb).max(1) as usize;
        self
    }

    /// what a call's host services may take (monty_svc.rs)
    pub(crate) fn service_limits(&self) -> crate::monty_svc::Limits {
        crate::monty_svc::Limits { time: self.timeout, result_bytes: self.result_mb << 20 }
    }

    /// A call's limits inside the worker: its time, memory and host calls
    pub(crate) fn limits(&self) -> ResourceLimits {
        ResourceLimits {
            max_feed_duration: Some(self.timeout),
            max_turn_duration: Some(self.timeout),
            max_memory: Some(self.memory_mb << 20),
            max_suspensions: self.suspensions,
            max_total_sleep: Some(self.timeout),
            ..ResourceLimits::default()
        }
    }
}

/// The node's pool of workers: made at its first sandbox call (engine.rs)
pub(crate) async fn new_pool(s: &Settings) -> Result<Pool, String> {
    let mut c = PoolConfig::subprocess(&s.worker);
    // the pool's own backstop: a worker past it is killed, whatever it runs
    c.request_timeout = Some(s.timeout + Duration::from_secs(5));
    c.checkout_timeout = Some(s.timeout);
    c.min_processes = 0;
    c.max_processes = s.workers;
    Pool::new(c).await.map_err(|e| tr!("monty.pool", worker = s.worker, err = e))
}

/// One context of the sandbox, as the context pool holds it: the node's workers, shared; each
/// call takes a session of its own and gives it back; the node's services a call is handed
pub(crate) struct MontyContext {
    pool: Arc<Pool>,
    settings: Settings,
    services: crate::monty_svc::Services,
    /// last time used
    ltu: Instant,
}

impl MontyContext {
    pub(crate) fn new(pool: Arc<Pool>, settings: Settings, services: crate::monty_svc::Services) -> Self {
        MontyContext { pool, settings, services, ltu: Instant::now() }
    }

    #[inline]
    pub(crate) fn alive(&self) -> bool {
        self.ltu.elapsed().as_millis() < TIMEOUT_MS as u128
    }

    /// The call `x` of `fc`, as CPython's (py.rs): its output when it logs, or why it failed.
    /// Called on a thread block_in_place gave the call, as CPython's is (rd_config.rs)
    pub(crate) fn invoke(&mut self, x: &RpFnLog, fc: &RpFn) -> Result<String, String> {
        let r = tokio::runtime::Handle::current().block_on(self.run(fc, inputs(x, fc), &fc.code));
        self.ltu = Instant::now();
        match r {
            Ok(out) => Ok(if fc.fn_logging { out } else { String::new() }),
            Err(e) => Err(fc.err_msg(e, x)),
        }
    }

    /// [test] Its connections closed: the sandbox holds none past a call
    pub(crate) fn close(&mut self) {}

    /// `code` fed with `inputs` in a session of its own, the sandbox's requests answered: its
    /// output, or its error as text
    pub(crate) async fn run(&self, fc: &RpFn, inputs: NamedValues, code: &str) -> Result<String, String> {
        self.run_value(fc, inputs, code).await.map(|(_, out)| out).map_err(|(e, _)| e)
    }

    /// As run: the value its last statement gave, and its output either way
    pub(crate) async fn run_value(&self, fc: &RpFn, inputs: NamedValues, code: &str) -> Result<(MontyObject, String), (String, String)> {
        let repl = ReplConfig {
            script_name: format!("rppd_fn_{}.py", fc.id),
            limits: Some(self.settings.limits()),
            ..ReplConfig::default()
        };
        let mut s = self.pool.checkout(&repl).await.map_err(|e| (e.to_string(), String::new()))?;
        // its print() up to output_kb, held here: past it cut, said once at the end
        let out = Arc::new(Mutex::new((String::new(), false)));
        let sink = out.clone();
        let cap = self.settings.output_kb << 10;
        let mut on_print = on_print_sync(move |_stream, text| {
            let mut o = sink.lock().unwrap_or_else(|e| e.into_inner());
            let room = cap.saturating_sub(o.0.len());
            if text.len() <= room {
                o.0.push_str(text);
            } else {
                let mut cut = room;
                while cut > 0 && !text.is_char_boundary(cut) { cut -= 1; }
                o.0.push_str(&text[..cut]);
                o.1 = true;
            }
        });
        let host = Host::of_in(fc, &self.services.db_name);
        let mut calls = crate::monty_svc::Calls::new(self.services.clone(), self.settings.service_limits());
        let mut inputs = inputs;
        if let Some(secret) = host.secret_object() {
            inputs.push(SECRET, secret);
        }
        for (name, object) in calls.objects() {
            inputs.push(name, object);
        }
        let mut ev = s.feed(code.to_string(), inputs, vec![], true, &mut on_print).await;
        let r = loop {
            match ev {
                Ok(TurnEvent::Complete(v)) => break Ok(v),
                Ok(TurnEvent::FunctionCall { function_name, args, object_id, .. }) => {
                    let answer = match object_id {
                        Some(id) if calls.owns(id) => calls.call(id, &function_name, &args).await,
                        _ => host.call(&function_name, &args, object_id),
                    };
                    ev = s.resume(answer, &mut on_print).await;
                }
                Ok(TurnEvent::OsCall { function_name, args, .. }) => {
                    ev = s.resume(os_call(&function_name, &args), &mut on_print).await;
                }
                // an attribute of a host object (a cursor's rowcount), else no such name
                Ok(TurnEvent::NameLookup { name, object_id, .. }) => {
                    let found = object_id.and_then(|id| calls.attr(id, &name));
                    ev = s.resume_name_lookup(found.map(NameLookupResult::Value).unwrap_or(NameLookupResult::Undefined), &mut on_print).await;
                }
                // no host function is async: nothing the sandbox awaits ever resolves
                Ok(TurnEvent::ResolveFutures { .. }) => break Err(tr!("monty.futures")),
                Err(e) => break Err(e.to_string()),
            }
        };
        // what the call left uncommitted in DB is rolled back, as a psycopg2 connection closed
        calls.end().await;
        // given back: a session that ended clean or with a Python exception is sound, its worker
        // reused; one that crashed, timed out or is mid-suspension is discarded by the pool itself
        let _ = s.finish().await;
        let printed = {
            let mut o = out.lock().unwrap_or_else(|e| e.into_inner());
            let mut p = std::mem::take(&mut o.0);
            if o.1 {
                p.push_str(&tr!("monty.output_cut", kb = self.settings.output_kb));
            }
            p
        };
        match r {
            Ok(v) => Ok((v, printed)),
            Err(e) => Err((e, printed)),
        }
    }
}

/// What a call is handed, as CPython's locals (py.rs invoke): TOPIC, TABLE, TRIG, the key
/// columns upper-cased, VALUE, TRACE
pub(crate) fn inputs(x: &RpFnLog, fc: &RpFn) -> NamedValues {
    let mut v = NamedValues::new();
    v.push(TOPIC, MontyObject::string(fc.topic.clone()));
    v.push(TABLE, MontyObject::string(fc.schema_table.clone()));
    v.push(TRIG, MontyObject::int(x.trig_type as i64));
    if let Some(pks) = &x.trig_value {
        for (pk, val) in pks.iter() {
            v.push(pk.to_ascii_uppercase(), MontyObject::string(val.clone()));
        }
    }
    if let Some(value) = &x.value {
        v.push(VALUE, MontyObject::bytes(value.clone()));
    }
    if let Some(tp) = &x.traceparent {
        v.push(TRACE, MontyObject::string(tp.clone()));
    }
    v
}

/// The host objects of one call: SECRET, for the names the function lists, of its own database
pub(crate) struct Host {
    names: Vec<String>,
    secret: MontyUuid,
    /// [tenant-fn] the function's database: its instance's (`RppdConfig::db_tag`), "" the default instance's
    db: String,
}

impl Host {
    #[cfg(test)]
    pub(crate) fn of(fc: &RpFn) -> Self {
        Self::of_in(fc, "")
    }

    /// [tenant-fn] the host objects of a function of database `db`: its secrets that database's alone
    pub(crate) fn of_in(fc: &RpFn, db: &str) -> Self {
        Host { names: secret_names(fc.secret_names.as_deref()), secret: MontyUuid::from_u128(uuid::Uuid::new_v4().as_u128()),
            db: db.to_string() }
    }

    /// SECRET as the sandbox sees it: an instance of a host class, its methods routed back here
    pub(crate) fn secret_object(&self) -> Option<MontyObject> {
        if self.names.is_empty() {
            return None;
        }
        let class = MontyObject::class_type("Secrets", MontyUuid::from_u128(uuid::Uuid::new_v4().as_u128()), true, false, []);
        Some(MontyObject::class_instance(class, self.secret, []))
    }

    /// A call the sandbox made to the host: a method of SECRET; anything else is no host's
    pub(crate) fn call(&self, name: &str, args: &CallArgs, object: Option<MontyUuid>) -> ResumeValue {
        if object != Some(self.secret) || self.names.is_empty() {
            return ResumeValue::NotFound;
        }
        let arg = |i: usize, kw: &str| args.arg(i).or_else(|| args.kwarg(kw));
        let text = |i: usize, kw: &str| arg(i, kw).and_then(|a| String::try_from(a).ok());
        let r: Result<MontyObject, MontyException> = match name {
            "names" => Ok(MontyObject::list(self.names.iter().map(|n| MontyObject::string(n.clone())))),
            "get" | "get_bytes" | "check" => match text(0, "name") {
                None => Err(MontyException::new(ExcType::TypeError, Some(tr!("monty.secret_name")))),
                Some(n) => match name {
                    "get" => crate::secret::open_in(&self.names, &self.db, &n).map_err(exception).and_then(|v| String::from_utf8(v)
                        .map(MontyObject::string)
                        .map_err(|_| MontyException::new(ExcType::ValueError, Some(tr!("py.not_text", name = format!("{:?}", n)))))),
                    "get_bytes" => crate::secret::open_in(&self.names, &self.db, &n).map(MontyObject::bytes).map_err(exception),
                    _ => match arg(1, "value").and_then(|v| text_or_bytes(v)) {
                        None => Err(MontyException::new(ExcType::TypeError, Some(tr!("py.check_type")))),
                        Some(raw) => crate::secret::check_in(&self.names, &self.db, &n, &raw).map(MontyObject::bool).map_err(exception),
                    },
                },
            },
            _ => Err(MontyException::new(ExcType::AttributeError, Some(tr!("monty.no_method", name = name)))),
        };
        match r {
            Ok(v) => ResumeValue::Return(v),
            Err(e) => ResumeValue::Error(e),
        }
    }
}

/// secret.rs's refusal, as the sandbox raises it - the same exceptions as CPython's (py.rs)
fn exception(e: SecretError) -> MontyException {
    match &e {
        SecretError::NotListed(_) => MontyException::new(ExcType::PermissionError, Some(e.to_string())),
        SecretError::NoStore => MontyException::new(ExcType::RuntimeError, Some(e.to_string())),
        SecretError::Store(m) => MontyException::new(ExcType::KeyError, Some(m.clone())),
    }
}

use crate::monty_svc::text_or_bytes;

/// An OS call of the sandbox: its runtime from the environment, and nothing else of it; any
/// other (a file, the network, a process) refused - the sandbox raises the call's own error
pub(crate) fn os_call(name: &str, args: &CallArgs) -> ResumeValue {
    let runtime = MontyObject::string(crate::engine::Runtime::RustSandbox.name());
    match name {
        "os.getenv" => {
            let key = args.arg(0).or_else(|| args.kwarg("key")).and_then(|k| String::try_from(k).ok());
            if key.as_deref() == Some(RUNTIME_ENV) {
                ResumeValue::Return(runtime)
            } else {
                ResumeValue::Return(args.arg(1).or_else(|| args.kwarg("default")).map(|d| d.to_owned()).unwrap_or_else(MontyObject::none))
            }
        }
        "os.environ" => ResumeValue::Return(MontyObject::dict([(MontyObject::string(RUNTIME_ENV), runtime)])),
        _ => ResumeValue::NotHandled,
    }
}

// ── [test] test(level) in the sandbox ──────────────────────────────────────────────────────────

impl MontyContext {
    /// [test] The function's test(level), as CPython's (py.rs run_test): its code's definitions
    /// run - the top-level imports, defs, classes and literal constants, never its body - then
    /// `test(level=...)`, `test(level)` or `test()` as it takes one, awaited when async; with what
    /// a call is handed but an event (TOPIC, TABLE, SECRET). 0 is passed; anything else, an
    /// exception or no test failed. (its outcome, what it printed)
    pub(crate) fn test(&mut self, fc: &RpFn, level: i32) -> (Result<(), String>, String) {
        let Some(code) = test_code(&fc.code, level) else {
            return (Err(tr!("py.no_test")), String::new());
        };
        let mut inputs = NamedValues::new();
        inputs.push(TOPIC, MontyObject::string(fc.topic.clone()));
        inputs.push(TABLE, MontyObject::string(fc.schema_table.clone()));
        let r = tokio::runtime::Handle::current().block_on(self.run_value(fc, inputs, &code));
        self.ltu = Instant::now();
        match r {
            Err((e, out)) => (Err(e), out),
            Ok((got, out)) => (match got.as_ref().as_int() {
                Some(0) => Ok(()),
                Some(code) => Err(tr!("py.test_code", value = code)),
                None => Err(tr!("py.test_code", value = got.py_repr())),
            }, out),
        }
    }
}

/// The test of `code` at `level`: its definitions, then the call of its test - None when it
/// defines no test
pub(crate) fn test_code(code: &str, level: i32) -> Option<String> {
    let defs = definitions(code);
    let (is_async, params) = defs.iter().find_map(|d| test_signature(d))?;
    let call = if params.split(',').any(|p| p.trim().trim_start_matches('*').split([':', '=']).next().map(str::trim) == Some("level")) {
        format!("test(level={})", level)
    } else if params.split(',').any(|p| !p.trim().is_empty() && !p.trim().starts_with('*')) {
        format!("test({})", level)
    } else {
        "test()".to_string()
    };
    Some(format!("{}\n{}{}\n", defs.join("\n"), if is_async { "await " } else { "" }, call))
}

/// `def test(...)` / `async def test(...)` at the start of a definition: (async, its parameters)
fn test_signature(def: &str) -> Option<(bool, String)> {
    let first = def.lines().find(|l| !l.trim_start().starts_with('@'))?;
    let (is_async, rest) = match first.strip_prefix("async def ") {
        Some(r) => (true, r),
        None => (false, first.strip_prefix("def ")?),
    };
    let rest = rest.trim_start().strip_prefix("test")?.trim_start().strip_prefix('(')?;
    // the parameters to the closing parenthesis, over the lines the signature spans
    let all = &def[def.find(rest).unwrap_or(0)..];
    let mut depth = 1;
    let mut params = String::new();
    for c in all.chars() {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => { depth -= 1; if depth == 0 { break; } }
            _ => {}
        }
        params.push(c);
    }
    Some((is_async, params))
}

/// The top-level statements of `code` that define and run nothing: imports, defs and classes
/// (with their decorators), and assignments of a literal to plain names - as py.rs's TEST_RUNNER
/// keeps them. Each statement whole: its indented block, its bracketed or continued lines.
pub(crate) fn definitions(code: &str) -> Vec<String> {
    statements(code).into_iter().filter(|s| {
        let head = s.lines().find(|l| !l.trim_start().starts_with('@')).unwrap_or("").trim_start();
        let decorated = s.trim_start().starts_with('@');
        head.starts_with("import ") || head.starts_with("from ") || head.starts_with("def ") || head.starts_with("async def ")
            || head.starts_with("class ") || (!decorated && literal_assignment(s))
    }).collect()
}

/// `code`'s top-level statements, each with its block and continuation lines
fn statements(code: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut open = 0i32; // brackets open
    let mut string: Option<&str> = None; // inside a triple-quoted string: its quote
    let mut continued = false; // a line ended with a backslash
    let mut decorating = false; // decorators gather up to their def or class
    for line in code.lines() {
        let top = string.is_none() && open == 0 && !continued && !line.is_empty()
            && !line.starts_with([' ', '\t']) && !line.trim_start().starts_with('#');
        if top && !decorating && !cur.trim().is_empty() {
            out.push(std::mem::take(&mut cur));
        }
        if top {
            decorating = line.starts_with('@');
        }
        cur.push_str(line);
        cur.push('\n');
        // the line's brackets and strings, outside its comments
        let b = line.as_bytes();
        let mut i = 0;
        while i < b.len() {
            if let Some(q) = string {
                if line[i..].starts_with(q) { string = None; i += q.len(); continue; }
                if b[i] == b'\\' { i += 2; continue; }
                i += 1;
                continue;
            }
            match b[i] {
                b'#' => break,
                b'(' | b'[' | b'{' => open += 1,
                b')' | b']' | b'}' => open -= 1,
                b'"' | b'\'' => {
                    let q = if line[i..].starts_with("\"\"\"") { "\"\"\"" } else if line[i..].starts_with("'''") { "'''" } else if b[i] == b'"' { "\"" } else { "'" };
                    if q.len() == 3 {
                        string = Some(q);
                        i += 3;
                        continue;
                    }
                    // a one-line string: to its closing quote
                    i += 1;
                    while i < b.len() && b[i] != q.as_bytes()[0] {
                        if b[i] == b'\\' { i += 1; }
                        i += 1;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        continued = string.is_none() && line.trim_end().ends_with('\\');
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

/// `NAME = literal`, `A, B = 1, 2`, `N: int = 5`: plain names given a literal - numbers,
/// strings (not f-strings), None, True, False and tuples, lists, dicts and sets of them - so
/// nothing runs (ast.literal_eval's)
fn literal_assignment(stmt: &str) -> bool {
    let s = stmt.trim();
    let Some(eq) = top_level_eq(s) else { return false };
    let (target, value) = (s[..eq].trim(), s[eq + 1..].trim());
    // the target: names, a tuple of names, or one name with its annotation
    let names = match target.split_once(':') {
        Some((name, _annotation)) => name.trim().to_string(),
        None => target.trim_matches(['(', ')', '[', ']']).to_string(),
    };
    let plain = |n: &str| { let n = n.trim(); !n.is_empty() && n.chars().next().map(|c| c.is_alphabetic() || c == '_').unwrap_or(false) && n.chars().all(|c| c.is_alphanumeric() || c == '_') };
    if !names.split(',').filter(|n| !n.trim().is_empty()).all(plain) || value.is_empty() {
        return false;
    }
    literal(value)
}

/// the one `=` of an assignment at the top level of the statement (not `==`, `<=`, a keyword's)
fn top_level_eq(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let (mut open, mut i) = (0i32, 0usize);
    while i < b.len() {
        match b[i] {
            b'"' | b'\'' => { let q = b[i]; i += 1; while i < b.len() && b[i] != q { if b[i] == b'\\' { i += 1; } i += 1; } }
            b'(' | b'[' | b'{' => open += 1,
            b')' | b']' | b'}' => open -= 1,
            b'=' if open == 0 => {
                let prev = if i > 0 { b[i - 1] } else { b' ' };
                let next = b.get(i + 1).copied().unwrap_or(b' ');
                if next != b'=' && !matches!(prev, b'=' | b'!' | b'<' | b'>' | b'+' | b'-' | b'*' | b'/' | b'%' | b'&' | b'|' | b'^' | b':') {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// a literal as ast.literal_eval reads it: no name but None, True, False; no call, no operator
/// but a sign and a complex number's; strings without an f prefix
fn literal(v: &str) -> bool {
    let b = v.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() || matches!(c, b'(' | b')' | b'[' | b']' | b'{' | b'}' | b',' | b':' | b'-' | b'+' | b'.') {
            i += 1;
        } else if c == b'"' || c == b'\'' {
            // the string to its closing quote, triple or not
            let triple = v[i..].starts_with("\"\"\"") || v[i..].starts_with("'''");
            let q = &v[i..i + if triple { 3 } else { 1 }];
            i += q.len();
            loop {
                if i >= b.len() { return false; }
                if b[i] == b'\\' { i += 2; continue; }
                if v[i..].starts_with(q) { i += q.len(); break; }
                i += 1;
            }
        } else if c.is_ascii_digit() {
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'.') { i += 1; }
        } else if c.is_ascii_alphabetic() || c == b'_' {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
            let word = &v[start..i];
            let quote = b.get(i).map(|c| *c == b'"' || *c == b'\'').unwrap_or(false);
            match word {
                "None" | "True" | "False" => {}
                // a string's prefix: raw, bytes, unicode - never f (it formats, so it runs)
                p if quote && p.len() <= 2 && p.chars().all(|c| matches!(c.to_ascii_lowercase(), 'r' | 'b' | 'u')) => {}
                _ => return false,
            }
        } else {
            return false;
        }
    }
    true
}

#[cfg(test)]
#[path = "monty_rt_test.rs"]
mod tests;
