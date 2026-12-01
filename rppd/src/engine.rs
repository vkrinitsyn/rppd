// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] A function's runtime, as the context pool holds it: CPython (the `python` feature,
//! py.rs) - and the sandbox to come (monty.md). The pool, the queue, cron, the breaker and the
//! shaper see only this; what is CPython's stays in py.rs.

use crate::rd_config::RppdNodeCluster;
use crate::rd_fn::{RpFn, RpFnLog};

/// [monty] `rppd_function.runtime`: the runtime a function runs in, named as the column names it
/// (monty.md, owner 2026-11-30). The column decides; the code sees it as RPPD_RUNTIME.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Runtime {
    CPython,
    RustSandbox,
}

impl Runtime {
    /// the column's values, as an error lists them
    pub(crate) const NAMES: &'static str = "CPython, RustSandbox";

    /// the column's value, exactly as written; None: no runtime of that name
    pub(crate) fn of(s: &str) -> Option<Runtime> {
        match s {
            "CPython" => Some(Runtime::CPython),
            "RustSandbox" => Some(Runtime::RustSandbox),
            _ => None,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Runtime::CPython => "CPython",
            Runtime::RustSandbox => "RustSandbox",
        }
    }

    /// built into this rppd: CPython with the python feature, the sandbox with the monty feature
    pub(crate) fn built(self) -> bool {
        match self {
            Runtime::CPython => cfg!(feature = "python"),
            Runtime::RustSandbox => cfg!(feature = "monty"),
        }
    }
}

/// [monty] The runtimes this rppd is built with, as rppd_config.runtimes lists them
#[cfg_attr(feature = "lib-embedded", allow(dead_code))] // a standalone node's election (rd_monitor.rs)
pub(crate) fn runtimes_here() -> String {
    [Runtime::CPython, Runtime::RustSandbox].iter().filter(|r| r.built()).map(|r| r.name()).collect::<Vec<_>>().join(",")
}

/// [monty] The peer this node leaves the master role to: its functions ask for runtimes it lacks
/// (`missing`), and a live peer (id, its runtimes, reachable) has them all. None: no such peer -
/// this node may take the role, a cluster never goes without a master for want of a runtime
#[cfg_attr(feature = "lib-embedded", allow(dead_code))] // a standalone node's election (rd_monitor.rs)
pub(crate) fn defer_to(missing: &[&str], peers: &[(i32, Option<String>, bool)]) -> Option<i32> {
    if missing.is_empty() {
        return None;
    }
    peers.iter().find(|(_, runtimes, live)| *live && runtimes.as_deref().map(|r| {
        let has: Vec<&str> = r.split(',').map(str::trim).collect();
        missing.iter().all(|m| has.contains(m))
    }).unwrap_or(false)).map(|(id, _, _)| *id)
}

/// [monty] Why `f` cannot run here - its runtime unknown, or not built into this rppd - as
/// `rppd_function.error` says it; None: it can. Such a row is held back: not loaded (reload_fs).
pub(crate) fn held_back(f: &RpFn) -> Option<String> {
    match Runtime::of(&f.runtime) {
        None => Some(tr!("engine.unknown", id = f.id, runtime = format!("{:?}", f.runtime), names = Runtime::NAMES)),
        Some(rt) if !rt.built() => Some(tr!("engine.none", id = f.id, runtime = rt.name())),
        Some(_) => None,
    }
}

/// One context of a runtime: what runs a function's call or its test
pub(crate) enum Engine {
    #[cfg(feature = "python")]
    Py(crate::py::PyContext),
    #[cfg(feature = "monty")]
    Monty(crate::monty_rt::MontyContext),
}

impl Engine {
    /// the runtime this context is of: a call takes a context of its function's own
    pub(crate) fn runtime(&self) -> Runtime {
        match *self {
            #[cfg(feature = "python")]
            Engine::Py(_) => Runtime::CPython,
            #[cfg(feature = "monty")]
            Engine::Monty(_) => Runtime::RustSandbox,
        }
    }

    /// still young enough to keep in the pool
    pub(crate) fn alive(&self) -> bool {
        match *self {
            #[cfg(feature = "python")]
            Engine::Py(ref c) => c.alive(),
            #[cfg(feature = "monty")]
            Engine::Monty(ref c) => c.alive(),
        }
    }

    /// the call `x` of `fc`: its output, or why it failed
    #[cfg_attr(not(feature = "python"), allow(unused_variables))]
    pub(crate) fn invoke(&mut self, x: &RpFnLog, fc: &RpFn) -> Result<String, String> {
        match *self {
            #[cfg(feature = "python")]
            Engine::Py(ref mut c) => c.invoke(x, fc),
            #[cfg(feature = "monty")]
            Engine::Monty(ref mut c) => c.invoke(x, fc),
        }
    }

    /// [test] `fc`'s test(level): its outcome, its output
    #[cfg_attr(not(feature = "python"), allow(unused_variables))]
    pub(crate) fn test(&mut self, fc: &RpFn, level: i32) -> (Result<(), String>, String) {
        match *self {
            #[cfg(feature = "python")]
            Engine::Py(ref mut c) => c.test(fc, level),
            #[cfg(feature = "monty")]
            Engine::Monty(ref mut c) => c.test(fc, level),
        }
    }

    /// [test] its connections closed
    pub(crate) fn close(&mut self) {
        match *self {
            #[cfg(feature = "python")]
            Engine::Py(ref mut c) => c.close(),
            #[cfg(feature = "monty")]
            Engine::Monty(ref mut c) => c.close(),
        }
    }
}

impl RppdNodeCluster {
    /// A new context for `f`, in its runtime (rppd_function.runtime) - or why there is none
    pub(crate) async fn new_context(&self, f: &RpFn) -> Result<Engine, String> {
        if let Some(why) = held_back(f) {
            return Err(why);
        }
        match Runtime::of(&f.runtime) {
            #[cfg(feature = "python")]
            Some(Runtime::CPython) => self.new_py_context(f).await.map(Engine::Py).map_err(|e| e.to_string()),
            #[cfg(feature = "monty")]
            Some(Runtime::RustSandbox) => {
                // the node's workers, made once - at the first sandbox call, not at start
                let settings = crate::monty_rt::Settings::from_env();
                let pool = self.monty.get_or_try_init(|| async {
                    crate::monty_rt::new_pool(&settings).await.map(std::sync::Arc::new)
                }).await?;
                // what a call is handed: the node's database, etcd and ClickHouse, as CPython's
                let (host, port) = { let e = self.etcd.read().await; (e.host.clone(), e.port.clone()) };
                let (ch_url, df_url, db_url) = { let c = self.cfg.read().await; (c.ch_url(), c.df_url(), c.db_url()) };
                // DB: a pool of the sandbox's own, reset on release - never the node's
                let db = self.monty_db.get_or_try_init(|| async {
                    crate::monty_svc::sandbox_db(&db_url, settings.workers as u32)
                }).await?.clone();
                let services = crate::monty_svc::Services { db: Some(db), db_url: Some(db_url), etcd: Some((host, port)), ch_url, df_url };
                Ok(Engine::Monty(crate::monty_rt::MontyContext::new(pool.clone(), settings, services)))
            }
            _ => Err(tr!("engine.none", id = f.id, runtime = f.runtime)),
        }
    }

    /// [monty] a free context of `rt` from the pool, the latest returned first; None: none free
    pub(crate) async fn pop_context(&self, rt: Runtime) -> Option<tokio::sync::Mutex<Engine>> {
        let mut pool = self.exec.write().await;
        let i = pool.iter().rposition(|m| m.try_lock().map(|e| e.runtime() == rt).unwrap_or(false))?;
        pool.remove(i)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(runtime: &str) -> RpFn {
        RpFn { id: 9, code: String::new(), checksum: String::new(), schema_table: "public.t".into(), topic: String::new(),
            queue: true, cleanup_logs_min: 0, priority: 1, fn_logging: false, verbose_debug: false, secret_names: None,
            breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0,
            notify_q: None, dlq: None, max_parallel: 0, min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1,
            max_backlog: 0, test_level: None, test_timestamp: None, runtime: runtime.into() }
    }

    /// [monty] the master's role goes to a live peer with every runtime the functions ask for
    #[test]
    fn the_master_role_goes_to_a_live_peer_with_the_runtimes() {
        let peers = [(2, Some("CPython".to_string()), true), (3, Some("CPython, RustSandbox".to_string()), false),
            (4, Some("CPython,RustSandbox".to_string()), true), (5, None, true)];
        assert_eq!(defer_to(&["RustSandbox"], &peers), Some(4), "live, and has it");
        assert_eq!(defer_to(&[], &peers), None, "nothing missing: this node may take it");
        assert_eq!(defer_to(&["RustSandbox"], &peers[..2]), None, "none live has it: this node takes it all the same");
        assert_eq!(defer_to(&["Lua"], &peers), None);
        assert_eq!(runtimes_here().split(',').filter(|r| !r.is_empty()).count(),
            [cfg!(feature = "python"), cfg!(feature = "monty")].iter().filter(|b| **b).count());
    }

    #[test]
    fn the_column_names_the_runtime_exactly() {
        assert_eq!(Runtime::of("CPython"), Some(Runtime::CPython));
        assert_eq!(Runtime::of("RustSandbox"), Some(Runtime::RustSandbox));
        assert_eq!(Runtime::of("cpython"), None, "the column's own words, not a guess");
        assert_eq!(Runtime::of(""), None);
        for rt in [Runtime::CPython, Runtime::RustSandbox] {
            assert_eq!(Runtime::of(rt.name()), Some(rt));
        }
    }

    /// a row is held back when its runtime is unknown or not in this build, with the reason
    #[test]
    fn a_row_of_a_runtime_not_here_is_held_back_with_its_reason() {
        let unknown = held_back(&row("Lua")).expect("an unknown runtime");
        assert!(unknown.starts_with("RPPD-E176") && unknown.contains("Lua") && unknown.contains(Runtime::NAMES), "{}", unknown);
        match held_back(&row("RustSandbox")) {
            Some(why) => assert!(!cfg!(feature = "monty") && why.starts_with("RPPD-E175") && why.contains("RustSandbox"), "{}", why),
            None => assert!(cfg!(feature = "monty"), "the sandbox runs where the monty feature is"),
        }
        assert_eq!(held_back(&row("CPython")).is_none(), cfg!(feature = "python"), "CPython: with the python feature");
    }

}
