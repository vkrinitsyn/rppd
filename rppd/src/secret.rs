// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [skv] `SECRET`'s policy, whatever runtime a function is in: the host's opener and checker
//! (one per process, set through `ConfigurationRequest`), and what a function may open - the
//! names it lists in `rppd_function.secret_names`. The runtimes wrap it: CPython's `Secrets`
//! class (py.rs), and the sandbox's object (monty.md). Moved out of py.rs, its behaviour the same.

// [monty] SECRET is a runtime's: with none in the build, nothing here is called
#![cfg_attr(not(feature = "python"), allow(dead_code))]

use crate::rd_config::{DbSecretOpener, SecretChecker, SecretOpener};

/// [skv] The host's secret opener (ytserv's secret store), set through
/// `ConfigurationRequest::Secrets`. One per process, like the embedded runtime.
static SECRET_OPENER: std::sync::RwLock<Option<SecretOpener>> = std::sync::RwLock::new(None);

pub(crate) fn set_secret_opener(o: Option<SecretOpener>) {
    *SECRET_OPENER.write().unwrap_or_else(|e| e.into_inner()) = o;
}

/// [tenant-fn] The host's opener of a database's own secrets (`ConfigurationRequest::DbSecrets`)
static SECRET_DB_OPENER: std::sync::RwLock<Option<DbSecretOpener>> = std::sync::RwLock::new(None);

pub(crate) fn set_db_secret_opener(o: Option<DbSecretOpener>) {
    *SECRET_DB_OPENER.write().unwrap_or_else(|e| e.into_inner()) = o;
}

/// [rotate-key] The host's check (`ConfigurationRequest::SecretCheck`), as the opener
static SECRET_CHECKER: std::sync::RwLock<Option<SecretChecker>> = std::sync::RwLock::new(None);

pub(crate) fn set_secret_checker(c: Option<SecretChecker>) {
    *SECRET_CHECKER.write().unwrap_or_else(|e| e.into_inner()) = c;
}

/// `secret_names` as written: names separated by commas or whitespace.
pub(crate) fn secret_names(s: Option<&str>) -> Vec<String> {
    s.unwrap_or("").split(|c: char| c == ',' || c.is_whitespace()).filter(|n| !n.is_empty()).map(|n| n.to_string()).collect()
}

/// Why a function did not get a secret: each runtime raises it as its own error (CPython:
/// PermissionError, RuntimeError, KeyError)
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SecretError {
    /// the name is not in the function's secret_names
    NotListed(String),
    /// no secret store in this host
    NoStore,
    /// the store's own answer: no such secret, or it failed
    Store(String),
}

impl std::fmt::Display for SecretError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SecretError::NotListed(name) => write!(f, "{}", tr!("py.not_listed", name = format!("{:?}", name))),
            SecretError::NoStore => write!(f, "{}", tr!("py.no_store")),
            SecretError::Store(e) => write!(f, "{}", e),
        }
    }
}

fn listed(names: &[String], name: &str) -> Result<(), SecretError> {
    if names.iter().any(|n| n == name) { Ok(()) } else { Err(SecretError::NotListed(name.to_string())) }
}

/// The value of `name`, for a function that lists `names`
pub(crate) fn open(names: &[String], name: &str) -> Result<Vec<u8>, SecretError> {
    listed(names, name)?;
    let o = SECRET_OPENER.read().unwrap_or_else(|e| e.into_inner()).clone();
    o.ok_or(SecretError::NoStore)?(name).map_err(SecretError::Store)
}

/// [tenant-fn] Database `db`'s own answer for `name`, when the host keeps secrets of that database's own
fn own(db: &str, name: &str) -> Option<Result<Vec<u8>, String>> {
    let d = SECRET_DB_OPENER.read().unwrap_or_else(|e| e.into_inner()).clone();
    d.and_then(|o| o(db, name))
}

/// [tenant-fn] The value of `name` for a function of database `db` that lists `names`: that database's own when it
/// keeps its own (never the store's then), else the secret store's
pub(crate) fn open_in(names: &[String], db: &str, name: &str) -> Result<Vec<u8>, SecretError> {
    listed(names, name)?;
    match own(db, name) {
        Some(r) => r.map_err(SecretError::Store),
        None => open(names, name),
    }
}

/// [tenant-fn] Is `presented` the secret `name`'s, for a function of database `db`: against that database's own
/// value, in constant time, when it keeps its own; else the store's check
pub(crate) fn check_in(names: &[String], db: &str, name: &str, presented: &[u8]) -> Result<bool, SecretError> {
    listed(names, name)?;
    match own(db, name) {
        Some(r) => r.map_err(SecretError::Store)
            .map(|v| v.len() == presented.len() && v.iter().zip(presented).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0),
        None => check(names, name, presented),
    }
}

/// [rotate-key] Is `presented` the secret `name`'s (the old or the new value while it rotates),
/// by the host, for a function that lists `names`
pub(crate) fn check(names: &[String], name: &str, presented: &[u8]) -> Result<bool, SecretError> {
    listed(names, name)?;
    let c = SECRET_CHECKER.read().unwrap_or_else(|e| e.into_inner()).clone();
    c.ok_or(SecretError::NoStore)?(name, presented).map_err(SecretError::Store)
}

/// [test] the process's opener and checker are one each: a test that sets them holds this
#[cfg(test)]
pub(crate) static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
#[path = "secret_db_test.rs"]
mod db_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use super::TEST_LOCK as LOCK;

    #[test]
    fn names_split_on_commas_and_spaces() {
        assert_eq!(secret_names(Some("db_password, api_token  llm_key")), vec!["db_password", "api_token", "llm_key"]);
        assert!(secret_names(None).is_empty());
        assert!(secret_names(Some(" , ")).is_empty());
    }

    /// whatever the runtime: only what the function lists, only with the host's store
    #[test]
    fn a_function_opens_only_what_it_lists_and_only_with_a_store() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let names = vec!["db_password".to_string()];
        set_secret_opener(None);
        assert_eq!(open(&names, "db_password"), Err(SecretError::NoStore));
        set_secret_opener(Some(std::sync::Arc::new(|n: &str| if n == "db_password" { Ok(b"s3cret".to_vec()) } else { Err(format!("no secret named {}", n)) })));
        assert_eq!(open(&names, "db_password").unwrap(), b"s3cret");
        assert_eq!(open(&names, "api_token"), Err(SecretError::NotListed("api_token".into())));
        assert_eq!(open(&["api_token".to_string()], "api_token"), Err(SecretError::Store("no secret named api_token".into())),
            "listed, but the store has none: its answer");
        set_secret_opener(None);
    }

    #[test]
    fn a_function_checks_only_what_it_lists() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let names = vec!["api_key".to_string()];
        set_secret_checker(None);
        assert_eq!(check(&names, "api_key", b"old"), Err(SecretError::NoStore));
        set_secret_checker(Some(std::sync::Arc::new(|n: &str, v: &[u8]| match n {
            "api_key" => Ok(v == b"old" || v == b"new"),
            _ => Err(format!("no secret named {}", n)),
        })));
        assert_eq!(check(&names, "api_key", b"new"), Ok(true));
        assert_eq!(check(&names, "api_key", b"other"), Ok(false));
        assert_eq!(check(&names, "db_password", b"old"), Err(SecretError::NotListed("db_password".into())));
        set_secret_checker(None);
    }

    /// the messages a runtime raises: the same texts as before the move
    #[test]
    fn its_errors_read_as_before() {
        assert_eq!(SecretError::NotListed("x".into()).to_string(), tr!("py.not_listed", name = format!("{:?}", "x")));
        assert_eq!(SecretError::NoStore.to_string(), tr!("py.no_store"));
        assert_eq!(SecretError::Store("gone".into()).to_string(), "gone");
    }
}
