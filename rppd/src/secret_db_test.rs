// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [tenant-fn] a database's own secrets: its functions reach them alone, never the store's, never another database's

use super::*;
use super::TEST_LOCK as LOCK;
use std::sync::Arc;

/// the host's opener of two databases' own secrets (a_one, a_two); any other database keeps none of its own
fn two_tenants() -> DbSecretOpener {
    Arc::new(|db: &str, name: &str| match (db, name) {
        ("a_one", "api_key") => Some(Ok(b"one".to_vec())),
        ("a_two", "api_key") => Some(Ok(b"two".to_vec())),
        ("a_one" | "a_two", n) => Some(Err(format!("no secret named {} in {}", n, db))),
        _ => None,
    })
}

/// each database's function gets its own value for the same name; a name its database lacks is that database's
/// refusal, not the store's value of it
#[test]
fn a_function_opens_its_own_database_s_secret_and_no_other() {
    let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    set_secret_opener(Some(Arc::new(|n: &str| Ok(format!("store {}", n).into_bytes()))));
    set_db_secret_opener(Some(two_tenants()));
    let names = vec!["api_key".to_string(), "db_password".to_string()];
    assert_eq!(open_in(&names, "a_one", "api_key").unwrap(), b"one");
    assert_eq!(open_in(&names, "a_two", "api_key").unwrap(), b"two");
    assert_eq!(open_in(&names, "a_one", "db_password"), Err(SecretError::Store("no secret named db_password in a_one".into())),
        "the store's db_password never reaches a database that keeps its own");
    assert_eq!(open_in(&names, "a_one", "other"), Err(SecretError::NotListed("other".into())), "unlisted: refused first");
    assert_eq!(open_in(&names, "plain", "db_password").unwrap(), b"store db_password", "a database of none: the store, as before");
    set_db_secret_opener(None);
    assert_eq!(open_in(&names, "a_one", "api_key").unwrap(), b"store api_key", "no host opener: the store, as before");
    set_secret_opener(None);
}

/// SECRET.check against the database's own value; the store's check for a database that keeps none
#[test]
fn a_function_checks_against_its_own_database_s_value() {
    let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    set_secret_checker(Some(Arc::new(|_: &str, v: &[u8]| Ok(v == b"old" || v == b"new"))));
    set_db_secret_opener(Some(two_tenants()));
    let names = vec!["api_key".to_string()];
    assert_eq!(check_in(&names, "a_one", "api_key", b"one"), Ok(true));
    assert_eq!(check_in(&names, "a_one", "api_key", b"two"), Ok(false), "another database's value is no match");
    assert_eq!(check_in(&names, "a_one", "api_key", b"new"), Ok(false), "nor the store's");
    assert_eq!(check_in(&names, "a_one", "api_ke", b"one"), Err(SecretError::NotListed("api_ke".into())));
    assert_eq!(check_in(&names, "plain", "api_key", b"new"), Ok(true), "a database of none: the store's check");
    set_db_secret_opener(None);
    set_secret_checker(None);
}
