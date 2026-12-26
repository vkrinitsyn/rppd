// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
use super::*;

/// [ceilings] a key or a prefix inside one of the instance's prefixes; none: every key
#[test]
fn a_key_reaches_only_inside_the_instance_s_prefixes() {
    let p = vec!["/a/t/".to_string(), "/q/a_t/".to_string()];
    assert!(reaches(&p, b"/a/t/x"));
    assert!(reaches(&p, b"/a/t/"), "the prefix itself, as get_prefix's");
    assert!(reaches(&p, b"/q/a_t/orders/1"));
    assert!(!reaches(&p, b"/a/u/x"), "another tenant");
    assert!(!reaches(&p, b"/a/"), "a prefix wider than the instance's");
    assert!(!reaches(&p, b"/a/t"), "short of the prefix's slash");
    assert!(!reaches(&p, b""));
    assert!(reaches(&[], b"/anything"), "no prefixes: every key, as before");
    assert!(!reaches(&["".to_string()], b"/x"), "an empty prefix reaches nothing");
}

/// [my-queues] the alias is the database's own queues and nothing else, and the prefixes hold the key it stands for
#[test]
fn my_queues_are_the_database_s_own() {
    let q = |db: &str, k: &str| String::from_utf8(own_queue(db, k.as_bytes().to_vec())).unwrap();
    assert_eq!(q("a_t", "/my_queues/orders/p/1"), "/q/a_t.orders/p/1");
    assert_eq!(q("a_t", "/my_queues/"), "/q/a_t.", "a prefix: every queue of its own");
    assert_eq!(q("", "/my_queues/orders/p/1"), "/q/orders/p/1", "no tag: the queue as it is named");
    for k in ["/q/a_u.orders/p/1", "/my_queues", "my_queues/orders", "/a/t/my_queues/x", ""] {
        assert_eq!(q("a_t", k), k, "as given");
    }
    let p = vec!["/a/t/".to_string(), "/q/a_t.".to_string()];
    assert!(reaches(&p, q("a_t", "/my_queues/orders/p/1").as_bytes()));
    assert!(!reaches(&p, q("a_u", "/my_queues/orders/p/1").as_bytes()));
}

/// [jwt] JWT is handed to a call only when issuers are configured
#[test]
fn jwt_is_an_object_only_with_issuers() {
    let none = Calls::new(Services::default(), Limits { time: Duration::from_secs(1), result_bytes: 1 });
    assert!(!none.objects().iter().any(|(n, _)| *n == "JWT"));
    assert!(!none.owns(none.jwt));
    let s = Services { jwt: std::sync::Arc::new(vec![crate::arg_config::JwtIssuer::default()]), ..Default::default() };
    let some = Calls::new(s, Limits { time: Duration::from_secs(1), result_bytes: 1 });
    assert!(some.objects().iter().any(|(n, _)| *n == "JWT"));
    assert!(some.owns(some.jwt));
}

/// [tenant-fn] an instance's one pool follows the role its config names: made again, of the same size, for another
/// role - every context sharing it takes the new one - and kept for the same role
#[tokio::test]
async fn the_sandbox_pool_follows_the_instance_s_role() {
    let url = "postgres://u:p@127.0.0.1:1/a_t";
    let db = shared("", sandbox_db_as(url, 3, "").unwrap());
    let a_context = db.clone();
    follow_role(&db, url, "").unwrap();
    assert_eq!(db.read().unwrap().0, "", "the same role: kept");
    follow_role(&db, url, "a_t").unwrap();
    let (role, size) = { let g = a_context.read().unwrap(); (g.0.clone(), g.1.options().get_max_connections()) };
    assert_eq!((role.as_str(), size), ("a_t", 3), "a context made before sees the new role's pool");
    assert!(ENTER.contains("yt_session_enter($1,"), "each connection entered with the session lock");
}
