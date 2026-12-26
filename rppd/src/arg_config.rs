// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
/*%LPH%*/
#![allow(unused_imports)]

use std::{env, fs};
use std::collections::HashMap;
use std::fmt::Display;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::str::FromStr;
use uuid::Uuid;
use rppd_common::CFG_TABLE;

/// DEFAULT_SCHEMA_TABLEe: ytcc::DEFAULT_SCHEMA . ytcc::DEFAULT_TABLE)
// pub const DEFAULT_DB_URL: &str = "postgresql://postgres@postgres?host=/var/run/postgresql";
pub const DEFAULT_DB_URL: &str = "postgresql://$USER@$USER?host=/var/run/postgresql";
pub const DEFAULT_SCHEMA: &str = "rppd.";

pub const CFG_FN_TABLE: &str = "rppd_function";
pub const CFG_FNL_TABLE: &str = "rppd_function_log";
pub const CFG_CRON_TABLE: &str = "rppd_cron";

pub const SCHEMA: &str = "schema";
pub const URL: &str = "url";
pub const BIND: &str = "bind";
pub const DF: &str = "df";
pub const CH: &str = "ch";
pub const LOCALHOST: &str = "localhost";

pub const MAX_QUEUE_SIZE: usize = 1000;
pub const DEFAULT_PORT: u16 = 8881;


///  - a text file in any format OR a dir with a file: rppd.rppd_config names are: 'schema', 'url', 'bind'
///  - three optional args, in any order: config schema, db connection url (starts with 'postgres://', binding IP and port default is 'localhost:8881'
///  - use PGPASSWORD env variable (or from file) to postgres connection
///  - use PGUSER env variable (or read from file) to postgres connection
///  - priority is: env, if no set, than param, than file, than default
pub fn usage() -> String {
    format!("{}\n\n{}\n  {} {}.{}\n{}",
            tr!("args.usage"),
            tr!("args.defaults"),
            DEFAULT_DB_URL,
            DEFAULT_SCHEMA,
            CFG_TABLE,
            tr!("args.more"),
    )
}

/// App start args
///  - a text file in any format OR a dir with a file: rppd.rppd_config names are: 'schema', 'url', 'bind'
///  - three optional args, in any order: config schema, db connection url (starts with 'postgres://', binding IP and port default is 'localhost:8881'
///  - use PGPASSWORD env variable (or from file) to postgres connection
///  - use PGUSER env variable (or read from file) to postgres connection
///  - priority is: env, if no set, than param, than file, than default
#[derive(Debug, Clone, PartialEq)]
pub struct RppdConfig {
    /// The node uuid
    pub node: Uuid,
    /// The cluster uuid
    pub cluster: Uuid,
    /// The readable name for a node host instance.
    pub name: String,
    pub schema: String,
    pub table: String,
    pub db_url: String,
    /// Apache DataFusion (aka Ballista) scheduler address, ex: "df://localhost:50050", to expose a `DF` python client.
    /// None disables the DF client. Requires the "datafusion" cargo feature and the python 'ballista' package
    pub df_url: Option<String>,
    /// ClickHouse HTTP endpoint, ex: "http://localhost:8123", to expose a `CH` python client.
    /// None disables the CH client. Requires the python 'clickhouse_connect' package
    pub ch_url: Option<String>,
    pub user: String,
    pub pwd: String,
    pub file: Option<String>,

    pub bind: String,
    pub port: u16,
    /// MAX_QUEUE_SIZE
    pub max_queue_size: usize,
    pub force_master: bool,
    pub verbose: bool,
    /// [db-tag] The database this instance serves, when it is not an embedder's
    /// default one (yt-pgxt combined-config.md D11: one rppd per database): its
    /// queues are `/q/<db_tag>.<name>` for the `/q/<name>` its functions name, and
    /// its calls to its peers carry it (`rppd-db`), for the instance of that
    /// database there. Empty: queues as named, calls untagged.
    pub db_tag: String,
    /// [rppd-spare] Whether this instance takes queue messages. Off: it opens no etcd watcher,
    /// for a node whose writes would be refused - a message it took was lost
    pub consume: bool,
    /// [ceilings] What this instance's functions may take at most (ceilings.rs): the embedder's,
    /// outside the database the functions are written in. Default: none
    pub ceilings: crate::ceilings::Ceilings,
    /// [ceilings] The key prefixes the sandbox's `ETCD` reaches (`/a/<id>/`, `/q/<db>.`), a key
    /// outside them refused (RPPD-E198); each ends with `/` (`/a/1` would reach `/a/10/` too).
    /// Empty: every key, as before. CPython's etcd3 is not held
    pub etcd_prefixes: Vec<String>,
    /// [jwt] The issuers whose tokens the sandbox's `JWT.verify` takes (jwt.rs). Empty: no `JWT`
    pub jwt_issuers: Vec<JwtIssuer>,
    /// [tenant-fn] The role a sandbox call's SQL runs as - a tenant's database owner (YT global): each of the
    /// sandbox's connections enters it with the YT extension's session lock (`yt_session_enter`), so a call
    /// changes it by no means (SET ROLE, RESET ROLE refused; a function that changes it ends the connection), and
    /// a connection is not reused after a call. Empty: the node's role, as before
    pub db_role: String,
}

/// [jwt] An issuer of tokens: its `iss`, the audience its tokens are checked for when the call
/// names none, its keys - a JWKS's JSON, as the embedder fetched it (Ed25519 keys are used)
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JwtIssuer {
    pub issuer: String,
    pub audience: String,
    pub jwks: String,
}

impl Default for RppdConfig {
    fn default() -> Self {
        let user = match std::env::var_os("PGUSER") {
            Some(a) => a.to_str().unwrap_or("postgres").to_string(),
            _ => match std::env::var_os("USER") {
                Some(a) => a.to_str().unwrap_or("postgres").to_string(),
                _ => "postgres".to_string(),
            }
        };
        let pwd = match std::env::var_os("PGPASSWORD") {
            Some(a) => a.to_str().unwrap_or("").to_string(),
            _ => "".to_string(),
        };
        let this = match std::env::var_os("HOSTNAME") {
            Some(a) => a.to_str().unwrap_or(LOCALHOST).to_string(),
            _ => fs::read_to_string("/etc/hostname").unwrap_or(LOCALHOST.to_string()).trim().to_string(),
        };

        RppdConfig {
            node: Uuid::new_v4(),
            cluster: Uuid::new_v4(),
            name: this,
            db_url: DEFAULT_DB_URL.replace("$USER", user.as_str()),
            df_url: None,
            ch_url: None,
            user,
            pwd,
            file: None,
            schema: "public".to_string(),
            table: CFG_TABLE.to_string(),
            bind: LOCALHOST.to_string(),
            port: DEFAULT_PORT,
            max_queue_size: RppdConfig::max_queue_size(),
            force_master: false,
            verbose: false,
            db_tag: String::new(),
            consume: true,
            ceilings: Default::default(),
            etcd_prefixes: vec![],
            jwt_issuers: vec![],
            db_role: String::new(),
        }
    }
}

impl Display for RppdConfig {
    #[inline(always)]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        writeln!(f, "db: {}", self.db_url)?;
        if let Some(df) = &self.df_url {
            writeln!(f, "df: {}", df)?;
        }
        if let Some(ch) = &self.ch_url {
            writeln!(f, "ch: {}", ch)?;
        }
        if let Some(fl) = &self.file {
            writeln!(f, "config: {}", fl)?;
        }
        Ok(())
    }
}

impl RppdConfig {
    #[cfg(not(feature = "lib-embedded"))]
    /// first arg is an app itself
    pub fn new(input: Vec<String>) -> Result<Self, String> {
        
        if input.len() > 6 {
            return Err(tr!("args.too_many", count = (input.len() - 1)));
        } else if input.len() == 1 { // default using env
            return Ok(RppdConfig::default());
        }

        let mut cfg = HashMap::new();
        let mut file_idx = 0;
        for (i, arg) in input.iter().enumerate().skip(1) {
            match RppdConfig::try_load(arg, &mut cfg) {
                Ok(_) => {
                    if !cfg.is_empty() {
                        file_idx = i;
                        break;
                    }
                }
                Err(_e) => {}
            }
        }
        let def = RppdConfig::default();
        let mut user = def.user.clone();
        let mut db_url = def.db_url.clone();
        let mut df_url = def.df_url.clone();
        let mut ch_url = def.ch_url.clone();
        let mut pwd = def.pwd.clone();
        let file = if file_idx > 0 { Some(input[file_idx].to_string()) } else { None };
        let mut schema = def.schema.clone();
        let mut name = def.name.clone();
        let mut node = def.node;
        let mut cluster = def.cluster;
        let mut bind = def.bind.clone();
        let mut port = DEFAULT_PORT;
        let mut force_master = false;
        let mut verbose = false;

        // [url-user] PGUSER and PGPASSWORD, read once: checked first for each argument, either one
        // set took every argument - the URL, the bind address, the schema - and none was read
        if let Some(v) = RppdConfig::try_parse_env(&cfg, "PGUSER") {
            user = v;
        }
        if let Some(v) = RppdConfig::try_parse_env(&cfg, "PGPASSWORD") {
            pwd = v;
        }
        for (i, arg) in input.iter().enumerate().skip(1) {
            if i != file_idx {
                if arg.as_str() == "--verbose" {
                    verbose = true;
                } else if let Some(v) = RppdConfig::try_parse_cfg(arg, &cfg, "postgresql://", URL) {
                    db_url = v;
                } else if let Some(v) = RppdConfig::try_parse_cfg(arg, &cfg, "df://", DF) {
                    // Apache DataFusion (aka Ballista) scheduler url, checked before BIND since it also contains ':'
                    df_url = Some(v);
                } else if let Some(v) = RppdConfig::try_parse_cfg(arg, &cfg, "http://", CH) {
                    // ClickHouse HTTP endpoint, likewise before BIND
                    ch_url = Some(v);
                } else if arg.starts_with("--force_master=") {
                    force_master = arg.ends_with("=true") || arg.ends_with("=yes");
                } else if arg.starts_with("--name=") {
                    let v: Vec<&str> = arg.split("=").collect();
                    if v.len() > 1 { name = v[1].to_string(); }
                } else if let Some(v) = RppdConfig::try_parse_cfg(arg, &cfg, ":", BIND) {
                    let b: Vec<&str> = v.split(":").collect();
                    bind = b[0].to_string();
                    if b.len() > 1 {
                        match b[1].parse::<u16>() {
                            Ok(v) => { port = v; }
                            Err(e) => {
                                return Err(tr!("args.port", value = v, err = e));
                            }
                        }
                    }
                } else if let Some(v) = RppdConfig::try_parse_cfg(arg, &cfg, "", SCHEMA) {
                    let s: Vec<&str> = v.split(".").collect();
                    if s.len() > 2 {
                        return Err(tr!("args.schema", value = v));
                    }
                    schema = s[0].to_string();
                } else if arg.starts_with("--node=") {
                    let v: Vec<&str> = arg.split("=").collect();
                    if v.len() > 1 { node = Uuid::from_str(v[1]).unwrap_or(node); }
                } else if arg.starts_with("--cluster=") {
                    let v: Vec<&str> = arg.split("=").collect();
                    if v.len() > 1 { cluster = Uuid::from_str(v[1]).unwrap_or(cluster); }
                }
            }
        }

        // [url-user] the URL's own user and password, when it names them: db_url() builds the
        // connection from these, and a URL's `postgres@` gave way to $USER
        if let Some((u, p)) = url_credentials(&db_url) {
            if !u.is_empty() {
                user = u;
            }
            if let Some(p) = p {
                pwd = p;
            }
        }
        Ok(RppdConfig {
            node, cluster, name, db_url, df_url, ch_url, user, pwd, file,
            schema, table: CFG_TABLE.to_string(),
            bind, port,
            max_queue_size: RppdConfig::max_queue_size(),
            force_master,
            verbose,
            db_tag: String::new(),
            consume: true,
            ceilings: Default::default(),
            etcd_prefixes: vec![],
            jwt_issuers: vec![],
            db_role: String::new(),
        })
    }

    #[inline]
    fn max_queue_size() -> usize {
        match env::var_os("MAX_QUEUE_SIZE") {
            Some(a) => a.to_str().unwrap_or("").to_string(),
            _ => "".to_string(),
        }.parse::<usize>().unwrap_or(MAX_QUEUE_SIZE)
    }

    /// taking values from env, than file
    #[inline]
    #[cfg(not(feature = "lib-embedded"))]
    fn try_parse_cfg(input: &String, cfg: &HashMap<String, String>, value: &str, name: &str) -> Option<String> {
        if value.is_empty() || input.contains(value) {
            Some(input.to_string())
        } else {
            cfg.get(name).map(|v| v.to_string())
        }
    }

    /// taking values from env, than file
    #[inline]
    fn _try_parse_uu(input: &String, cfg: &HashMap<String, String>, value: &str, name: &str) -> Option<String> {
        if value.is_empty() || input.contains(value) {
            Some(input.to_string())
        } else {
            cfg.get(name).map(|v| v.to_string())
        }
    }

    /// taking values from args, than file
    #[inline]
    #[cfg(not(feature = "lib-embedded"))]
    fn try_parse_env(cfg: &HashMap<String, String>, name: &str) -> Option<String> {
        let res = env::var_os(name).map(|v| v.to_str().unwrap_or("").to_string());

        if res.is_none() {
            cfg.get(name).map(|v| v.to_string())
        } else {
            res
        }
    }

    ///  - priority is: env, if no set, than param, than file, than default
    #[inline]
    #[cfg(not(feature = "lib-embedded"))]
    fn try_load(file: &String, cfg: &mut HashMap<String, String>) -> Result<(), String> {
        let p = Path::new(file);
        if p.is_dir() {
            RppdConfig::try_load(&format!("{}/{}{}", file, DEFAULT_SCHEMA, CFG_TABLE), cfg)
        } else if p.is_file() {
            let f = File::open(file).map_err(|e| e.to_string())?;
            RppdConfig::load(f, cfg);
            Ok(())
        } else {
            Err(tr!("args.no_file", path = file))
        }
    }

    #[inline]
    #[cfg(not(feature = "lib-embedded"))]
    fn load(f: File, cfg: &mut HashMap<String, String>) {
        let reader = BufReader::new(f);
        for line in reader.lines() {
            if let Ok(l) = line
                && let Some(i) = l.chars().position(|c| c == '=' || c == ':' || c == '#' || c == ';' || c == '/' || c == '[')
                    && l.as_bytes()[i] != b'#' && l.as_bytes()[i] != b';' && l.as_bytes()[i] != b'/' && l.as_bytes()[i] != b'[' {
                        let key = l[..i].trim().to_lowercase();
                        let value = l[i + 1..].trim().to_string();
                        cfg.insert(key, value);
                    }
        }
    }


    #[allow(dead_code)]
    fn parse_table_name(src: &String, t: &String) -> String {
        if !t.is_empty() {
            if t.ends_with(".") {
                format!("{}{}", t, CFG_TABLE)
            } else if t.starts_with(".") {
                format!("{}{}", DEFAULT_SCHEMA, t)
            } else if t.find(".").is_none() {
                format!("{}.{}", DEFAULT_SCHEMA, t)
            } else {
                src.to_string()
            }
        } else {
            src.to_string()
        }
    }

    pub(crate) fn db_url(&self) -> String {
        let urls: Vec<&str> = self.db_url.split("@").collect();
        format!("postgres://{}:{}@{}", self.user, self.pwd, urls[urls.len() - 1])
    }

    /// [rppd-tables] The connection URL rppd uses, user and password in it - for an
    /// embedding process to run `ensure_schema` where rppd would connect.
    pub fn connection_url(&self) -> String {
        self.db_url()
    }

    /// [db-tag] A queue key in this instance's namespace: `/q/<name>...` (or
    /// `/queue/`) becomes `/q/<db_tag>.<name>...`; anything else, or an untagged
    /// instance, as given. A dot, not a slash: etcds takes one segment after `/q/`
    /// as the queue's name, so `/q/<db_tag>/<name>` was no queue any consumer had.
    pub fn qkey(&self, key: &str) -> String {
        if self.db_tag.is_empty() {
            return key.to_string();
        }
        for root in ["/q/", "/queue/"] {
            if let Some(rest) = key.strip_prefix(root) {
                return format!("{}{}.{}", root, self.db_tag, rest);
            }
        }
        key.to_string()
    }

    /// [db-tag] A key as this instance's functions name it: its namespace taken off.
    pub fn unqkey(&self, key: &str) -> String {
        if self.db_tag.is_empty() {
            return key.to_string();
        }
        for root in ["/q/", "/queue/"] {
            if let Some(rest) = key.strip_prefix(root).and_then(|r| r.strip_prefix(&self.db_tag)).and_then(|r| r.strip_prefix('.')) {
                return format!("{}{}", root, rest);
            }
        }
        key.to_string()
    }

    /// Apache DataFusion (aka Ballista) scheduler url ready to pass to `BallistaSessionContext`, ex: "df://localhost:50050".
    /// None if not configured, disabling the `DF` python client
    #[allow(dead_code)] // the DF python client is not wired to it yet: config.rs reads the field itself
    pub(crate) fn df_url(&self) -> Option<String> {
        self.df_url.as_ref().map(|v| if v.starts_with("df://") { v.clone() } else { format!("df://{}", v) })
    }

    /// ClickHouse endpoint as a DSN `clickhouse_connect` accepts, scheme added when absent.
    #[cfg_attr(not(feature = "python"), allow(dead_code))] // [monty] CH: the runtimes' client
    pub(crate) fn ch_url(&self) -> Option<String> {
        self.ch_url.as_ref().map(|v| if v.contains("://") { v.clone() } else { format!("http://{}", v) })
    }
}

#[allow(warnings)]
/// [url-user] A connection URL's user and password (`scheme://user[:password]@host...`): None
/// when it names no user; the password None when it names none
#[cfg(not(feature = "lib-embedded"))]
fn url_credentials(url: &str) -> Option<(String, Option<String>)> {
    let rest = url.split_once("://").map(|(_, r)| r)?;
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let (userinfo, _) = authority.rsplit_once('@')?;
    Some(match userinfo.split_once(':') {
        Some((u, p)) => (u.to_string(), Some(p.to_string())),
        None => (userinfo.to_string(), None),
    })
}

#[cfg(test)]
#[cfg(not(feature = "lib-embedded"))]
mod tests {
    use std::fs;

    use uuid::Uuid;

    use super::*;

    /// [db-tag] a tagged instance's queues are its database's: `/q/<db>.<name>` on the
    /// wire, `/q/...` as its functions name them; an untagged one's as named
    #[test]
    fn a_tagged_instance_keeps_its_queues_apart() {
        let mut c = RppdConfig { db_tag: "appdb".into(), ..Default::default() };
        assert_eq!(c.qkey("/q/orders/producer/1"), "/q/appdb.orders/producer/1");
        assert_eq!(c.qkey("/queue/x"), "/queue/appdb.x");
        assert_eq!(c.qkey("public.t"), "public.t", "a table is no queue");
        assert_eq!(c.unqkey("/q/appdb.orders/producer/1"), "/q/orders/producer/1");
        assert_eq!(c.unqkey("/q/other.orders"), "/q/other.orders", "another database's");
        assert_eq!(c.unqkey("/q/appdbx.orders"), "/q/appdbx.orders", "a name that starts like the tag is no tag");
        // one segment after /q/: what etcds takes as the queue's name
        assert_eq!(c.qkey("/q/orders/producer/1").split('/').nth(2), Some("appdb.orders"));
        c.db_tag = String::new();
        assert_eq!(c.qkey("/q/orders"), "/q/orders");
        assert_eq!(c.unqkey("/q/orders"), "/q/orders");
    }

    /// [url-user] a URL's user and password are the connection's: `postgres@` was dropped for
    /// $USER, and rppd connected as a role that did not exist
    #[test]
    fn a_urls_user_and_password_are_taken() {
        assert_eq!(url_credentials("postgresql://ann:pw@127.0.0.1:5498/db"), Some(("ann".into(), Some("pw".into()))));
        assert_eq!(url_credentials("postgresql://bob@127.0.0.1/db?sslmode=disable"), Some(("bob".into(), None)));
        assert_eq!(url_credentials("postgresql://127.0.0.1:5498/db"), None);
        assert_eq!(url_credentials("postgresql://u@host/db?x=a@b"), Some(("u".into(), None)), "an @ after the host is not the user's");
        let c = RppdConfig::new(vec!["rppd".into(), "postgresql://ann:pw@127.0.0.1:5498/rppd_e2e".into(), "127.0.0.1:18881".into()]).unwrap();
        assert_eq!((c.user.as_str(), c.pwd.as_str(), c.port), ("ann", "pw", 18881));
        assert_eq!(c.db_url(), "postgres://ann:pw@127.0.0.1:5498/rppd_e2e");
    }

    #[inline]
    fn uuid() -> String {
        let x = Uuid::new_v4();
        x.hyphenated().to_string()[..8].into()
    }

    // #[test]
    fn config_args_file1_test() {
        let f = format!("/tmp/yt-{}.cfg", uuid());
        fs::write(&f, "db=p\nconfig=c").ok();
        let cfg = ["test".to_string(), f.clone()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.db_url.as_str(), "p");
        assert_eq!(cfg.schema.as_str(), "public");
        fs::remove_file(&f).ok();
    }

    // #[test]
    fn config_args_file2_test() {
        let f = format!("/tmp/yt-{}.cfg", uuid());
        fs::write(&f, "db = p\nconfig : c").ok();
        let cfg = ["test".to_string(), f.clone()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.db_url.as_str(), "p");
        assert_eq!(cfg.schema.as_str(), "public.c");
        fs::remove_file(&f).ok();
    }

    #[test]
    fn config_args_1_test() {
        let cfg = ["test".to_string(), "postgresql://db".to_string()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.db_url.as_str(), "postgresql://db");
    }

    #[test]
    fn config_args_2_test() {
        let cfg = ["test".to_string(), "postgresql://db".to_string(), "c".to_string()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.db_url.as_str(), "postgresql://db");
        assert_eq!(cfg.schema.as_str(), "c");
    }

    #[test]
    fn config_args_4_test() {
        assert!(RppdConfig::new(vec![]).is_ok())
    }


    #[test]
    fn config_args_5_test() {
        let cfg = ["test".to_string(), "--force_master=true".to_string(), "postgresql://db".to_string(), "c".to_string()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.db_url.as_str(), "postgresql://db");
        assert_eq!(cfg.schema.as_str(), "c");
        assert!(cfg.force_master);
    }

    #[test]
    fn config_args_parsing_test() {
        assert_eq!("".to_string(), RppdConfig::parse_table_name(&"".to_string(), &"".to_string()));
        assert_eq!(format!("s.{}", CFG_TABLE),
                   RppdConfig::parse_table_name(&"".to_string(), &"s.".to_string()));
        assert_eq!(format!("{}.t", DEFAULT_SCHEMA),
                   RppdConfig::parse_table_name(&"".to_string(), &".t".to_string()));
        assert_eq!(format!("{}.t", DEFAULT_SCHEMA),
                   RppdConfig::parse_table_name(&"".to_string(), &"t".to_string()));
    }

    #[test]
    fn config_args_df_test() {
        let cfg = ["test".to_string(), "postgresql://db".to_string(), "df://scheduler:50050".to_string()].to_vec();
        let cfg = RppdConfig::new(cfg).unwrap();
        assert_eq!(cfg.df_url.as_deref(), Some("df://scheduler:50050"));
        assert_eq!(cfg.df_url().as_deref(), Some("df://scheduler:50050"));
    }

    #[test]
    fn df_url_normalize_test() {
        let mut cfg = RppdConfig::default();
        assert_eq!(cfg.df_url(), None);
        cfg.df_url = Some("scheduler:50050".to_string());
        assert_eq!(cfg.df_url().as_deref(), Some("df://scheduler:50050"));
    }

    #[test]
    fn ch_url_normalize_test() {
        let mut cfg = RppdConfig::default();
        // unset means no CH client is exposed to python at all
        assert_eq!(cfg.ch_url(), None);
        cfg.ch_url = Some("ch.lan:8123".to_string());
        assert_eq!(cfg.ch_url().as_deref(), Some("http://ch.lan:8123"));
        // an explicit scheme is left alone, https included
        cfg.ch_url = Some("https://ch.lan:8443".to_string());
        assert_eq!(cfg.ch_url().as_deref(), Some("https://ch.lan:8443"));
    }

    #[test]
    fn dns_test() {
        let ips: Vec<std::net::IpAddr> = dns_lookup::lookup_host("localhost").unwrap().collect();
        assert!(ips.len() > 0);
        let ipsd: Vec<std::net::IpAddr> = dns_lookup::lookup_host("127.0.0.1").unwrap().collect();
        assert_eq!(ipsd.len(), 1);
    }
}

#[cfg(test)]
#[path = "arg_config_cov_test.rs"]
mod cov_test;
