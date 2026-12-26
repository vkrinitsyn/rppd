// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
// to use this package as embeded library
// [rppd-monty] no unsafe code but CPython's (py.rs): a host taking rppd with Monty alone stays without;
// a test build left out - its env::set_var (unsafe since edition 2024) is no code a host takes
#![cfg_attr(all(not(feature = "python"), not(test)), forbid(unsafe_code))]

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use crate::rd_config::RppdNodeCluster;
use slog::{crit, info};
use tonic::transport::Server;
use tonic::transport::server::Router;
use rppd_common::protogen::rppd::rppd_node_server::*;
use rppd_common::protogen::rppd::SwitchRequest;
use rppd_common::protogen::rppg::rppd_trigger_server::RppdTriggerServer;

rust_i18n::i18n!("locales", fallback = "en");

/// [i18n] the messages' language, and tr! - first, so every module below has the macro
#[macro_use]
pub mod i18n;

pub mod arg_config;

pub mod rd_config;
mod rd_fn;
mod rd_queue;

/// [monty] the CPython runtime: the `python` feature
#[cfg(feature = "python")]
mod py;
/// [monty] the sandbox runtime: the `monty` feature
#[cfg(feature = "monty")]
mod monty_rt;
#[cfg(feature = "monty")]
mod monty_svc;
#[cfg(feature = "monty-df")]
mod monty_df;
/// [monty] a function's runtime, as the pool holds it; a queue's line item; SECRET's policy
mod engine;
/// [ceilings] what an instance's functions may take at most, the embedder's
pub mod ceilings;
/// [jwt] a token checked against the embedder's issuers, for the sandbox's JWT
#[cfg(feature = "monty")]
mod jwt;
mod call;
mod secret;

mod rd_rpc;
mod cron;
mod cadence;
mod breaker;
mod rd_breaker;
mod shaper;
mod rd_shaper;
#[cfg(feature = "tracer")]
mod metrics;
#[cfg(feature = "tracer")]
mod trace;
mod schema;
mod rd_monitor;
/// [test] a function's own test(level), on a check only
mod rd_test;
mod rd_etcd;
pub mod router; // [db-tag] one rppd per database behind one port

// re export for use in lib integration
pub use rppd_common::protogen::rppc::DbEventRequest;

/// Logging prefix, to start every loggin message with a string to use in a server as a module
#[cfg(feature = "lib-embedded")]
const LP: &str = "[py] ";

/// Logging prefix stub
#[cfg(not(feature = "lib-embedded"))]
const LP: &str = "";


const SG: &str = include_str!("../rppd.yaml");

/// Schema Guard compatible schema definition, to be used in case of use as embedded library, to avoid the need of a separate rppd.yaml file.
/// This is used to have a lib run without extantion install and trigger function configured.
/// <li> @extschema@ will be replaced by the schema name to get config table deployed into</li>
/// <li> Use: MigrationOptions.exclude_triggers to avoid trigegr creatino otherwithe use CREATE EXTENTION instead to create all tables as well </li>
///
/// use entered_schema.rppd_function to complete a RPPD instance configuration
pub fn get_schema_def(schema: &str) -> String {
    SG.replace("@extschema@", schema)
}

/// [rppd-tables] rppd's tables created where they are missing, by SchemaGuard over
/// rppd.yaml - tables and columns, never a trigger (`rppd_event()` is rppd's own
/// extension's). ytserv calls it for its catalog and each database of C `rppd_dbs`
/// (yt-pgxt combined-config.md D11). The number of changes made.
pub async fn ensure_schema(db_url: &str, schema: &str) -> Result<usize, String> {
    schema::migrate(db_url, schema).await
}

/// [q-dead] How often a served connection is probed, over HTTP/2 and TCP.
const KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(30);
/// [q-dead] How long a probe may go unanswered before the connection is closed.
const KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

impl RppdNodeCluster {
    /// called by main.rs
    pub async fn serve(&self) -> Result<(), String> {
        // [q-dead] keepalive: the embedded etcd frees what a queue consumer was
        // handed only when its stream closes, and a client whose host died or
        // was cut off leaves it half open (etcds agent.md, "Queues")
        let srv = Server::builder()
            .http2_keepalive_interval(Some(KEEPALIVE))
            .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
            .tcp_keepalive(Some(KEEPALIVE))
            .add_service(RppdNodeServer::new(self.clone()))
            .add_service(RppdTriggerServer::new(self.clone()));

        #[cfg(feature = "etcd-embeded")]
        let srv = self.etcd.read().await.add_all_services(srv);

        let (name, bind, port) = { let cfg = self.cfg.read().await;
            (cfg.name.clone(), cfg.bind.clone(), cfg.port)
        };

        let (adr, bind) = listen_addr(&bind, port)?;
        let bind = bind.as_str();

        #[cfg(feature = "etcd-embeded")] info!(self.log, "{}", tr!("lib.start_etcd", name = name, bind = bind));
        #[cfg(not(feature = "etcd-embeded"))] info!(self.log, "{}", tr!("lib.start", name = name, bind = bind));
        let log = self.log.clone();
        tokio::spawn(async move {
            match srv.serve(adr) // .serve_with_incoming_shutdown(uds_stream, rx.map(drop) )
                .await {
                Ok(()) => {
                    info!(log, "{}{}", LP, tr!("lib.bye"));
                }
                Err(e) => {
                    crit!(log, "{}", tr!("lib.serve", err = e));
                }
            }
        });

        Ok(())
    }

    /// in case of use as embedded lib bound to same port
    pub fn add_all_services(&self, srv: Router) -> Router {
        srv.add_service(RppdNodeServer::new(self.clone()))
            .add_service(RppdTriggerServer::new(self.clone()))
    }
    
    /// Follow an external leader election.
    ///
    /// Embedded in a cluster that already elects a leader (YT Cluster), rppd must
    /// not run an election of its own: the node the cluster made leader is the
    /// node that should execute functions. The embedder calls this whenever the
    /// leader changes, having already pointed `rppd_config.master` at that node.
    /// Returns true when the flag actually changed.
    /// [db-tag] Stop this instance - its database has no function left (yt-pgxt
    /// combined-config.md D11): it runs nothing, its queues are no longer watched and
    /// its monitor ends; what it holds is dropped with its last handle.
    pub async fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        self.master.store(false, Ordering::Relaxed);
        let ws: Vec<_> = self.watchers.write().await.drain().collect();
        for (q, w) in ws {
            #[allow(unused_mut)]
            let mut w = w;
            if let Err(e) = w.cancel().await {
                slog::warn!(self.log, "{}{}", LP, tr!("lib.unwatch", queue = q, err = e));
            }
        }
        slog::info!(self.log, "{}{}", LP, tr!("lib.stopped"));
    }

    /// [db-tag] A request to a peer, carrying this instance's database when it is a
    /// tagged one - the peer's router hands it to that database's instance
    pub(crate) async fn peer<T>(&self, m: T) -> tonic::Request<T> {
        let mut r = tonic::Request::new(m);
        let tag = self.cfg.read().await.db_tag.clone();
        if !tag.is_empty()
            && let Ok(v) = tag.parse() {
                r.metadata_mut().insert(router::DB_HEADER, v);
            }
        r
    }

    pub async fn set_master(&self, master: bool) -> bool {
        let was = self.master.swap(master, Ordering::Relaxed);
        if master && !was {
            // [cadence] a new term: what this node evaluated before is stale now
            self.master_epoch.fetch_add(1, Ordering::Relaxed);
        }
        if was != master {
            info!(self.log, "{}{}", LP, tr!("lib.follow", was = was, now = master));
        }
        was != master
    }

    /// [rppd-spare] Whether this instance takes queue messages. Off: every watcher goes, and no
    /// new one opens. On: one for each function on a queue. An embedder asserts it on every
    /// tick, so only a change does anything.
    pub async fn set_consume(&self, on: bool) {
        if self.consume.swap(on, Ordering::Relaxed) == on {
            return;
        }
        if on {
            for f in self.fns.write().await.values_mut() {
                f.watch_merge(None, self).await;
            }
        } else {
            let ws: Vec<_> = self.watchers.write().await.drain().collect();
            for (q, w) in ws {
                #[allow(unused_mut)]
                let mut w = w;
                if let Err(e) = w.cancel().await {
                    slog::warn!(self.log, "{}{}", LP, tr!("lib.unwatch", queue = q, err = e));
                }
            }
        }
    }

    /// The watches of the queues no function is on any more, ended: a message put there waits for a function
    /// instead of being taken for nobody, and the queue has one consumer less.
    pub(crate) async fn unwatch_unused(&self) {
        // held to the end: a function that comes to such a queue meanwhile opens its watch after this one ended
        let fns = self.fns.read().await;
        let gone: Vec<_> = {
            let mut ws = self.watchers.write().await;
            let unused: Vec<_> = ws.keys().filter(|q| !fns.values().any(|f| &f.schema_table == *q)).cloned().collect();
            unused.into_iter().filter_map(|q| ws.remove(&q).map(|w| (q, w))).collect()
        };
        for (q, w) in gone {
            #[allow(unused_mut)]
            let mut w = w;
            if let Err(e) = w.cancel().await {
                slog::warn!(self.log, "{}{}", LP, tr!("etcd.unwatch", queue = q, err = e));
            }
        }
    }

    /// Whether this node currently executes functions.
    pub fn is_master(&self) -> bool {
        self.master.load(Ordering::Relaxed)
    }

    /// Whether this instance has started: connected, registered and its functions
    /// loaded. An event that comes before is refused (RPPD-E122 "not started"), so an
    /// embedder waits for this before it says the instance is up.
    pub fn is_started(&self) -> bool {
        self.started.load(Ordering::Relaxed)
    }

    /// giveup master
    pub async fn unmaster(&self) {
        if self.master.load(Ordering::Relaxed) {
            let node_id = self.node_id.load(Ordering::Relaxed);
            let nodes = self.node_connections.read().await;
            for (k, n) in nodes.iter() {
                if k != &node_id { // in case of self link
                    if let Ok(node) = n
                        && let Ok(x) = node.lock().await.switch(self.peer(SwitchRequest { node_id }).await).await {
                            info!(self.log, "{} {:?}", tr!("lib.switch", from = node_id.to_string(), to = k.to_string()), x);
                            break;
                        }
                }
            }
        }
    }
}



/// [bind] The address to serve on: the first of `bind` (`host[:port]`, an `http://` url, a list),
/// its own port or else `port` - the arguments keep the port apart (`RppdConfig::port`), so a
/// numeric host came here without one and did not parse (RPPD-E012), only a name took `port`.
/// With it, the host as given.
pub(crate) fn listen_addr(bind: &str, port: u16) -> Result<(SocketAddr, String), String> {
    let first = bind.split(',').next().unwrap_or("");
    let hostport = first.split_once("//").map(|(_, r)| r).unwrap_or(first);
    let adr: Vec<&str> = hostport.split(':').collect();
    let host = adr[0].to_string();
    let port = adr.get(1).and_then(|p| p.parse::<u16>().ok()).unwrap_or(port);
    let ip = if host.chars().next().unwrap_or(' ').is_numeric() {
        host.parse::<std::net::IpAddr>().map_err(|e| tr!("lib.bind", bind = host, err = e))?
    } else {
        let ips: Vec<std::net::IpAddr> = dns_lookup::lookup_host(&host).expect(&tr!("lib.lookup", bind = host)).collect();
        *ips.first().ok_or_else(|| format!("{}{}", LP, tr!("lib.no_ip", bind = host)))?
    };
    Ok((SocketAddr::new(ip, port), host))
}

#[cfg(test)]
mod tests {
    #![allow(warnings, unused)]

    #[tokio::test]
    async fn test_compile() {
        assert!(true);
    }

    /// [bind] a numeric host takes the arguments' port when it names none; its own when it does
    #[test]
    fn a_numeric_host_serves_on_the_given_port() {
        let at = |b: &str, p: u16| super::listen_addr(b, p).map(|(a, h)| (a.to_string(), h));
        assert_eq!(at("127.0.0.1", 18881), Ok(("127.0.0.1:18881".into(), "127.0.0.1".into())));
        assert_eq!(at("127.0.0.1:9000", 1).unwrap().0, "127.0.0.1:9000");
        assert_eq!(at("http://127.0.0.1:9001,10.0.0.1:2", 1).unwrap().0, "127.0.0.1:9001");
        assert!(at("127.0.0.x", 1).is_err(), "no address");
    }
}

#[cfg(test)]
#[path = "lib_cov_test.rs"]
mod cov_test;

#[cfg(test)]
#[path = "cov_lock.rs"]
mod cov_lock;
