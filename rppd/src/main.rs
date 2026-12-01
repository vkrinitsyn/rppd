// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
/*%LPH%*/
#![allow(warnings, unused, dead_code)]
extern crate core;
#[macro_use]
extern crate slog;

rust_i18n::i18n!("locales", fallback = "en");

mod banner;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::atomic::Ordering;
use bb8_postgres::tokio_postgres::GenericClient;

use slog::Logger;
use sloggers::Build;
use sloggers::terminal::{Destination, TerminalLoggerBuilder};
use sloggers::types::{Severity, SourceLocation};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc::Sender;
use tonic::transport::Server;

use rppd_common::protogen::rppd::rppd_node_server::*;
use rppd_common::protogen::rppd::SwitchRequest;
use rppde::arg_config::RppdConfig;
use rppde::arg_config;
use rppde::rd_config::RppdNodeCluster;

#[cfg(feature = "etcd-provided")]
compile_error!("only etcd-embeded or etcd-external feature can be enabled at this main compile; to build lib only use: '--features etcd-provided --no-default-features --lib'");
// #[cfg(any(feature = "lib-embedded", feature = "tracer"))]
// compile_error!("main is not compatible with selected features");

/// [lib-embedded] A build with the feature is the library: this binary only says so, and an
/// integration test of the package still links. The server's `main` is the one below
#[cfg(feature = "lib-embedded")]
fn main() -> ExitCode {
    eprintln!("{}", rppde::tr!("main.lib"));
    ExitCode::FAILURE
}

/// db connection is required
#[cfg(not(feature = "lib-embedded"))]
#[tokio::main(flavor = "multi_thread", worker_threads = 10)]
async fn main() -> ExitCode {
    // [banner] DBinvent's, on a console run only
    banner::show("rppd");
    // [i18n] the messages' language: LC_ALL, LC_MESSAGES or LANG, as ytserv and ytctl take
    // theirs (src/i18n.rs); inside ytserv rppd follows the node's (its set_lang). The
    // embedded etcd's in the same one: it reads LANG alone
    etcds::set_lang(&rppde::i18n::lang());
    let log = logger(true);

    let app_name = rppde::tr!("main.name");
    // @claude add banenr like in sge
    info!(log, "{} {}", app_name, env!("CARGO_PKG_VERSION"));
    info!(log, "{}", rppde::tr!("main.about"));

    let input: Vec<String> = std::env::args_os().map(|e| e.to_string_lossy().to_string()).collect();
    match RppdConfig::new(input) {
        Ok(c) => {
            let log = logger(c.verbose);
            match RppdNodeCluster::init(
                c, log.clone(),
                #[cfg(feature = "tracer")] None,
            ).await {
                Ok(srv) => {
                    match srv.serve().await {
                        Ok(_) => {
                            let sht = wait_for_signal().await;
                            srv.unmaster().await;
                            ExitCode::from(0)
                        }
                        Err(e) => {
                            error!(log, "{}", rppde::tr!("main.error", err = e));
                            ExitCode::from(11)
                        }
                    }
                }
                Err(e) => {
                    error!(log, "{}", rppde::tr!("main.error", err = e));
                    ExitCode::from(12)
                }
            }
        }
        Err(e) => {
            error!(log, "{}", rppde::tr!("main.error", err = e));
            info!(log, "{}", arg_config::usage());
            ExitCode::from(22)
        }
    }
}

async fn wait_for_signal() -> Result<String, String> {
    let mut int_stream = signal(SignalKind::interrupt()).map_err(|e| e.to_string())?;
    let mut term_stream = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    let mut hangup_stream = signal(SignalKind::hangup()).map_err(|e| e.to_string())?;
    let sig = tokio::select! {
		_ = int_stream.recv() => {"interrupt"},
		_ = term_stream.recv() => {"terminate"},
		_ = hangup_stream.recv() => {"hangup"},
	};
    Ok(sig.to_string())
}

pub fn logger(verbose: bool) -> Logger {
    let mut builder = TerminalLoggerBuilder::new();
    builder.channel_size(10240);
    builder.destination(Destination::Stdout);

    #[cfg(debug_assertions)]
    builder.source_location(SourceLocation::LocalFileAndLine);

    #[cfg(not(debug_assertions))]
    builder.source_location(SourceLocation::None);

    builder.level(severity(verbose));
    builder.overflow_strategy(sloggers::types::OverflowStrategy::Drop);
    builder.build().unwrap()
}

#[inline]
#[cfg(debug_assertions)]
fn severity(verbose: bool) -> Severity {
    if verbose { Severity::Trace }
    else { Severity::Debug }
}

#[cfg(not(debug_assertions))]
fn severity(verbose: bool) -> Severity {
    if verbose { Severity::Debug }
    else { Severity::Info }
}

#[cfg(test)]
mod tests {
    #![allow(warnings, unused)]

	#[tokio::test]
    async fn test_compile() {
        assert!(true);
    }
}
