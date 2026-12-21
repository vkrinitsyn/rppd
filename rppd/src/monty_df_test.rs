// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty-df] DF in the sandbox: on this host only; a batch's values as Python values; and a
//! call through a small Flight SQL server of the test's own (the scheduler's protocol), from
//! the sandbox (RPPD_MONTY_WORKER) to its rows.

use std::sync::Arc;

use arrow_array::{BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use arrow_schema::{Field, Schema};
use prost::Message;
use tonic::{Request, Response, Status};

use super::*;

#[test]
fn df_reaches_the_scheduler_on_this_host_only() {
    assert_eq!(local_endpoint("df://localhost:50050").unwrap(), "http://localhost:50050");
    assert_eq!(local_endpoint("df://127.0.0.1").unwrap(), "http://127.0.0.1:50050", "its port by default");
    assert_eq!(local_endpoint("df://[::1]:6000").unwrap(), "http://[::1]:6000");
    assert_eq!(local_endpoint("df://localhost:50050/path").unwrap(), "http://localhost:50050", "no path");
    for remote in ["df://scheduler:50050", "df://10.0.0.5:50050", "df://example.com", "df://localhost:50050@evil.example"] {
        let e = local_endpoint(remote).unwrap_err();
        assert!(format!("{}", e).contains("RPPD-E191"), "{}: {}", remote, e);
    }
}

fn batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true), Field::new("name", DataType::Utf8, true),
        Field::new("ok", DataType::Boolean, true), Field::new("x", DataType::Float64, true),
        Field::new("raw", DataType::Binary, true), Field::new("day", DataType::Date32, true),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![Some(1), None])), Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
        Arc::new(BooleanArray::from(vec![Some(true), Some(false)])), Arc::new(Float64Array::from(vec![Some(2.5), None])),
        Arc::new(BinaryArray::from(vec![Some(b"\x01".as_ref()), None])), Arc::new(Date32Array::from(vec![Some(20423), None])),
    ]).unwrap()
}

#[test]
fn a_batchs_values_come_as_python_values() {
    let rows = batch_rows(&batch());
    assert_eq!(rows[0].py_repr(), "(1, 'a', True, 2.5, b'\\x01', '2025-12-01')");
    assert_eq!(rows[1].py_repr(), "(None, 'b', False, None, None, None)");
}

/// The scheduler's Flight SQL, as much as DF.sql asks of it: a statement's info, its ticket's rows
#[derive(Clone)]
struct Scheduler;

#[tonic::async_trait]
impl FlightSqlService for Scheduler {
    type FlightService = Scheduler;

    async fn get_flight_info_statement(&self, q: CommandStatementQuery, _r: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        let ticket = TicketStatementQuery { statement_handle: q.query.into_bytes().into() };
        Ok(Response::new(FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())))))
    }

    async fn do_get_statement(&self, t: TicketStatementQuery, _r: Request<Ticket>) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        assert_eq!(String::from_utf8_lossy(&t.statement_handle), "select * from t", "the query as the sandbox gave it");
        let data = FlightDataEncoderBuilder::new()
            .build(tokio_stream::once(Ok(batch())))
            .map(|r| r.map_err(|e| Status::internal(e.to_string())));
        Ok(Response::new(Box::pin(data)))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn df_in_the_sandbox_gets_the_schedulers_rows() {
    let worker = std::env::var("RPPD_MONTY_WORKER").ok().filter(|w| std::path::Path::new(w).exists());
    let Some(worker) = worker else {
        eprintln!("no Monty worker (RPPD_MONTY_WORKER): skipped");
        return;
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(tonic::transport::Server::builder().add_service(FlightServiceServer::new(Scheduler))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(l)));
    let s = crate::monty_rt::Settings { worker, timeout: Duration::from_secs(10), memory_mb: 64, workers: 1, suspensions: 100, output_kb: 64, result_mb: 4 };
    let pool = crate::monty_rt::new_pool(&s).await.expect("workers");
    let ctx = crate::monty_rt::MontyContext::new(Arc::new(pool), s, crate::monty_svc::Services {
        db: None, db_url: None, etcd: None, ch_url: None, df_url: Some(format!("df://127.0.0.1:{}", port)), ..Default::default() });
    let fc = crate::rd_fn::RpFn { id: 70, code: "r = DF.sql('select * from t')\nprint(r.column_names)\nprint(r.result_rows)\n".into(),
        checksum: String::new(), schema_table: "public.t".into(), topic: String::new(), queue: true, cleanup_logs_min: 0,
        priority: 1, fn_logging: true, verbose_debug: false, secret_names: None, breaker_fails: 0, breaker_slow_ms: 0,
        breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0, notify_q: None, dlq: None, max_parallel: 0,
        min_parallel: 1, target_ms: 0, rate_per_sec: 0, burst: 1, max_backlog: 0, test_level: None, test_timestamp: None,
        runtime: "RustSandbox".into() };
    let out = ctx.run(&fc, crate::monty_rt::inputs(&crate::rd_fn::RpFnLog::default(), &fc), &fc.code).await.expect("runs");
    assert!(out.contains("('id', 'name', 'ok', 'x', 'raw', 'day')"), "{}", out);
    assert!(out.contains("[(1, 'a', True, 2.5, b'\\x01', '2025-12-01'), (None, 'b', False, None, None, None)]"), "{}", out);
}
