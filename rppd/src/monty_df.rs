// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] DF in the sandbox (the `monty-df` feature): SQL to the Ballista scheduler over Arrow
//! Flight SQL, its rows back - an API of the sandbox's own, not ballista's DataFrame (monty.md,
//! decided 2026-11-29): `DF.sql(query)` -> `result_rows`, `column_names`, as `CH.query`'s.
//! The scheduler serves Flight SQL when built with `--features flight-sql` and run with
//! `--flight-sql`, on its gRPC port. It takes every handshake - no login - so DF reaches it on
//! this host only (owner, 2026-11-29): a df_url that is not a loopback address is refused until a
//! login exists. A value comes as a Python value - a number, bool, str, bytes, None - anything
//! else (a date, a decimal, a list) as Arrow's own text of it.

use std::time::Duration;

use arrow_array::{Array, RecordBatch};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_schema::DataType;
use monty_types::{ExcType, MontyException, MontyObject};
use tokio_stream::StreamExt;

fn err(t: ExcType, m: impl Into<String>) -> MontyException {
    MontyException::new(t, Some(m.into()))
}

/// The scheduler's gRPC endpoint from df_url (`df://host:port`, as RppdConfig::df_url gives
/// it) - only on this host: localhost, 127.0.0.0/8 or ::1
pub(crate) fn local_endpoint(url: &str) -> Result<String, MontyException> {
    // host and port only: a path after them is no part of the endpoint
    let hostport = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let hostport = hostport.split('/').next().unwrap_or("");
    let host = match hostport.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => hostport.rsplit_once(':').map(|(h, _)| h).unwrap_or(hostport),
    };
    // no user part: `localhost:1@elsewhere` is elsewhere to an HTTP client
    let loopback = !hostport.contains('@') && (host.eq_ignore_ascii_case("localhost")
        || host.parse::<std::net::IpAddr>().map(|a| a.is_loopback()).unwrap_or(false));
    if !loopback {
        return Err(err(ExcType::PermissionError, tr!("monty.df_remote", url = url)));
    }
    let port_given = hostport.rsplit_once(':').map(|(_, p)| p.parse::<u16>().is_ok()).unwrap_or(false) && !hostport.ends_with(']');
    Ok(format!("http://{}{}", hostport, if port_given { "" } else { ":50050" }))
}

/// `query` on the scheduler at `url`: QueryResult(result_rows, column_names) - its batches up to
/// `cap` bytes in this process, past it MemoryError
pub(crate) async fn sql(url: &str, query: &str, cap: usize) -> Result<MontyObject, MontyException> {
    let endpoint = local_endpoint(url)?;
    let channel = tonic::transport::Channel::from_shared(endpoint.clone())
        .map_err(|e| err(ExcType::ValueError, e.to_string()))?
        .connect_timeout(Duration::from_secs(10))
        .connect().await
        .map_err(|e| err(ExcType::OSError, format!("DF {}: {}", endpoint, e)))?;
    let mut client = FlightSqlServiceClient::new(channel);
    let info = client.execute(query.to_string(), None).await.map_err(|e| err(ExcType::RuntimeError, format!("DF: {}", e)))?;
    let (mut rows, mut names, mut bytes) = (Vec::new(), Vec::new(), 0usize);
    for ep in info.endpoint {
        let Some(ticket) = ep.ticket else { continue };
        let mut stream = client.do_get(ticket).await.map_err(|e| err(ExcType::RuntimeError, format!("DF: {}", e)))?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| err(ExcType::RuntimeError, format!("DF: {}", e)))?;
            // the rows' objects cost more than the batch's arrays: counted twice
            bytes += batch.get_array_memory_size().saturating_mul(2);
            if bytes > cap {
                return Err(err(ExcType::MemoryError, tr!("monty.result_size", mb = cap >> 20)));
            }
            if names.is_empty() {
                names = batch.schema().fields().iter().map(|f| MontyObject::string(f.name().clone())).collect();
            }
            rows.extend(batch_rows(&batch));
        }
    }
    Ok(MontyObject::named_tuple("QueryResult", ["result_rows".to_string(), "column_names".to_string()],
        [MontyObject::list(rows), MontyObject::tuple(names)]))
}

/// a batch's rows, each a tuple
pub(crate) fn batch_rows(b: &RecordBatch) -> Vec<MontyObject> {
    (0..b.num_rows()).map(|r| MontyObject::tuple(b.columns().iter().map(|c| cell(c.as_ref(), r)))).collect()
}

/// one value of a column, as a Python value
fn cell(col: &dyn Array, r: usize) -> MontyObject {
    use arrow_array::cast::AsArray;
    use arrow_array::types::*;
    if col.is_null(r) {
        return MontyObject::none();
    }
    match col.data_type() {
        DataType::Boolean => MontyObject::bool(col.as_boolean().value(r)),
        DataType::Int8 => MontyObject::int(col.as_primitive::<Int8Type>().value(r) as i64),
        DataType::Int16 => MontyObject::int(col.as_primitive::<Int16Type>().value(r) as i64),
        DataType::Int32 => MontyObject::int(col.as_primitive::<Int32Type>().value(r) as i64),
        DataType::Int64 => MontyObject::int(col.as_primitive::<Int64Type>().value(r)),
        DataType::UInt8 => MontyObject::int(col.as_primitive::<UInt8Type>().value(r) as i64),
        DataType::UInt16 => MontyObject::int(col.as_primitive::<UInt16Type>().value(r) as i64),
        DataType::UInt32 => MontyObject::int(col.as_primitive::<UInt32Type>().value(r) as i64),
        DataType::UInt64 => {
            let v = col.as_primitive::<UInt64Type>().value(r);
            i64::try_from(v).map(MontyObject::int).unwrap_or_else(|_| MontyObject::string(v.to_string()))
        }
        DataType::Float32 => MontyObject::float(col.as_primitive::<Float32Type>().value(r) as f64),
        DataType::Float64 => MontyObject::float(col.as_primitive::<Float64Type>().value(r)),
        DataType::Utf8 => MontyObject::string(col.as_string::<i32>().value(r).to_string()),
        DataType::LargeUtf8 => MontyObject::string(col.as_string::<i64>().value(r).to_string()),
        DataType::Utf8View => MontyObject::string(col.as_string_view().value(r).to_string()),
        DataType::Binary => MontyObject::bytes(col.as_binary::<i32>().value(r).to_vec()),
        DataType::LargeBinary => MontyObject::bytes(col.as_binary::<i64>().value(r).to_vec()),
        _ => arrow_cast::display::ArrayFormatter::try_new(col, &Default::default())
            .map(|f| MontyObject::string(f.value(r).to_string()))
            .unwrap_or_else(|_| MontyObject::none()),
    }
}

#[cfg(test)]
#[path = "monty_df_test.rs"]
mod tests;
