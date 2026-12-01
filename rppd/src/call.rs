// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [monty] A queue's line item: a call waiting, running or run elsewhere - the same whatever
//! runtime the function is in (it was PyCall in py.rs)

use std::time::Instant;

use uuid::Uuid;

use crate::rd_fn::RpFnLog;

/// Queue configuration
// a queue line holds mostly Local calls: a Box for each would cost more than the size it saves
#[allow(clippy::large_enum_variant)]
#[allow(dead_code)] // as in py.rs, where it was: the remote variants are for the queue's future use
#[derive(Debug, Clone)]
pub enum FnCall {
    /// scheduled local future call. this._fn must set
    Local(RpFnLog),
    /// to track a queue or able to return
    InProgressSaved(i64, Instant),
    /// if the fn exec progress not logged, than on master change the queue will lost
    InProgressUnSaved(Uuid, Instant),
    /// host id for future use
    RemoteSaved(i32, i64),
    RemoteUnSaved(i32, Uuid),
}
