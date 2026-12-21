// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [ceilings] What an instance's functions may take at most, set by the embedder (YT global 2.19):
//! one rppd per database, so per tenant. Kept outside the tenant's database - in `RppdConfig`,
//! from the embedder's own configuration - so the developer, who writes `rppd_function`, cannot
//! raise them. Each `0` is no ceiling: a function's own settings, as before.
//!
//! - `rate_per_sec`, `max_parallel`: a function's own, capped where it is loaded; one that sets
//!   none (0, no shaping) gets the ceiling. `burst`: a function's own, capped (at least 1).
//! - `timeout_ms`, `memory_mb`: a sandbox call's (Monty), below `RPPD_MONTY_TIMEOUT_MS` and
//!   `RPPD_MONTY_MEMORY_MB`, never above them.
//! - `calls_a_day`: the instance's calls a UTC day, its functions together; past it a call
//!   fails without running (RPPD-E197) until the next day - not retried, and its breaker and
//!   shaper do not count it.

/// The ceilings of one instance's functions; `0` none
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Ceilings {
    /// a sandbox call's time, ms
    pub timeout_ms: u64,
    /// a sandbox call's memory, MB
    pub memory_mb: u64,
    /// a function's calls per second
    pub rate_per_sec: u32,
    /// a function's burst over its rate
    pub burst: u32,
    /// a function's calls at once
    pub max_parallel: u32,
    /// the instance's calls a UTC day, its functions together
    pub calls_a_day: u64,
}

/// `v` - a setting where `0` (or less) is none - under `ceiling`: the ceiling when `v` sets none
fn under(v: i32, ceiling: u32) -> i32 {
    let c = i32::try_from(ceiling).unwrap_or(i32::MAX);
    if ceiling == 0 {
        v
    } else if v <= 0 {
        c
    } else {
        v.min(c)
    }
}

impl Ceilings {
    /// A function row as loaded, its shaper's settings under the ceilings
    pub(crate) fn cap(&self, f: &mut crate::rd_fn::RpFn) {
        f.rate_per_sec = under(f.rate_per_sec, self.rate_per_sec);
        f.max_parallel = under(f.max_parallel, self.max_parallel);
        if self.burst > 0 {
            f.burst = f.burst.clamp(1, i32::try_from(self.burst).unwrap_or(i32::MAX));
        }
        // the floor never above the ceiling it climbs to
        if self.max_parallel > 0 {
            f.min_parallel = f.min_parallel.min(f.max_parallel);
        }
    }

    /// A limit of the environment's (`RPPD_MONTY_*`) under its ceiling: the lower of the two
    #[cfg_attr(not(feature = "monty"), allow(dead_code))] // [monty] the sandbox's limits
    pub(crate) fn below(limit: u64, ceiling: u64) -> u64 {
        if ceiling == 0 { limit } else { limit.min(ceiling) }
    }
}

/// [ceilings] The calls of one UTC day: the day's number and its count
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct DayCount {
    day: i64,
    n: u64,
}

impl DayCount {
    /// One call of `today` taken, when `today`'s calls are short of `cap` (`0`: never full);
    /// `false`: full. A new day starts at none. Checked and taken at once: two calls at the same
    /// moment cannot both take the last one.
    pub(crate) fn take(&mut self, today: i64, cap: u64) -> bool {
        if self.day != today {
            *self = DayCount { day: today, n: 0 };
        }
        if cap > 0 && self.n >= cap {
            return false;
        }
        self.n += 1;
        true
    }

    /// A call taken on `day` that did not run after all - put back to wait, or no context for
    /// it: given back, unless the day has turned since
    pub(crate) fn give_back(&mut self, day: i64) {
        if self.day == day {
            self.n = self.n.saturating_sub(1);
        }
    }
}

/// today's number, UTC: days since 1970-01-01
pub(crate) fn today() -> i64 {
    chrono::Utc::now().timestamp().div_euclid(86_400)
}

#[cfg(test)]
#[path = "ceilings_test.rs"]
mod tests;
