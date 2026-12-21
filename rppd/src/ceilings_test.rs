// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
use super::*;
use crate::rd_fn::RpFn;

fn row(max_parallel: i32, min_parallel: i32, rate_per_sec: i32, burst: i32) -> RpFn {
    RpFn { id: 9, code: String::new(), checksum: String::new(), schema_table: "public.t".into(), topic: String::new(),
        queue: true, cleanup_logs_min: 0, priority: 1, fn_logging: false, verbose_debug: false, secret_names: None,
        breaker_fails: 0, breaker_slow_ms: 0, breaker_open_sec: 30, breaker_open_max_sec: 900, max_attempts: 0,
        notify_q: None, dlq: None, max_parallel, min_parallel, target_ms: 0, rate_per_sec, burst,
        max_backlog: 0, test_level: None, test_timestamp: None, runtime: "CPython".into() }
}

#[test]
fn no_ceiling_keeps_the_function_s_own() {
    let mut f = row(0, 1, 0, 1);
    Ceilings::default().cap(&mut f);
    assert_eq!((f.max_parallel, f.min_parallel, f.rate_per_sec, f.burst), (0, 1, 0, 1), "no shaping, as before");
    let mut g = row(50, 5, 200, 40);
    Ceilings::default().cap(&mut g);
    assert_eq!((g.max_parallel, g.min_parallel, g.rate_per_sec, g.burst), (50, 5, 200, 40));
}

#[test]
fn a_ceiling_caps_a_setting_and_fills_one_set_to_none() {
    let c = Ceilings { rate_per_sec: 10, burst: 5, max_parallel: 4, ..Default::default() };
    let mut over = row(50, 8, 200, 40);
    c.cap(&mut over);
    assert_eq!((over.max_parallel, over.min_parallel, over.rate_per_sec, over.burst), (4, 4, 10, 5), "the floor under the ceiling too");
    let mut none = row(0, 1, 0, 1);
    c.cap(&mut none);
    assert_eq!((none.max_parallel, none.rate_per_sec, none.burst), (4, 10, 1), "none set: the ceiling, so it is shaped");
    let mut under = row(2, 1, 3, 2);
    c.cap(&mut under);
    assert_eq!((under.max_parallel, under.min_parallel, under.rate_per_sec, under.burst), (2, 1, 3, 2), "under it: its own");
    let mut negative = row(-1, 0, -5, 0);
    c.cap(&mut negative);
    assert_eq!((negative.max_parallel, negative.rate_per_sec, negative.burst), (4, 10, 1));
}

#[test]
fn a_ceiling_too_large_for_a_column_is_the_column_s_largest() {
    let c = Ceilings { rate_per_sec: u32::MAX, burst: u32::MAX, max_parallel: u32::MAX, ..Default::default() };
    let mut f = row(0, 1, 0, 1);
    c.cap(&mut f);
    assert_eq!((f.max_parallel, f.rate_per_sec, f.burst), (i32::MAX, i32::MAX, 1));
}

#[test]
fn an_environment_limit_is_never_raised() {
    assert_eq!(Ceilings::below(30_000, 0), 30_000, "no ceiling");
    assert_eq!(Ceilings::below(30_000, 2_000), 2_000);
    assert_eq!(Ceilings::below(1_000, 2_000), 1_000, "the environment's is lower");
}

#[test]
fn the_day_s_calls_fill_and_a_new_day_starts_at_none() {
    let mut d = DayCount::default();
    assert!(d.take(100, 2));
    assert!(d.take(100, 2), "two of two");
    assert!(!d.take(100, 2), "full: not taken");
    assert!(!d.take(100, 2), "still full: a refusal takes nothing");
    d.give_back(100);
    assert!(d.take(100, 2), "one given back: taken again");
    assert!(d.take(100, 0), "no ceiling: never full");
    assert!(d.take(101, 2), "the next day: none yet");
    d.give_back(100);
    assert!(d.take(101, 2), "a call of the day before given back: today's count kept");
    assert!(!d.take(101, 2), "two of two today");
    let mut z = DayCount::default();
    z.give_back(0);
    assert!(z.take(0, 1) && !z.take(0, 1), "never below none");
}

#[test]
fn today_is_the_utc_day_number() {
    let t = today();
    assert!(t > 20_000 && t < 100_000, "{t}");
}
