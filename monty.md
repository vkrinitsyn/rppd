# Monty: a sandboxed runtime for rppd functions

Design notes, 2026-11-29. Built (2026-11-30, 2026-12-01): everything below but what "Open"
lists - see [Built](#built). Open work is in [TODO.md](TODO.md).

## Goal

Scripting in a safe environment: an rppd function that runs with no reach into the host
beyond what rppd hands it. The sandbox has to reach the same services a CPython function
reaches today: `DB`, `CH`, `ETCD`, `DF` (and `SECRET`).

[Monty](https://github.com/pydantic/monty) is pydantic's Python interpreter written in Rust:
a Python 3.14 subset, built to run untrusted code in-process.

## Monty, as checked on 2026-11-29

- Crate `monty` 1.7.0 (first released 2025-12), licence MIT AND Python-2.0.1; the docs are at
  <https://pydantic.dev/docs/monty/>.
- Language: most of Python - `async`/`await`, generators, decorators, `match`, `with`, simple
  classes, a restricted `@dataclass`. Missing: user-defined exception classes, metaclasses,
  `del`, `async with`/`async for`, exception groups.
- Standard library: part of it - `json`, `re`, `datetime`, `decimal`, `hashlib`, `csv`,
  `asyncio`, `collections` and more, each partly. Missing: `enum`, `contextlib`, `logging`,
  `uuid`, `traceback`, `inspect`, `urllib`, `struct`; `socket`, `subprocess`, `threading`,
  `ctypes` by design.
- No pip packages: no `sys.path`, no site-packages.
- The host reaches in only through what it passes: host functions, and host objects whose
  methods arrive in Rust as a `FunctionCall` carrying the object's id.
- Limits per call: memory, time per run and per host round trip, recursion depth, sleep, the
  number of host calls.
- Snapshots: a run paused at a host call is saved to a few KB and resumed in another process.
- `monty-pool` runs the interpreter in separate `monty-runtime` worker processes; the in-process
  crate is `monty`. Startup: under 1 ms per sandbox from a warm pool (pydantic's own benchmark).

### Unsafe code

The workspace denies `unsafe_code`; files that use it say so with `expect(unsafe_code)`:

| Crate | Unsafe |
|---|---|
| `monty` (the interpreter) | 46 blocks, nearly all in its heap (`heap/mod.rs` 24, `heap/stable_heap.rs` 17) |
| `monty-alloc` (allocator, installed only by the `monty-runtime` binary) | 9 |
| `monty-types`, `monty-pool`, `monty-runtime`, `monty-fs`, `monty-proto` | none |

CI runs Miri on the tests and fuzzes the parser. Python code cannot call unsafe code; the risk
is a memory bug in the heap that crafted Python triggers. With `monty-pool`, such a bug stays in
a worker process, and the host links only crates with no unsafe code of their own - so an
embedder with a no-unsafe claim (YT Cluster's `ytserv`) keeps it.

## CPython (pyo3) and Monty side by side

| | CPython via pyo3 (now) | Monty |
|---|---|---|
| Language | full CPython, the host's version | Python 3.14 subset |
| pip packages, full stdlib | yes | no |
| Sandbox | none: a function runs as the rppd process | no files, network or environment |
| Limits per call | none (the breaker and shaper count failures and calls) | memory, time, recursion, host calls |
| Concurrency | one interpreter, calls queue on the GIL | sessions independent, no lock |
| Pause and resume elsewhere | no | snapshots |
| Build | libpython and pyo3 (held at 0.29 for Python 3.8 builds) | pure Rust |
| `test(level)` | `TEST_RUNNER` in Python (`ast`, `inspect`, `traceback`, `io`) | to rewrite in Rust |

Monty does not replace CPython: today's functions use psycopg2, etcd3, clickhouse_connect and
ballista, which Monty cannot load. It runs beside it.

## The runtime per function

- A column `rppd_function.runtime`: `CPython` or `RustSandbox`, default `CPython`, so existing
  rows run as before. A backward-compatible addition: a minor version of rppd.
- The column decides, not the function's source: if the source chose, an author could write
  `CPython` and leave the sandbox. A marker in the source (`# rppd: RustSandbox`) may only ask
  for the sandbox; a disagreement holds the row back, with the reason in `error`.
- A column GRANT (`GRANT UPDATE (runtime) ON rppd_function`) keeps `CPython` to a trusted role.
- A row asking for a runtime the build lacks is held back the same way (`error`), as an unmet
  `min_schema_version` is today. Built: such a row is not loaded; RPPD-E175 (not built in) or
  RPPD-E176 (no such runtime) goes to `error`, and only that reason of rppd's is cleared once the
  row loads. Until the master is chosen by runtime (below), hosts of different builds would each
  write their own view of it.
- The master is chosen among hosts that have the runtimes the rows ask for (the host table
  records each host's runtimes).

## The same services: one Rust API for both runtimes

The objects are written once in Rust: Monty gets them as host objects, CPython as pyo3 classes
(as `SECRET` is today). A function that uses only them runs on either runtime unchanged. On
CPython, `DB`, `ETCD`, `CH` stay the real libraries by default.

| Name | Mimics | Rust behind it in rppd | Cost |
|---|---|---|---|
| `SECRET` | `get`, `get_bytes`, `check`, `names` | already Rust (`SecretOpener`, `SecretChecker`) | ~1 day |
| `DB` | psycopg2's common part: `cursor()`, `execute(sql, params)` with `%s`, `fetchone/fetchall/fetchmany`, `rowcount`, `commit/rollback` | bb8-postgres / sqlx | ~3 days |
| `ETCD` | etcd3's common part: `get`, `put`, `delete`, `get_prefix`, leases | etcds | ~2 days |
| `CH` | clickhouse_connect's `command`, `insert`, `query` (rows) | a small HTTP client on `ch_url` | ~2-3 days |
| `DF` | its own API: SQL in, rows out (below) | an Arrow Flight SQL client on `df_url` | ~2-3 days |

Each object is a policy: the sandbox calls only the methods given, with arguments Rust checks
(`ETCD` limited to key prefixes, `DB` to the function's database and role).

Stays CPython-only: psycopg2 beyond that part (`extras`, `RealDictCursor`, `copy_expert`,
server-side cursors), etcd3's `watch` (Monty has no `async for`), clickhouse_connect's pandas
and arrow results, ballista's DataFrame API.

### DF

Today's `DF` is ballista's `BallistaSessionContext`: DataFusion planning on the client, so a Rust
client with that API links all of DataFusion and arrow. The small route, decided: Arrow Flight
SQL to the Ballista scheduler, with an API of its own.

- The scheduler serves it when built with `--features flight-sql` and run with `--flight-sql`,
  on its gRPC port (50050) - <https://datafusion.apache.org/ballista/user-guide/flightsql.html>.
- Its limits: plain gRPC (TLS only from a proxy in front); the stock scheduler accepts every
  handshake (a login needs a Rust `Authenticator` in a scheduler build of one's own); no
  parameter binding; SELECT and some DDL, no writes; no cancel.
- Rule, decided: a login, or the scheduler on localhost only. For now localhost only: `DF` takes
  a loopback `df_url` without a login and refuses any other until a login exists. Ballista's
  executors use the same port, so a localhost scheduler means its executors on that host too.

## Built

| Part | Where | Feature |
|---|---|---|
| The engine split: the context pool holds an `Engine`, CPython is one | `engine.rs`, `py.rs` | `python` (default; `datafusion` takes it; `lib-embedded` no longer, since 0.3.0) |
| `rppd_function.runtime`, rows held back (RPPD-E175, E176 in `error`, the master's to write) | `engine.rs`, `rd_config.rs`, `rppd.yaml` | - |
| `RPPD_RUNTIME` in the code's environment | `py.rs`, `monty_rt.rs` | - |
| The sandbox: Monty in `monty-pool` workers, its limits, its OS calls refused | `monty_rt.rs` | `monty` |
| `SECRET` - one policy for both runtimes | `secret.rs` | - |
| `DB`, `ETCD`, `CH` for the sandbox | `monty_svc.rs` | `monty` |
| `DF` for the sandbox: Flight SQL, this host only (RPPD-E191) | `monty_df.rs` | `monty-df` |
| `test(level)` in the sandbox | `monty_rt.rs` | `monty` |
| The master: a node that lacks a runtime its functions need leaves the role to a live peer that has it (RPPD-E190); `rppd_config.runtimes` | `rd_monitor.rs`, `rd_config.rs`, `engine.rs` | standalone (not `lib-embedded`) |
| The embedder's ceilings over each function's settings and the sandbox's limits; the calls of a day (RPPD-E197) | `ceilings.rs`, `rd_config.rs`, `monty_rt.rs` | - |
| `ETCD` held to the instance's key prefixes (RPPD-E198) | `monty_svc.rs` | `monty` |
| `JWT.verify(token[, audience])`: EdDSA against the embedder's issuers (RPPD-E199 to E208) | `jwt.rs`, `monty_svc.rs` | `monty` |

### The sandbox at run time

- The worker: the stock `monty` binary of crates.io `monty-runtime` 1.7.0 (MIT; its interpreter
  MIT AND Python-2.0.1), at `RPPD_MONTY_WORKER` (default `monty` on PATH). rppd links only
  `monty-pool` and `monty-types` (no unsafe code of their own), at exactly 1.7.0: a bytes value is
  read through monty-types' unstable access.
- Limits, from the environment, each lowered - never raised - by the embedder's
  `RppdConfig::ceilings` (`timeout_ms`, `memory_mb`; ceilings.rs):
  `RPPD_MONTY_TIMEOUT_MS` (30000) a call's time - the sandbox's own running, and all its host
  calls (DB, ETCD, CH, DF) together within one deadline of that length; a DB statement stopped by
  the server just short of it (`statement_timeout`) and cancelled by its backend past it
  (RPPD-E192). A DF query cut short runs on at the scheduler: Flight SQL has no cancel; `RPPD_MONTY_MEMORY_MB` (256) the worker's memory;
  `RPPD_MONTY_WORKERS` (4); `RPPD_MONTY_SUSPENSIONS` (10000) the host calls of one call;
  `RPPD_MONTY_OUTPUT_KB` (1024) the `print()` kept, the rest cut; `RPPD_MONTY_RESULT_MB` (64) what
  a service result may bring into rppd's own memory - rows, a ClickHouse answer, DF's batches, a
  get_prefix (10000 keys at most) - counted with what its Python objects cost, past it
  MemoryError (RPPD-E193); one row of a result comes whole from PostgreSQL before it is counted.
  The pool kills a worker 5 s past the time limit whatever it runs; after a call's time, its
  cleanup (a statement's cancel, the rollback) takes at most 8 s more.
- The worker runs as rppd's own user, with its environment cleared: Monty's isolation is the
  boundary. For more, point `RPPD_MONTY_WORKER` at a wrapper that runs `monty` as another user,
  or under bubblewrap.
- A call: a session of its own, fed the code with what CPython hands a call (`TOPIC`, `TABLE`,
  `TRIG`, the key columns upper-cased, `VALUE`, `TRACE`) and the service objects; its `print()`
  is its output. `os.getenv` / `os.environ` give `RPPD_RUNTIME=RustSandbox` alone; any other OS
  call (a file, the network) is refused; an unknown name raises `NameError`.
- `test(level)`: rppd picks the definitions out of the code itself (the sandbox has no `ast`):
  top-level imports, defs, classes with their decorators, and literal constants; then
  `test(level=...)`, `test(level)` or `test()`, awaited when async.

### The services in the sandbox (`monty_svc.rs`)

- `DB`: psycopg2's common part on the node's database and role - `cursor()`, `commit()`,
  `rollback()`, `with DB:`; a cursor's `execute(sql, params)` with `%s` (quoted into the SQL as
  psycopg2 does), `fetchone`, `fetchall`, `fetchmany`, `rowcount`, `description`. A pool of the
  sandbox's own, never the node's: a call holds one connection from its first statement to its
  end - a commit keeps it, as psycopg2's - and gives it back reset (as DISCARD ALL, but its
  prepared statements; RESET ROLE too), so what a call SET is gone for the next. One transaction
  at a time: a statement that would end or begin one (COMMIT, ROLLBACK, BEGIN, SAVEPOINT ...), or
  leave a prepared statement on the connection (PREPARE, DEALLOCATE), is refused (RPPD-E194),
  read both with and without standard_conforming_strings, the encoding set back to UTF-8 before
  each statement. That check is a guard, not a boundary: a COMMIT it missed commits the
  function's own writes, as the same role - what DB.commit() would; what is not committed is rolled back when the call ends. Dates and times
  come as text (psycopg2 gives `datetime`).
- `ETCD`: etcd3's common part on the node's etcd - `get`, `get_prefix`, `put` (with a lease the
  call made, RPPD-E195), `delete`, `delete_prefix`, `lease(ttl)` with `id`, `refresh()`, `revoke()`.
- `CH`: clickhouse_connect's `command`, `query` (`result_rows`, `column_names`), `insert` (its
  table and column names letters, digits and `_` only, RPPD-E196), over HTTP to `ch_url` (http://
  only).
- `DF`: `DF.sql(query)` -> `result_rows`, `column_names`, by Arrow Flight SQL to the scheduler
  (`--features flight-sql`, run `--flight-sql`); a `df_url` not on this host is refused.

## Where the work lands (the plan, 2026-11-29)

Nearly all in rppd:

- the engine split: pyo3 behind a `python` feature, Monty behind `monty`; cron, breaker, shaper
  and cadence free of Python types
- the `runtime` column (`ensure_schema`) and the held-back path (`error`)
- `SECRET`, `DB`, `ETCD`, `CH`, `DF` as above
- `test(level)` for Monty
- the master choice by runtime
- the `monty-pool` workers: start, limits, the path to `monty-runtime`

An embedder (YT Cluster's `ytserv`) only wires it: a cargo feature, its config rows for the
limits, its features list, and the `monty-runtime` binary in its packages.

Estimate: 2-3 weeks in all, most of it in rppd.

## Open

- `ETCD` limited to key prefixes: the embedder's `RppdConfig::etcd_prefixes`, for the sandbox only -
  CPython's etcd3 reaches every key. A function's queues are its database's already (`db_tag`).
- `JWT` for CPython: not given (PyJWT does it there).
- Embedded in YT Cluster (`lib-embedded`), the master is ytserv's choice: choosing it by the
  runtimes a node has is YT Cluster's work (`rppd_config.runtimes` is written by standalone nodes).
- The `monty` worker in the packages that turn the feature on (ytserv-all), with its licences'
  notices (MIT; MIT AND Python-2.0.1).
- `DF` with a login, for a scheduler on another host.

## Decided

2026-11-29: the sandbox runs beside CPython, chosen per function in the table; the same services
are the goal; `DF` by Flight SQL with its own API; `DF` localhost only for now.

2026-11-30:
- The column decides the runtime: `rppd_function.runtime`, `CPython` (default) or `RustSandbox`.
  Inside either runtime the code sees `RPPD_RUNTIME` (`CPython` or `RustSandbox`) in its
  environment, so one source can branch on where it runs - it informs, it does not gate.
- One Rust API for both runtimes: `SECRET`, `DB`, `ETCD`, `CH` (and `DF`) written once in Rust,
  Monty host objects and pyo3 classes; on CPython the real libraries stay the default.
- Untrusted code runs in `monty-pool` worker processes (the `monty-runtime` binary), with limits;
  the embedding process keeps its no-unsafe claim.
- The runtime names: `CPython` and `RustSandbox`.
