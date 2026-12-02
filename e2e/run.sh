#!/usr/bin/env bash
# Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
#
# rppd end to end: a PostgreSQL of its own with the C extension (rppd-pg-c) and its tables, and
# rppd nodes beside it, as README "Usage" sets them up: a write fires the trigger, the trigger
# calls rppd, rppd runs the function - on CPython and on the Monty sandbox - and what the
# function writes lands. GitHub Actions runs it (.github/workflows/e2e.yml) with rppd built for
# line coverage. By hand: `make -C rppd-pg-c PG_CONFIG=...`, `cargo build -p rppd --features
# monty`, the monty worker (cargo install monty-runtime@1.7.0) at RPPD_MONTY_WORKER, psycopg2 for
# python3, then PG_BIN=/usr/lib/postgresql/16/bin e2e/run.sh.
#
# ## What is asserted
#
# R1 rppd starts on the database and takes the master role (rppd_config)
# R2 an INSERT fires the trigger and the CPython function runs: its row lands, with the row's id,
#    the trigger's kind and its runtime; an UPDATE fires it again
# R3 a function on the sandbox (runtime RustSandbox) runs on an INSERT, its runtime said
# R4 a cron job (rppd_cron) updates its row on schedule, which fires the function; the job's
#    started_at and finished_at written, no error
# R5 a second node joins; the master stops: the second takes the master role, and a write is
#    run through it
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
BIN="${RPPD_BIN:-$ROOT/target/debug/rppd}"
PG_BIN="${PG_BIN:-$(pg_config --bindir)}"
SO="${RPPD_EXT_SO:-$ROOT/rppd-pg-c/rppd.so}"
WORK="${E2E_WORK:-$(mktemp -d /tmp/rppd-e2e.XXXXXX)}"
SOCK=/tmp/rppd-e2e-sock
PORT=5498
DB=rppd_e2e
# rppd takes a database url by its scheme, postgresql:// (arg_config.rs): postgres:// it would read
# as the host:port to bind
URL="postgresql://postgres@127.0.0.1:$PORT/$DB"
NODE_A=127.0.0.1:18881
NODE_B=127.0.0.1:18882
export PYTHONPATH="$HERE/py${PYTHONPATH:+:$PYTHONPATH}"
mkdir -p "$WORK" "$SOCK"

PASS=0; FAIL=0
ok() { PASS=$((PASS + 1)); echo "  ok   $*"; }
bad() { FAIL=$((FAIL + 1)); echo "  FAIL $*"; }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: expected [$2], got [$3]"; fi; }
summary() { echo "== e2e: $PASS passed, $FAIL failed"; [ "$FAIL" = 0 ]; exit $?; }
PA=""; PB=""
stop_pid() { # SIGTERM, a clean exit - an instrumented binary writes its counts then
	[ -n "$1" ] || return 0
	kill -TERM "$1" 2>/dev/null || return 0
	for _ in $(seq 1 150); do kill -0 "$1" 2>/dev/null || return 0; sleep 0.1; done
	kill -KILL "$1" 2>/dev/null
}
finish() {
	stop_pid "$PA"; stop_pid "$PB"
	"$PG_BIN/pg_ctl" -D "$WORK/pg" -m fast stop >/dev/null 2>&1
	if [ "$FAIL" -gt 0 ]; then for f in "$WORK"/*.log; do [ -f "$f" ] && { echo "-- $f (tail)"; tail -30 "$f"; }; done; fi
}
trap finish EXIT
q() { "$PG_BIN/psql" -h 127.0.0.1 -p "$PORT" -U postgres -d "$DB" -qAt -c "$1" 2>&1; }
until_eq() { # until_eq <seconds> <want> <sql>: the query's answer once it is <want>, or at the end
	local t="$1" want="$2" sql="$3" got="" i
	for ((i = 0; i < t * 2; i++)); do got="$(q "$sql")"; [ "$got" = "$want" ] && break; sleep 0.5; done
	echo "$got"
}

# the version from the manifest: rppd takes no --version (an argument it does not know starts the
# server, which then waits for its database)
echo "== rppd e2e: rppd $(sed -n 's/^version = "\(.*\)"/\1/p' "$ROOT/rppd/Cargo.toml" | head -1), work in $WORK"

# ── the database ────────────────────────────────────────────────────────────
"$PG_BIN/initdb" -A trust -U postgres -E UTF8 --no-locale -D "$WORK/pg" >"$WORK/initdb.log" 2>&1 || { bad "initdb"; summary; }
cat >> "$WORK/pg/postgresql.auto.conf" <<EOF
port = $PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$SOCK'
fsync = off
EOF
"$PG_BIN/pg_ctl" -w -t 60 -D "$WORK/pg" -l "$WORK/pg.log" start >/dev/null || { bad "PostgreSQL did not start"; summary; }
"$PG_BIN/psql" -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -qAt -c "create database $DB" >/dev/null
# the extension's functions and its tables, as CREATE EXTENSION would make them, bound to the
# library built here; its script's last line includes pg_setup.sql (\ir), which a script read from
# stdin cannot resolve: left out, pg_setup.sql applied next, as that line would
for f in "$ROOT/rppd-pg-c/rppd--"*.sql "$ROOT/rppd-pg-c/pg_setup.sql"; do
	sed -e "s|MODULE_PATHNAME|$SO|g" -e 's|@extschema@|public|g' -e '/^\\ir pg_setup\.sql$/d' "$f" \
		| "$PG_BIN/psql" -h 127.0.0.1 -p "$PORT" -U postgres -d "$DB" -qAt -v ON_ERROR_STOP=1 >>"$WORK/ext.log" 2>&1 \
		|| { bad "$(basename "$f") did not apply: $(tail -2 "$WORK/ext.log")"; summary; }
done
q "create table src (id serial primary key, input text, touched text);
   create table src_m (id serial primary key, input text);
   create table sink (id serial primary key, src text, src_id int, trig int, runtime text);" >/dev/null

# ── R1 the first node ───────────────────────────────────────────────────────
"$BIN" public "$URL" "$NODE_A" --name=a >"$WORK/rppd-a.log" 2>&1 &
PA=$!
check "R1 rppd a took the master role" "a" "$(until_eq 60 a "select host_name from rppd_config where master")"
# rppd brings the tables up to rppd.yaml at its start: rppd_function's runtime column among them
check "R1 rppd_function has its runtime column" "1" "$(until_eq 30 1 "select count(*) from information_schema.columns where table_name='rppd_function' and column_name='runtime'")"

# ── R2 CPython ──────────────────────────────────────────────────────────────
CODE="import os
cur = DB.cursor()
cur.execute(\"insert into sink (src, src_id, trig, runtime) values (%s, %s, %s, %s)\", (TABLE, ID, TRIG, os.environ.get('RPPD_RUNTIME', '')))
DB.commit()
"
code_sql() { printf '%s' "$1" | sed "s/'/''/g"; }
q "insert into rppd_function (code, checksum, schema_table, topic, verbose_debug, cleanup_logs_min)
   values ('$(code_sql "$CODE")', 'na', 'public.src', '.id', true, 100);
   create trigger src_event after insert or update or delete on src for each row execute procedure rppd_event();" >/dev/null
FN="$(q "select id from rppd_function where schema_table = 'public.src'")"
sleep 5   # rppd sees a change of rppd_function within seconds
check "R2 the function loaded, no error" "" "$(q "select coalesce(error, '') from rppd_function where id = $FN" 2>/dev/null | grep -v 'column .* does not exist')"
q "insert into src (input) values ('one')" >/dev/null
check "R2 an INSERT ran the CPython function: its row landed" "1|1|CPython" \
	"$(until_eq 30 "1|1|CPython" "select src_id || '|' || trig || '|' || runtime from sink where src = 'public.src' and src_id = 1 and trig = 1")"
q "update src set input = 'one again' where id = 1" >/dev/null
check "R2 an UPDATE ran it again" "1" "$(until_eq 30 1 "select count(*) from sink where src = 'public.src' and src_id = 1 and trig = 0")"

# ── R3 the sandbox ──────────────────────────────────────────────────────────
if [ -n "${RPPD_MONTY_WORKER:-}" ]; then
	q "insert into rppd_function (code, checksum, schema_table, topic, verbose_debug, cleanup_logs_min, runtime)
	   values ('$(code_sql "$CODE")', 'na', 'public.src_m', '.id', true, 100, 'RustSandbox');
	   create trigger src_m_event after insert or update or delete on src_m for each row execute procedure rppd_event();" >/dev/null
	sleep 5
	q "insert into src_m (input) values ('sandboxed')" >/dev/null
	check "R3 an INSERT ran the sandbox function: its row landed" "1|1|RustSandbox" \
		"$(until_eq 30 "1|1|RustSandbox" "select src_id || '|' || trig || '|' || runtime from sink where src = 'public.src_m' and src_id = 1")"
else
	bad "R3 no monty worker: RPPD_MONTY_WORKER (cargo install monty-runtime@1.7.0)"
fi

# ── R4 cron ─────────────────────────────────────────────────────────────────
# a job updates the row of its function's table whose id is the job's own: row 1 for job 1
q "insert into rppd_cron (id, fn_id, cron, column_name, column_value) values (1, $FN, '* * * * *', 'touched', 'by cron')" >/dev/null
check "R4 the cron job updated its row on schedule" "by cron" "$(until_eq 90 "by cron" "select coalesce(touched, '') from src where id = 1")"
check "R4 ...which ran the function" "1" "$(until_eq 30 1 "select (count(*) >= 2)::int from sink where src = 'public.src' and src_id = 1 and trig = 0")"
check "R4 ...and the job says when it started and finished, no error" "true|true|" \
	"$(until_eq 30 "true|true|" "select (started_at is not null) || '|' || (finished_at is not null) || '|' || coalesce(error_msg, '') from rppd_cron where id = 1")"

# ── R5 two nodes, the master stops ──────────────────────────────────────────
"$BIN" public "$URL" "$NODE_B" --name=b >"$WORK/rppd-b.log" 2>&1 &
PB=$!
check "R5 rppd b joined (rppd_config)" "1" "$(until_eq 60 1 "select count(*) from rppd_config where host_name = 'b'")"
check "R5 ...and a stays the master" "a" "$(q "select host_name from rppd_config where master")"
stop_pid "$PA"; PA=""
check "R5 a stopped: b took the master role" "b" "$(until_eq 90 b "select host_name from rppd_config where master")"
q "insert into src (input) values ('two')" >/dev/null
check "R5 a write after the handover ran the function through b" "1" \
	"$(until_eq 30 1 "select count(*) from sink where src = 'public.src' and src_id = 2 and trig = 1")"
summary
