#!/bin/sh
# Throwaway PostgreSQL 16 cluster for tests, without Docker.
#   sh scripts/local-pg.sh start|stop|restart|status|env|destroy
# Data lives in $RELAYQ_PG_DIR (default /var/tmp/relayq-pg-local); port $RELAYQ_PG_PORT (55498).
set -eu
DIR=${RELAYQ_PG_DIR:-/var/tmp/relayq-pg-local}
PORT=${RELAYQ_PG_PORT:-55498}
BIN=${PG_BIN:-$(ls -d /usr/lib/postgresql/16/bin 2>/dev/null || dirname "$(command -v initdb)")}
run() { if [ "$(id -u)" = 0 ]; then su postgres -s /bin/sh -c "$*"; else sh -c "$*"; fi; }
ctl() { run "$BIN/pg_ctl -D $DIR/data -l $DIR/pg.log -w -t 30 -o '-p $PORT -k $DIR -c listen_addresses=127.0.0.1 -c autovacuum_naptime=10s' $*"; }
case "${1:-}" in
start)
  if [ ! -d "$DIR/data" ]; then
    mkdir -p "$DIR"
    [ "$(id -u)" = 0 ] && chown postgres "$DIR"
    run "$BIN/initdb -D $DIR/data -U postgres --auth=trust >$DIR/initdb.log"
  fi
  # Already running (for example from the README quick start): keep it.
  if ! run "$BIN/pg_ctl -D $DIR/data status" >/dev/null 2>&1; then ctl start >/dev/null; fi
  ADMIN_URL="postgres://postgres@127.0.0.1:$PORT/postgres?sslmode=disable" sh "$(dirname "$0")/dev-db.sh" relayq_dev > "$DIR/env.sh"
  echo "started on port $PORT; eval \"\$(sh scripts/local-pg.sh env)\"" ;;
stop) ctl stop -m fast ;;
status) run "$BIN/pg_ctl -D $DIR/data status" >/dev/null 2>&1 ;;
restart) ctl restart -m immediate >/dev/null ;;
env) cat "$DIR/env.sh" ;;
destroy) ctl stop -m fast >/dev/null 2>&1 || true; rm -rf "$DIR" ;;
*) echo "usage: $0 start|stop|restart|status|env|destroy" >&2; exit 2 ;;
esac
