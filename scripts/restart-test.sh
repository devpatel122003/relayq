#!/bin/sh
# Full-profile check: restart PostgreSQL (immediate mode, like a crash) while
# workers are busy, then verify every job finished with exactly one receipt.
set -eu
cd "$(dirname "$0")/.."
# Stop the cluster afterwards only if this script started it.
if sh scripts/local-pg.sh status; then was_running=1; else was_running=0; fi
sh scripts/local-pg.sh start
[ "$was_running" = 1 ] || trap 'sh scripts/local-pg.sh stop >/dev/null 2>&1 || true' EXIT
eval "$(sh scripts/local-pg.sh env)"
export RELAYQ_DISPOSABLE=yes RELAYQ_REQUIRE_DB=1 RELAYQ_RESTART_CMD="sh $(pwd)/scripts/local-pg.sh restart"
go test -count=1 -timeout 5m -run TestSurvivesDatabaseRestart -v ./internal/worker/
