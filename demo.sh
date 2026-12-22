# RelayQ crash demo: a worker writes a receipt, dies before acknowledging,
# and a second worker finishes the job. Expect 2 attempts and 1 receipt.
#
#   RELAYQ_DATABASE_URL=... DISPOSABLE=yes sh demo.sh
#
# Runs in its own schema (RELAYQ_SCHEMA, default relayq_demo), which it drops
# and recreates, and only on a database commented 'relayq:disposable'.
set -eu
if [ "${DISPOSABLE:-}" != yes ] && [ "${RELAYQ_DISPOSABLE:-}" != yes ]; then
  echo "use a fresh disposable database and set DISPOSABLE=yes" >&2
  exit 1
fi
: "${RELAYQ_DATABASE_URL:?set RELAYQ_DATABASE_URL (scripts/dev-db.sh prints it)}"
export RELAYQ_SCHEMA="${RELAYQ_SCHEMA:-relayq_demo}"
export RELAYQ_LOG="${RELAYQ_LOG:-warn}"
LEASE="${DEMO_LEASE:-2s}"

go build -o relay .
./relay demo-reset
id=$(./relay seed --key "order-$(date +%s)" | sed -E 's/.*"id":([0-9]+).*/\1/')
echo "== enqueued job $id; worker 1 will exit right after writing the receipt"
CRASH=after ./relay worker --lease "$LEASE" --concurrency 1 || test $? = 42
echo "== worker 1 is gone; its lease ($LEASE) must expire before anyone else can take the job"
./relay drain --lease "$LEASE"
echo "== timeline"
./relay timeline "$id"
./relay reconcile
