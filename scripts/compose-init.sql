-- Run once by the postgres image on first start (see compose.yaml).
-- Mirrors scripts/dev-db.sh. Local throwaway credentials only.
CREATE ROLE relayq_dev LOGIN PASSWORD 'relayq_local_only' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE relayq_dev OWNER relayq_dev;
CREATE DATABASE relayq_dev_unmarked OWNER relayq_dev;
COMMENT ON DATABASE relayq_dev IS 'relayq:disposable';
\connect relayq_dev_unmarked relayq_dev
CREATE TABLE relayq_sentinel(note text NOT NULL);
INSERT INTO relayq_sentinel VALUES ('must survive refused resets');
