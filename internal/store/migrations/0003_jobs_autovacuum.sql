-- Vacuum jobs after 2% of its rows are dead instead of PostgreSQL's default
-- 20%. Every claim and completion leaves a dead row version, and none of them
-- are HOT updates (status is indexed), so dead rows pile up fast; claims got
-- slower as they did (BENCHMARKS.md, "One million jobs"). Only changes a
-- storage parameter: no rewrite, no lock beyond a brief one.
-- Autovacuum still wakes at most once per autovacuum_naptime (server-wide,
-- default 1 min); docs/operations.md recommends 10s.
ALTER TABLE jobs SET (autovacuum_vacuum_scale_factor = 0.02);
