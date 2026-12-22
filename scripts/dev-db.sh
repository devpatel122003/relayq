#!/bin/sh
# Create a scoped role and two local databases for RelayQ:
#   <name>           marked disposable (COMMENT 'relayq:disposable'); tests,
#                    demo and bench may drop schemas here
#   <name>_unmarked  NOT marked; holds a sentinel row so tests can prove that
#                    destructive commands refuse to touch it
# The role is not a superuser and cannot create databases or roles.
#
# Usage (local only; ADMIN_URL is a superuser URL for your throwaway server):
#   ADMIN_URL=postgres://postgres:localdemo@127.0.0.1:55432/postgres sh scripts/dev-db.sh
set -eu
: "${ADMIN_URL:?set ADMIN_URL to a superuser URL of a local throwaway PostgreSQL}"
name=${1:-relayq_dev}
role=${RELAYQ_DEV_ROLE:-relayq_dev}
pw=${RELAYQ_DEV_PASSWORD:-relayq_local_only}
case "$name$role" in *[!a-z0-9_]*) echo "names must be lowercase letters, digits, underscore" >&2; exit 2;; esac

psql "$ADMIN_URL" -v ON_ERROR_STOP=1 -q <<SQL
select format('create role %I login password %L nosuperuser nocreatedb nocreaterole', '$role', '$pw')
 where not exists (select from pg_roles where rolname = '$role') \gexec
select format('create database %I owner %I', '$name', '$role')
 where not exists (select from pg_database where datname = '$name') \gexec
select format('create database %I owner %I', '${name}_unmarked', '$role')
 where not exists (select from pg_database where datname = '${name}_unmarked') \gexec
comment on database $name is 'relayq:disposable';
comment on database ${name}_unmarked is null;
SQL

base=$(printf '%s' "$ADMIN_URL" | sed -E 's#^(postgres(ql)?://)[^@]*@([^/]*)/.*#\1'"$role:$pw"'@\3#')
psql "$base/${name}_unmarked?sslmode=disable" -v ON_ERROR_STOP=1 -q <<SQL
create table if not exists relayq_sentinel(note text not null);
insert into relayq_sentinel select 'must survive refused resets' where not exists (select from relayq_sentinel);
SQL

echo "export RELAYQ_DATABASE_URL='$base/$name?sslmode=disable'"
echo "export RELAYQ_TEST_DATABASE_URL='$base/$name?sslmode=disable'"
echo "export RELAYQ_UNMARKED_DATABASE_URL='$base/${name}_unmarked?sslmode=disable'"
