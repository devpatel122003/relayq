package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/lib/pq"
)

// DisposableMarker must be the database comment before RelayQ will drop or
// recreate anything:  COMMENT ON DATABASE <db> IS 'relayq:disposable';
const DisposableMarker = "relayq:disposable"

// ErrNotDisposable is returned when a destructive operation is refused.
var ErrNotDisposable = errors.New("refusing destructive operation")

// ErrForeignObjects is returned when a reset would also drop objects that
// RelayQ did not create.
var ErrForeignObjects = errors.New("refusing to drop objects RelayQ did not create")

var resettable = regexp.MustCompile(`^relayq_(demo|bench|test)(_[0-9a-z]{1,40})?$`)

// Resettable reports whether a schema name is one RelayQ may drop. The
// production default "relayq" and "public" never match.
func Resettable(schema string) bool { return resettable.MatchString(schema) }

// OptedIn reports whether the caller set the explicit opt-in variable.
// DISPOSABLE=yes is accepted for compatibility with the original demo.sh.
func OptedIn() bool {
	return os.Getenv("RELAYQ_DISPOSABLE") == "yes" || os.Getenv("DISPOSABLE") == "yes"
}

// CheckDisposable runs read-only queries only. It passes when all hold:
// the caller opted in, the database carries DisposableMarker as its comment,
// and the connected role is not a superuser (scoped credentials).
func CheckDisposable(ctx context.Context, db *sql.DB, optIn bool) error {
	if !optIn {
		return fmt.Errorf("%w: set RELAYQ_DISPOSABLE=yes to confirm this database may be wiped", ErrNotDisposable)
	}
	var dbname string
	var comment sql.NullString
	var super bool
	err := db.QueryRowContext(ctx, `select current_database(),
 shobj_description((select oid from pg_database where datname=current_database()),'pg_database'),
 (select rolsuper from pg_roles where rolname=current_user)`).Scan(&dbname, &comment, &super)
	if err != nil {
		return err
	}
	if comment.String != DisposableMarker {
		return fmt.Errorf("%w: database %q is not marked disposable (want COMMENT ON DATABASE %s IS '%s')", ErrNotDisposable, dbname, dbname, DisposableMarker)
	}
	if super {
		return fmt.Errorf("%w: connected as a superuser; use the scoped role from scripts/dev-db.sh", ErrNotDisposable)
	}
	return nil
}

// ResetSchema drops and recreates the store's schema, then migrates it.
func (s *Store) ResetSchema(ctx context.Context, optIn bool) error {
	if err := s.DropSchema(ctx, optIn); err != nil {
		return err
	}
	_, err := s.Migrate(ctx, 0)
	return err
}

// DropSchema drops the store's schema if every safety check passes.
func (s *Store) DropSchema(ctx context.Context, optIn bool) error {
	if !Resettable(s.Schema) {
		return fmt.Errorf("%w: schema %q is not a relayq_demo/relayq_bench/relayq_test schema", ErrNotDisposable, s.Schema)
	}
	if err := CheckDisposable(ctx, s.DB, optIn); err != nil {
		return err
	}
	// Drop only what RelayQ's migrations create, then the schema with
	// RESTRICT. If anyone else put an object in the schema, or built
	// something elsewhere on top of these tables (a view in another schema,
	// for example), PostgreSQL refuses and the transaction rolls back, so
	// nothing is dropped.
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := func(name string) string { return s.Schema + "." + name }
	tables := []string{"schema_migrations", "workers", "schedules", "job_events", "job_attempts", "history", "receipts", "jobs"}
	for i, t := range tables {
		tables[i] = q(t)
	}
	for _, stmt := range []string{
		`drop table if exists ` + strings.Join(tables, ", ") + ` restrict`,
		`drop function if exists ` + q("log_state()") + ` restrict`,
		`drop schema if exists ` + s.Schema + ` restrict`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			var pe *pq.Error
			if errors.As(err, &pe) && pe.Code == "2BP01" {
				return fmt.Errorf("%w: schema %s holds or is used by objects RelayQ did not create; nothing was dropped (%s)", ErrForeignObjects, s.Schema, pe.Message)
			}
			return err
		}
	}
	return tx.Commit()
}

// RunSchema returns a fresh schema name such as relayq_bench_3fa1c2d4e5f6.
func RunSchema(kind string) string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return "relayq_" + kind + "_" + hex.EncodeToString(b)
}
