// Package store holds every SQL statement RelayQ runs. Callers never build SQL.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq" // PostgreSQL driver and LISTEN support
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// Store is a connection pool bound to one PostgreSQL schema.
type Store struct {
	DB     *sql.DB
	Schema string

	prepare bool
	notify  bool
	nt      *notifier
	dsn     string
	stmts   sync.Map // query text -> *sql.Stmt
}

var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// ValidSchema reports whether name is a plain lowercase identifier.
func ValidSchema(name string) bool { return schemaName.MatchString(name) }

// Options configures Open.
type Options struct {
	Schema   string // default "relayq"
	MaxConns int    // default 12
	// AppName shows up in pg_stat_activity, which the benchmark samples.
	AppName string
	// NoPrepare sends hot-path statements unprepared (re-planned on every
	// call). Only the benchmark sets it, to measure the difference.
	NoPrepare bool
	// NoNotify stops Enqueue and EnqueueBatch from sending a NOTIFY that
	// wakes listening workers. Only the benchmark sets it, for the A/B.
	NoNotify bool
	// NotifyEvery is the shortest gap between two enqueue notifications for
	// the same queue from this process (default 5ms; negative sends one per
	// enqueue). See notifier.
	NotifyEvery time.Duration
}

// Open connects with search_path pinned to opts.Schema. It runs no DDL.
func Open(ctx context.Context, rawURL string, opts Options) (*Store, error) {
	if rawURL == "" {
		return nil, errors.New("no database URL: set RELAYQ_DATABASE_URL (DATABASE_URL is ignored on purpose)")
	}
	if opts.Schema == "" {
		opts.Schema = "relayq"
	}
	if !ValidSchema(opts.Schema) {
		return nil, fmt.Errorf("invalid schema name %q", opts.Schema)
	}
	if opts.MaxConns <= 0 {
		opts.MaxConns = 12
	}
	if opts.AppName == "" {
		opts.AppName = "relayq"
	}
	dsn, err := withParams(rawURL, map[string]string{
		"search_path":      opts.Schema,
		"application_name": opts.AppName,
		"connect_timeout":  "5",
	})
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(opts.MaxConns)
	db.SetMaxIdleConns(opts.MaxConns)
	db.SetConnMaxIdleTime(5 * time.Minute)
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connect: %w", err)
	}
	if opts.NotifyEvery == 0 {
		opts.NotifyEvery = 5 * time.Millisecond
	}
	s := &Store{DB: db, Schema: opts.Schema, prepare: !opts.NoPrepare, notify: !opts.NoNotify, dsn: dsn}
	s.nt = &notifier{every: opts.NotifyEvery, last: map[string]time.Time{}, pending: map[string]bool{}, send: s.sendNotify}
	return s, nil
}

// Listen opens one extra connection that LISTENs on the schema's channel.
// It calls wake(queue, false) when Enqueue adds a ready job, wake(queue, true)
// when EnqueueBatch adds several, and wake("", true) after the connection was
// re-established (notifications may have been missed). The notification is
// sent in the same transaction as the insert, so it arrives only after the
// jobs are visible. Call the returned function to stop.
func (s *Store) Listen(wake func(queue string, many bool)) (stop func(), err error) {
	l := pq.NewListener(s.dsn, 100*time.Millisecond, 5*time.Second, nil)
	if err := l.Listen(s.Schema); err != nil {
		l.Close()
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := range l.Notify {
			if n == nil {
				wake("", true)
				continue
			}
			q, many := strings.CutSuffix(n.Extra, " *")
			wake(q, many)
		}
	}()
	return func() { l.Close(); <-done }, nil
}

// stmt returns a prepared statement for a hot-path query. database/sql
// re-prepares it on each pooled connection as needed. Preparing skips the
// per-call planning and the Parse/Describe round trip; see BENCHMARKS.md.
func (s *Store) stmt(ctx context.Context, query string) *sql.Stmt {
	if !s.prepare {
		return nil
	}
	if v, ok := s.stmts.Load(query); ok {
		return v.(*sql.Stmt)
	}
	st, err := s.DB.PrepareContext(ctx, query)
	if err != nil {
		return nil // fall back to an unprepared call; the error resurfaces there
	}
	if v, loaded := s.stmts.LoadOrStore(query, st); loaded {
		st.Close()
		return v.(*sql.Stmt)
	}
	return st
}

func (s *Store) hotRow(ctx context.Context, query string, args ...any) *sql.Row {
	if st := s.stmt(ctx, query); st != nil {
		return st.QueryRowContext(ctx, args...)
	}
	return s.DB.QueryRowContext(ctx, query, args...)
}

func (s *Store) hotQuery(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if st := s.stmt(ctx, query); st != nil {
		return st.QueryContext(ctx, args...)
	}
	return s.DB.QueryContext(ctx, query, args...)
}

func (s *Store) hotExec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if st := s.stmt(ctx, query); st != nil {
		return st.ExecContext(ctx, args...)
	}
	return s.DB.ExecContext(ctx, query, args...)
}

func withParams(raw string, params map[string]string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return "", errors.New("database URL must be a postgres:// URL")
	}
	q := u.Query()
	for k, v := range params {
		if k == "connect_timeout" && q.Get(k) != "" {
			continue
		}
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// Close closes prepared statements and the pool.
func (s *Store) Close() error {
	s.stmts.Range(func(_, v any) bool { v.(*sql.Stmt).Close(); return true })
	return s.DB.Close()
}

type migration struct {
	version int
	name    string
	sql     string
}

func migrations() ([]migration, error) {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	var out []migration
	for _, e := range entries {
		v, err := strconv.Atoi(strings.SplitN(e.Name(), "_", 2)[0])
		if err != nil {
			return nil, fmt.Errorf("bad migration name %s", e.Name())
		}
		b, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, migration{v, e.Name(), string(b)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}

// LatestVersion is the highest embedded migration version.
func LatestVersion() int {
	m, err := migrations()
	if err != nil || len(m) == 0 {
		return 0
	}
	return m[len(m)-1].version
}

// Version returns the applied schema version, 0 if none.
func (s *Store) Version(ctx context.Context) (int, error) {
	var exists bool
	if err := s.DB.QueryRowContext(ctx, `select exists(select 1 from pg_tables where schemaname=$1 and tablename='schema_migrations')`, s.Schema).Scan(&exists); err != nil {
		return 0, err
	}
	if !exists {
		return 0, nil
	}
	var v int
	err := s.DB.QueryRowContext(ctx, `select coalesce(max(version),0) from schema_migrations`).Scan(&v)
	return v, err
}

// Migrate applies pending migrations up to target (0 means latest), each in its
// own transaction under an advisory lock so concurrent callers serialize.
// It creates the schema if needed and is safe on a database that already has
// the pre-migration tables, because 0001 uses IF NOT EXISTS.
func (s *Store) Migrate(ctx context.Context, target int) ([]string, error) {
	all, err := migrations()
	if err != nil {
		return nil, err
	}
	if target == 0 {
		target = all[len(all)-1].version
	}
	var applied []string
	for _, m := range all {
		if m.version > target {
			break
		}
		did, err := s.applyOne(ctx, m)
		if err != nil {
			return applied, fmt.Errorf("migration %s: %w", m.name, err)
		}
		if did {
			applied = append(applied, m.name)
		}
	}
	return applied, nil
}

func (s *Store) applyOne(ctx context.Context, m migration) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `select pg_advisory_xact_lock(hashtext('relayq-migrate:' || $1))`, s.Schema); err != nil {
		return false, err
	}
	stmts := []string{
		`create schema if not exists ` + s.Schema,
		`create table if not exists schema_migrations(version int primary key, name text not null, applied_at timestamptz not null default now())`,
	}
	for _, q := range stmts {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return false, err
		}
	}
	var done bool
	if err := tx.QueryRowContext(ctx, `select exists(select 1 from schema_migrations where version=$1)`, m.version).Scan(&done); err != nil {
		return false, err
	}
	if done {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, m.sql); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `insert into schema_migrations(version,name) values($1,$2)`, m.version, m.name); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// RequireCurrent fails unless the schema is fully migrated, so a worker never
// runs against a half-upgraded schema.
func (s *Store) RequireCurrent(ctx context.Context) error {
	v, err := s.Version(ctx)
	if err != nil {
		return err
	}
	if want := LatestVersion(); v != want {
		return fmt.Errorf("schema %q is at version %d, binary expects %d: run `relayq migrate`", s.Schema, v, want)
	}
	return nil
}
