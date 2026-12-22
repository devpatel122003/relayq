// Package testdb gives each integration test its own PostgreSQL schema.
//
// Tests need RELAYQ_TEST_DATABASE_URL (never DATABASE_URL), RELAYQ_DISPOSABLE=yes,
// a database commented 'relayq:disposable' and a non-superuser role. Without
// the URL they skip, unless RELAYQ_REQUIRE_DB=1, which turns the skip into a
// failure so CI cannot pass by skipping.
package testdb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/devpatel122003/relayq/internal/store"
)

// URL returns the test database URL or skips/fails the test.
func URL(t testing.TB) string {
	t.Helper()
	u := os.Getenv("RELAYQ_TEST_DATABASE_URL")
	if u == "" {
		if os.Getenv("RELAYQ_REQUIRE_DB") == "1" {
			t.Fatal("RELAYQ_REQUIRE_DB=1 but RELAYQ_TEST_DATABASE_URL is empty")
		}
		t.Skip("integration test: set RELAYQ_TEST_DATABASE_URL (see scripts/dev-db.sh)")
	}
	return u
}

// New opens a store on a fresh relayq_test_<random> schema, migrated to the
// latest version, and drops the schema when the test ends.
func New(t testing.TB, maxConns int) *store.Store {
	t.Helper()
	return NewAt(t, maxConns, 0)
}

// NewAt is New migrated only up to version (0 = latest).
func NewAt(t testing.TB, maxConns, version int) *store.Store {
	t.Helper()
	u := URL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := store.Open(ctx, u, store.Options{Schema: store.RunSchema("test"), MaxConns: maxConns, AppName: "relayq-test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CheckDisposable(ctx, s.DB, store.OptedIn()); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if _, err := s.Migrate(ctx, version); err != nil {
		s.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.DropSchema(ctx, true); err != nil {
			t.Errorf("drop test schema %s: %v", s.Schema, err)
		}
		s.Close()
	})
	return s
}

// Reopen opens a second pool on the same schema with its own
// application_name, so a test can terminate just that pool's connections.
func Reopen(t testing.TB, s *store.Store, maxConns int, appName string) *store.Store {
	t.Helper()
	o, err := store.Open(context.Background(), URL(t), store.Options{Schema: s.Schema, MaxConns: maxConns, AppName: appName})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	return o
}
