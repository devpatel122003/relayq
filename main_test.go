package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestRecovery(t *testing.T) {
	open()
	defer db.Close()
	reset()
	var wg sync.WaitGroup
	j := Job{Queue: "test", Key: "k", Payload: json.RawMessage("1")}
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, e := put(j)
			if e != nil || id != 1 {
				t.Error(id, e)
			}
		}()
	}
	wg.Wait()
	j.Payload = json.RawMessage("2")
	if _, e := put(j); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	db.Exec("update jobs set available=now()+interval '1 day'")
	if _, e := claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	db.Exec("update jobs set available=now()")
	a, e := claim()
	must(e)
	if !change(a, "beat") {
		t.Fatal()
	}
	receipt(a)
	if _, e := claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	db.Exec("update jobs set expiry=now()")
	reap()
	b, e := claim()
	must(e)
	if change(a, "ack") {
		t.Fatal()
	}
	handle(b, "")
	j.Key = "bad"
	j.Payload = json.RawMessage(`"poison"`)
	_, e = put(j)
	must(e)
	drain(context.Background(), 2, true)
	if metrics()["dead"] != 1 || metrics()["receipts"] != 1 {
		t.Fatal(metrics())
	}
}
func TestAPI(t *testing.T) {
	open()
	defer db.Close()
	reset()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		api().ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	if call("POST", "/jobs", strings.Repeat("x", 65537)).Code != 413 {
		t.Fatal()
	}
	for i := 0; i < 2; i++ {
		if call("POST", "/jobs", `{"queue":"x","key":"same","payload":1}`).Code != 200 {
			t.Fatal()
		}
	}
	if call("POST", "/jobs", `{"queue":"x","key":"same","payload":2}`).Code != 409 {
		t.Fatal()
	}
	db.Close()
	open()
	defer db.Close()
	if !strings.Contains(call("GET", "/jobs/1", "").Body.String(), "ready") {
		t.Fatal()
	}
}

// Characterization tests pin the pre-refactor HTTP contract so the rewrite can
// be checked against it.
func TestCharacterizeContract(t *testing.T) {
	open()
	defer db.Close()
	reset()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		api().ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	for _, body := range []string{`{}`, `{"queue":"x"}`, `{"queue":"x","key":"k"}`, `not json`} {
		if c := call("POST", "/jobs", body).Code; c != 400 {
			t.Fatalf("%s: got %d want 400", body, c)
		}
	}
	a := call("POST", "/jobs", `{"queue":"x","key":"k","payload":{"a":1,"b":2}}`).Body.String()
	b := call("POST", "/jobs", `{"queue":"x","key":"k","payload":{"b":2,"a":1}}`).Body.String()
	if a != b || !strings.Contains(a, `"id":1`) {
		t.Fatalf("same payload with different key order should return the original id: %q %q", a, b)
	}
	if c := call("GET", "/jobs/999", "").Code; c != 404 {
		t.Fatalf("unknown id: got %d", c)
	}
	if s := call("GET", "/jobs/1", "").Body.String(); !strings.Contains(s, `"status":"ready"`) {
		t.Fatal(s)
	}
}
