package httpapi_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/devpatel122003/relayq/client"
	"github.com/devpatel122003/relayq/internal/httpapi"
	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/testdb"
)

func server(t *testing.T) (*store.Store, func(method, path, body string, hdr ...string) *httptest.ResponseRecorder) {
	s := testdb.New(t, 4)
	h := httpapi.New(s, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute).Handler()
	return s, func(method, path, body string, hdr ...string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		for i := 0; i+1 < len(hdr); i += 2 {
			r.Header.Set(hdr[i], hdr[i+1])
		}
		h.ServeHTTP(w, r)
		return w
	}
}

func decode(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatalf("not JSON (%d): %s", w.Code, w.Body.String())
	}
	return m
}

// Ported from the pre-v2 characterization tests; the only intended change is
// the extra fields in responses.
func TestContractPreservedFromV1(t *testing.T) {
	_, call := server(t)
	if c := call("POST", "/jobs", strings.Repeat("x", 65537)).Code; c != 413 {
		t.Fatalf("oversized: %d", c)
	}
	for _, body := range []string{`{}`, `{"queue":"x"}`, `{"queue":"x","key":"k"}`, `not json`, `{"queue":"x","key":"k","payload":null}`} {
		if c := call("POST", "/jobs", body).Code; c != 400 {
			t.Fatalf("%s: got %d want 400", body, c)
		}
	}
	a := decode(t, call("POST", "/jobs", `{"queue":"x","key":"k","payload":{"a":1,"b":2}}`))
	b := decode(t, call("POST", "/jobs", `{"queue":"x","key":"k","payload":{"b":2,"a":1}}`))
	if a["id"] != b["id"] || a["created"] != true || b["created"] != false {
		t.Fatalf("idempotent resubmit: %v %v", a, b)
	}
	w := call("POST", "/jobs", `{"queue":"x","key":"k","payload":{"a":2}}`)
	if w.Code != 409 || decode(t, w)["error"].(map[string]any)["code"] != "conflict" {
		t.Fatalf("changed payload: %d %s", w.Code, w.Body.String())
	}
	if c := call("GET", "/jobs/999", "").Code; c != 404 {
		t.Fatalf("unknown id: %d", c)
	}
	if c := call("GET", "/jobs/abc", "").Code; c != 404 {
		t.Fatalf("non-numeric id: %d", c)
	}
	if st := decode(t, call("GET", "/jobs/1", ""))["status"]; st != "ready" {
		t.Fatal(st)
	}
	// /metrics still answers JSON to clients that do not ask for Prometheus text.
	m := decode(t, call("GET", "/metrics", ""))
	if m["total"] != float64(1) || m["ready"] != float64(1) {
		t.Fatal(m)
	}
}

func TestPrometheusMetricsHaveNoJobIDs(t *testing.T) {
	_, call := server(t)
	call("POST", "/jobs", `{"queue":"emails","key":"k1","payload":1}`)
	call("POST", "/jobs", `{"queue":"emails","key":"k2","payload":1}`)
	call("GET", "/jobs/1", "")
	call("GET", "/jobs/2", "")
	w := call("GET", "/metrics", "", "Accept", "text/plain;version=0.0.4")
	body := w.Body.String()
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		t.Fatal(w.Header())
	}
	for _, want := range []string{`relayq_jobs{queue="emails",status="ready"} 2`, `relayq_oldest_due_age_seconds{queue="emails"}`,
		`relayq_http_requests_total{route="GET /jobs/{id}",code="200"} 2`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q\n%s", want, body)
		}
	}
	if strings.Contains(body, "/jobs/1") || strings.Contains(body, "/jobs/2") || strings.Contains(body, `id="`) {
		t.Fatal("job id leaked into a metric label")
	}
}

func TestCancelRedriveAndTimeline(t *testing.T) {
	s, call := server(t)
	call("POST", "/jobs", `{"queue":"q","key":"a","payload":1,"delay_ms":60000}`)
	if j := decode(t, call("GET", "/jobs/1", "")); j["status"] != "scheduled" {
		t.Fatal(j)
	}
	if w := call("POST", "/jobs/1/cancel", ""); w.Code != 200 || decode(t, w)["status"] != "cancelled" {
		t.Fatal(w.Body.String())
	}
	w := call("DELETE", "/jobs/1", "")
	if w.Code != 409 || decode(t, w)["error"].(map[string]any)["code"] != "already_finished" {
		t.Fatal(w.Code, w.Body.String())
	}
	// Make job 2 dead through the real protocol.
	call("POST", "/jobs", `{"queue":"q","key":"b","payload":"invalid","max_attempts":1}`)
	l, err := s.Claim(context.Background(), "q", store.ClaimOptions{Lease: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Fail(context.Background(), l, store.FailParams{Err: "bad", Permanent: true}); err != nil {
		t.Fatal(err)
	}
	if dead := decode(t, call("GET", "/jobs?status=dead", ""))["jobs"].([]any); len(dead) != 1 {
		t.Fatal(dead)
	}
	if c := call("POST", "/jobs/2/redrive", `{"confirm_id":3,"reason":"x"}`).Code; c != 400 {
		t.Fatal("mismatched confirmation accepted", c)
	}
	if c := call("POST", "/jobs/2/redrive", `{"confirm_id":2,"reason":"  "}`).Code; c != 400 {
		t.Fatal("empty reason accepted", c)
	}
	if c := call("POST", "/jobs/2/redrive", `{"confirm_id":2,"reason":"input fixed","actor":"dev"}`).Code; c != 200 {
		t.Fatal(c)
	}
	if c := call("POST", "/jobs/2/redrive", `{"confirm_id":2,"reason":"again"}`).Code; c != 409 {
		t.Fatal("redrive of a ready job", c)
	}
	tl := decode(t, call("GET", "/jobs/2/timeline", ""))
	events, _ := json.Marshal(tl["events"])
	if !strings.Contains(string(events), `"redriven"`) || !strings.Contains(string(events), `"input fixed"`) {
		t.Fatal(string(events))
	}
	o := decode(t, call("GET", "/api/overview", ""))
	if o["schema_version"] != float64(store.LatestVersion()) {
		t.Fatal(o)
	}
}

func TestOperationsPageIsServed(t *testing.T) {
	_, call := server(t)
	w := call("GET", "/", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "<title>RelayQ operations</title>") {
		t.Fatal(w.Code)
	}
	if !strings.Contains(w.Header().Get("Content-Security-Policy"), "default-src 'self'") {
		t.Fatal("missing CSP")
	}
	for _, p := range []string{"/ui/app.js", "/ui/app.css"} {
		if c := call("GET", p, "").Code; c != 200 {
			t.Fatal(p, c)
		}
	}
	if c := call("GET", "/healthz", "").Code; c != 200 {
		t.Fatal(c)
	}
	// Regression: .banner sets display:flex, which beat the hidden attribute
	// and showed an empty error banner on every load.
	if css := call("GET", "/ui/app.css", "").Body.String(); !strings.Contains(css, "[hidden] { display: none !important; }") {
		t.Fatal("app.css must keep the [hidden] override")
	}
}

// The Go client against the real handler: submit retries reuse the key, wait
// is bounded, errors are typed.
func TestGoClient(t *testing.T) {
	s := testdb.New(t, 4)
	ts := httptest.NewServer(httpapi.New(s, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute).Handler())
	defer ts.Close()
	c := client.New(ts.URL)
	ctx := context.Background()
	r1, err := c.Submit(ctx, client.SubmitRequest{Queue: "demo", Key: "order-1", Payload: json.RawMessage(`7`)})
	if err != nil || !r1.Created {
		t.Fatal(r1, err)
	}
	r2, err := c.Submit(ctx, client.SubmitRequest{Queue: "demo", Key: "order-1", Payload: json.RawMessage(`7`)})
	if err != nil || r2.ID != r1.ID || r2.Created {
		t.Fatal(r2, err)
	}
	if _, err := c.Submit(ctx, client.SubmitRequest{Queue: "demo", Key: "order-1", Payload: json.RawMessage(`8`)}); !client.IsCode(err, "conflict") {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, 999); !client.IsCode(err, "not_found") {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := c.Wait(ctx, r1.ID, 300*time.Millisecond); err != client.ErrTimeout || time.Since(start) > 2*time.Second {
		t.Fatal("wait should time out on a job nobody runs", err)
	}
	if st, err := c.Cancel(ctx, r1.ID); err != nil || st != "cancelled" {
		t.Fatal(st, err)
	}
	j, err := c.Wait(ctx, r1.ID, time.Second)
	if err != nil || j.Status != "cancelled" {
		t.Fatal(j, err)
	}
	if _, err := c.Cancel(ctx, r1.ID); !client.IsCode(err, "already_finished") {
		t.Fatal(err)
	}
}

// Submit retries 503s with the same body, so the server sees one key.
func TestGoClientRetriesWithSameKey(t *testing.T) {
	var bodies []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		if len(bodies) < 3 {
			w.WriteHeader(503)
			w.Write([]byte(`{"error":{"code":"unavailable","message":"db down"}}`))
			return
		}
		w.Write([]byte(`{"id":5,"created":true,"status":"ready"}`))
	}))
	defer ts.Close()
	r, err := client.New(ts.URL).Submit(context.Background(), client.SubmitRequest{Queue: "q", Key: "stable", Payload: json.RawMessage(`1`)})
	if err != nil || r.ID != 5 || len(bodies) != 3 || bodies[0] != bodies[2] {
		t.Fatal(r, err, bodies)
	}
}

func TestBadInputIsA400NotA500(t *testing.T) {
	_, call := server(t)
	for _, body := range []string{
		`{"queue":"q","key":"k1","payload":1,"priority":99999999999}`,
		`{"queue":"q","key":"k2","payload":"\u0000"}`,
		`{"queue":"q","key":"k\u0000","payload":1}`,
		`{"queue":"q","key":"k3","payload":1,"run_at":"0001-01-01T00:00:00Z","max_attempts":2}`,
	} {
		if w := call("POST", "/jobs", body); w.Code != 400 && w.Code != 200 {
			t.Errorf("%s: got %d %s", body, w.Code, w.Body.String())
		}
	}
}
