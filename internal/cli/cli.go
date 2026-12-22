// Package cli implements the relayq command.
package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/devpatel122003/relayq/client"
	"github.com/devpatel122003/relayq/internal/bench"
	"github.com/devpatel122003/relayq/internal/demo"
	"github.com/devpatel122003/relayq/internal/httpapi"
	"github.com/devpatel122003/relayq/internal/obs"
	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/worker"
)

const usage = `relayq: durable background jobs on PostgreSQL

Database commands (need RELAYQ_DATABASE_URL; schema from RELAYQ_SCHEMA, default relayq):
  migrate                      apply schema migrations
  api      [--addr]            HTTP API, operations page (/) and /metrics
  worker   [flags]             run handlers until SIGINT/SIGTERM, then drain
  drain    [flags]             like worker, but exit when the queues are empty
  seed     [--queue --key]     enqueue one demo receipt job; prints its id
  schedule --name --every ...  create or replace a recurring schedule
  timeline <id>                attempts, lease events and receipt for a job
  dead     [--queue]           list dead jobs
  redrive  <id> --reason ...   move a dead job back to ready (asks to confirm)
  reconcile [--ids file]       every job id with its state, plus totals
  demo-reset                   drop and recreate a relayq_demo* schema (guarded)
  bench    [flags]             benchmark in throwaway schemas (guarded)

API client commands (default --api http://127.0.0.1:8080):
  submit --queue --key --payload [--wait 30s]
  status <id>
  wait   <id> [--timeout 30s]
  cancel <id>

DATABASE_URL is ignored on purpose. Destructive commands also need
RELAYQ_DISPOSABLE=yes and a database commented 'relayq:disposable'.
`

// Main runs the command and returns the exit status.
func Main(args []string) int {
	if len(args) < 1 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(os.Stderr, usage)
		if len(args) < 1 {
			return 2
		}
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()}))
	cmd, rest := args[0], args[1:]
	var err error
	switch cmd {
	case "migrate":
		err = cmdMigrate(ctx, rest)
	case "api":
		err = cmdAPI(ctx, rest, log)
	case "worker":
		err = cmdWorker(ctx, rest, log, false)
	case "drain":
		err = cmdWorker(ctx, rest, log, true)
	case "seed":
		err = cmdSeed(ctx, rest)
	case "schedule":
		err = cmdSchedule(ctx, rest)
	case "timeline":
		err = cmdTimeline(ctx, rest, os.Stdout)
	case "dead":
		err = cmdDead(ctx, rest)
	case "redrive":
		err = cmdRedrive(ctx, rest)
	case "reconcile":
		err = cmdReconcile(ctx, rest)
	case "demo-reset":
		err = cmdDemoReset(ctx)
	case "bench":
		err = bench.Main(ctx, rest, os.Stdout, log)
	case "submit", "status", "wait", "cancel":
		err = cmdClient(ctx, cmd, rest)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		return 2
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayq:", err)
		if errors.Is(err, store.ErrNotDisposable) {
			return 3
		}
		return 1
	}
	return 0
}

func logLevel() slog.Level {
	if os.Getenv("RELAYQ_LOG") == "debug" {
		return slog.LevelDebug
	}
	if os.Getenv("RELAYQ_LOG") == "warn" {
		return slog.LevelWarn
	}
	return slog.LevelInfo
}

func schema() string {
	if s := os.Getenv("RELAYQ_SCHEMA"); s != "" {
		return s
	}
	return "relayq"
}

func open(ctx context.Context, maxConns int, requireCurrent bool) (*store.Store, error) {
	s, err := store.Open(ctx, os.Getenv("RELAYQ_DATABASE_URL"), store.Options{Schema: schema(), MaxConns: maxConns})
	if err != nil {
		if os.Getenv("RELAYQ_DATABASE_URL") == "" && os.Getenv("DATABASE_URL") != "" {
			err = fmt.Errorf("%w (DATABASE_URL is set but ignored; export RELAYQ_DATABASE_URL to the database you mean)", err)
		}
		return nil, err
	}
	if requireCurrent {
		if err := s.RequireCurrent(ctx); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

func parse(fs *flag.FlagSet, args []string) error {
	fs.SetOutput(os.Stderr)
	return fs.Parse(args)
}

func cmdMigrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	target := fs.Int("to", 0, "target version (0 = latest)")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := open(ctx, 2, false)
	if err != nil {
		return err
	}
	defer s.Close()
	applied, err := s.Migrate(ctx, *target)
	for _, a := range applied {
		fmt.Println("applied", a)
	}
	if err != nil {
		return err
	}
	v, _ := s.Version(ctx)
	fmt.Printf("schema %s at version %d\n", s.Schema, v)
	return nil
}

func cmdDemoReset(ctx context.Context) error {
	if !store.Resettable(schema()) {
		return fmt.Errorf("%w: set RELAYQ_SCHEMA to relayq_demo (got %q)", store.ErrNotDisposable, schema())
	}
	s, err := open(ctx, 2, false)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.ResetSchema(ctx, store.OptedIn()); err != nil {
		return err
	}
	fmt.Printf("reset schema %s to version %d\n", s.Schema, store.LatestVersion())
	return nil
}

func cmdAPI(ctx context.Context, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "listen address")
	window := fs.Duration("wait-window", 15*time.Minute, "queue-wait percentile window")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := open(ctx, 8, true)
	if err != nil {
		return err
	}
	defer s.Close()
	srv := httpapi.NewHTTPServer(*addr, httpapi.New(s, log, *window).Handler())
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	log.Info("api listening", "addr", "http://"+*addr, "schema", s.Schema)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func cmdWorker(ctx context.Context, args []string, log *slog.Logger, exitWhenIdle bool) error {
	name := "worker"
	defConc := 4
	if exitWhenIdle {
		name, defConc = "drain", 2
	}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	queues := fs.String("queues", "demo", "comma-separated queues")
	conc := fs.Int("concurrency", defConc, "in-flight handler limit")
	limits := fs.String("queue-limits", "", "per-queue limits, e.g. slow=1,reports=2")
	lease := fs.Duration("lease", 30*time.Second, "lease length")
	hb := fs.Float64("heartbeat-fraction", 1.0/3, "renew every lease*fraction")
	drainT := fs.Duration("drain-timeout", 30*time.Second, "graceful shutdown limit")
	retryBase := fs.Duration("retry-base", time.Second, "retry backoff base")
	retryCap := fs.Duration("retry-cap", 5*time.Minute, "retry backoff cap")
	horizon := fs.Duration("idle-horizon", 0, "drain only: also wait for scheduled jobs due within this long (default: --retry-cap)")
	fair := fs.Int("fairness-every", 10, "every Nth claim ignores priority (-1 disables)")
	schedules := fs.Bool("schedules", !exitWhenIdle, "run recurring schedules")
	crash := fs.String("crash", os.Getenv("CRASH"), "demo only: before-receipt or after-receipt (also CRASH=before|after)")
	metricsAddr := fs.String("metrics-addr", "", "serve this worker's Prometheus metrics, e.g. 127.0.0.1:9101")
	if err := parse(fs, args); err != nil {
		return err
	}
	point, err := demo.ParseCrash(*crash)
	if err != nil {
		return err
	}
	ql := map[string]int{}
	for _, kv := range strings.Split(*limits, ",") {
		if kv == "" {
			continue
		}
		k, v, ok := strings.Cut(kv, "=")
		n, err := strconv.Atoi(v)
		if !ok || err != nil || n < 1 {
			return fmt.Errorf("bad --queue-limits entry %q", kv)
		}
		ql[k] = n
	}
	s, err := open(ctx, *conc+4, true)
	if err != nil {
		return err
	}
	defer s.Close()
	var tracer *obs.Tracer
	if os.Getenv("RELAYQ_TRACE") == "stderr" {
		tracer = obs.NewTracer(os.Stderr)
	}
	p, err := worker.New(s, worker.Config{Queues: splitList(*queues), Concurrency: *conc, QueueLimits: ql, Lease: *lease,
		HeartbeatFraction: *hb, DrainTimeout: *drainT, RetryBase: *retryBase, RetryCap: *retryCap, FairnessEvery: *fair,
		Schedules: *schedules, ExitWhenIdle: exitWhenIdle, IdleHorizon: *horizon, Logger: log, Tracer: tracer},
		map[string]worker.Handler{"*": demo.Handler(demo.Options{Crash: point})})
	if err != nil {
		return err
	}
	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			p.Metrics().Reg.Write(w)
		})
		srv := httpapi.NewHTTPServer(*metricsAddr, mux)
		go srv.ListenAndServe()
		defer srv.Close()
	}
	return p.Run(ctx)
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func cmdSeed(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	queue := fs.String("queue", "demo", "queue")
	key := fs.String("key", fmt.Sprintf("receipt-%d", time.Now().UnixNano()), "idempotency key")
	payload := fs.String("payload", `{"amount_cents":700}`, "JSON payload")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	r, err := s.Enqueue(ctx, store.EnqueueParams{Queue: *queue, Key: *key, Payload: json.RawMessage(*payload)})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"id": r.ID, "created": r.Created, "queue": *queue, "key": *key})
}

func cmdSchedule(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("schedule", flag.ContinueOnError)
	name := fs.String("name", "", "schedule name")
	queue := fs.String("queue", "demo", "queue")
	every := fs.Duration("every", time.Minute, "interval (whole seconds)")
	payload := fs.String("payload", `{"scheduled":true}`, "JSON payload")
	missed := fs.String("missed", store.MissedSkip, "missed runs: skip (run the latest once) or catch_up")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("--name is required")
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.UpsertSchedule(ctx, store.Schedule{Name: *name, Queue: *queue, Payload: json.RawMessage(*payload), Interval: *every, MissedPolicy: *missed}); err != nil {
		return err
	}
	fmt.Printf("schedule %s: every %s on %s, missed runs: %s\n", *name, *every, *queue, *missed)
	return nil
}

func oneID(args []string) (int64, []string, error) {
	if len(args) < 1 {
		return 0, nil, errors.New("job id required")
	}
	id, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("bad job id %q", args[0])
	}
	return id, args[1:], nil
}

var eventText = map[string]string{
	"receipt_written": "receipt written", "receipt_existed": "receipt already existed (insert skipped)",
	"lease_expired": "lease expired", "stale_ack_rejected": "stale acknowledgement rejected",
	"retry_scheduled": "failed, retry scheduled", "cancel_requested": "cancel requested",
	"scheduled_occurrence": "enqueued by schedule",
}

// WriteTimeline prints a job's history as plain text.
func WriteTimeline(w io.Writer, t store.Timeline) {
	type line struct {
		at      time.Time
		attempt int
		text    string
	}
	lines := []line{{t.Job.CreatedAt, 0, "enqueued"}}
	for _, a := range t.Attempts {
		who := ""
		if a.WorkerID != nil {
			who = " by " + *a.WorkerID
		}
		lines = append(lines, line{a.StartedAt, a.Attempt, "claimed" + who})
	}
	for _, e := range t.Events {
		txt := eventText[e.Kind]
		if txt == "" {
			txt = e.Kind
		}
		var d map[string]any
		if json.Unmarshal(e.Detail, &d) == nil {
			if next, ok := d["next"].(string); ok {
				txt += " (next: " + next + ")"
			}
			if r, ok := d["reason"].(string); ok && r != "" {
				txt += " (" + r + ")"
			}
		}
		n := 0
		if e.Attempt != nil {
			n = *e.Attempt
		}
		lines = append(lines, line{e.At, n, txt})
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].at.Before(lines[j].at) })
	j := t.Job
	receipts := 0
	if t.Receipt != nil {
		receipts = 1
	}
	fmt.Fprintf(w, "job %d  %s/%s  status=%s  attempts=%d  receipts=%d\n", j.ID, j.Queue, j.Key, j.Status, j.AttemptSeq, receipts)
	for _, l := range lines {
		tag := "         "
		if l.attempt > 0 {
			tag = fmt.Sprintf("attempt %d", l.attempt)
		}
		fmt.Fprintf(w, "  +%7.3fs  %s  %s\n", l.at.Sub(j.CreatedAt).Seconds(), tag, l.text)
	}
	if t.Receipt != nil && t.Receipt.Attempt != nil {
		fmt.Fprintf(w, "receipt: %s/%s written by attempt %d\n", t.Receipt.Queue, t.Receipt.Key, *t.Receipt.Attempt)
	}
}

func cmdTimeline(ctx context.Context, args []string, w io.Writer) error {
	id, _, err := oneID(args)
	if err != nil {
		return err
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	t, err := s.Timeline(ctx, id)
	if err != nil {
		return err
	}
	WriteTimeline(w, t)
	return nil
}

func cmdDead(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("dead", flag.ContinueOnError)
	queue := fs.String("queue", "", "queue filter")
	limit := fs.Int("limit", 50, "max rows")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	jobs, err := s.List(ctx, store.ListParams{Status: store.Dead, Queue: *queue, Limit: *limit})
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		fmt.Println("no dead jobs")
	}
	for _, j := range jobs {
		e := ""
		if j.LastError != nil {
			e = *j.LastError
		}
		fmt.Printf("%d\t%s\t%s\tattempts=%d/%d\t%s\n", j.ID, j.Queue, j.Key, j.Attempts, j.MaxAttempts, e)
	}
	return nil
}

func cmdRedrive(ctx context.Context, args []string) error {
	id, rest, err := oneID(args)
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("redrive", flag.ContinueOnError)
	reason := fs.String("reason", "", "why this job is safe to retry (saved in the audit trail)")
	yes := fs.Bool("yes", false, "skip the confirmation prompt")
	actor := fs.String("actor", os.Getenv("USER"), "who is redriving")
	if err := parse(fs, rest); err != nil {
		return err
	}
	if strings.TrimSpace(*reason) == "" {
		return errors.New("--reason is required")
	}
	if !*yes {
		fi, _ := os.Stdin.Stat()
		if fi == nil || fi.Mode()&os.ModeCharDevice == 0 {
			return errors.New("not a terminal: pass --yes to confirm the redrive")
		}
		fmt.Fprintf(os.Stderr, "Redrive dead job %d? Type the job id to confirm: ", id)
		line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		if strings.TrimSpace(line) != strconv.FormatInt(id, 10) {
			return errors.New("confirmation did not match; nothing changed")
		}
	}
	if *actor == "" {
		*actor = "cli"
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.Redrive(ctx, id, *actor, *reason); err != nil {
		return err
	}
	fmt.Printf("job %d redriven\n", id)
	return nil
}

func cmdReconcile(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	idsFile := fs.String("ids", "", "file of accepted job ids, one per line; every one must be found")
	quiet := fs.Bool("summary", false, "print totals only")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := open(ctx, 2, true)
	if err != nil {
		return err
	}
	defer s.Close()
	var ids []int64
	if *idsFile != "" {
		b, err := os.ReadFile(*idsFile)
		if err != nil {
			return err
		}
		for _, f := range strings.Fields(string(b)) {
			id, err := strconv.ParseInt(f, 10, 64)
			if err != nil {
				return fmt.Errorf("bad id %q in %s", f, *idsFile)
			}
			ids = append(ids, id)
		}
	}
	if !*quiet {
		rows, err := s.DB.QueryContext(ctx, `select id,status,attempt_seq from jobs order by id`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id int64
			var st string
			var n int
			if err := rows.Scan(&id, &st, &n); err != nil {
				rows.Close()
				return err
			}
			fmt.Println(id, st, n)
		}
		rows.Close()
	}
	counts, err := s.StatusCounts(ctx, ids)
	if err != nil {
		return err
	}
	total := 0
	for _, n := range counts {
		total += n
	}
	out := map[string]any{"total": total, "by_status": counts}
	if ids != nil {
		out["accepted"] = len(ids)
		out["missing"] = len(ids) - total
	}
	json.NewEncoder(os.Stdout).Encode(out)
	if ids != nil && total != len(ids) {
		return fmt.Errorf("%d accepted ids not found", len(ids)-total)
	}
	return nil
}

func cmdClient(ctx context.Context, cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	apiURL := fs.String("api", envOr("RELAYQ_API", "http://127.0.0.1:8080"), "API base URL")
	queue := fs.String("queue", "demo", "queue (submit)")
	key := fs.String("key", "", "idempotency key (submit); reuse it when retrying")
	payload := fs.String("payload", "", "JSON payload (submit)")
	priority := fs.Int("priority", 0, "priority (submit)")
	delay := fs.Duration("delay", 0, "delay before due (submit)")
	wait := fs.Duration("wait", 0, "submit: wait up to this long for a final state")
	timeout := fs.Duration("timeout", 30*time.Second, "wait: give up after this long")
	var id int64
	if cmd != "submit" {
		var err error
		if id, args, err = oneID(args); err != nil {
			return err
		}
	}
	if err := parse(fs, args); err != nil {
		return err
	}
	c := client.New(*apiURL)
	enc := json.NewEncoder(os.Stdout)
	switch cmd {
	case "submit":
		if *key == "" || *payload == "" {
			return errors.New("--key and --payload are required")
		}
		r, err := c.Submit(ctx, client.SubmitRequest{Queue: *queue, Key: *key, Payload: json.RawMessage(*payload), Priority: *priority, DelayMS: delay.Milliseconds()})
		if err != nil {
			return err
		}
		if *wait == 0 {
			return enc.Encode(r)
		}
		j, err := c.Wait(ctx, r.ID, *wait)
		enc.Encode(j)
		return err
	case "status":
		j, err := c.Get(ctx, id)
		if err != nil {
			return err
		}
		return enc.Encode(j)
	case "wait":
		j, err := c.Wait(ctx, id, *timeout)
		enc.Encode(j)
		return err
	default:
		st, err := c.Cancel(ctx, id)
		if err != nil {
			return err
		}
		return enc.Encode(map[string]any{"id": id, "status": st})
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
