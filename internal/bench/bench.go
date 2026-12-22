// Package bench measures enqueue, drain and end-to-end throughput in
// throwaway schemas. Every run gets a fresh relayq_bench_<random> schema that
// is dropped afterwards, so nothing else in the database is touched.
package bench

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/devpatel122003/relayq/internal/demo"
	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/worker"
)

// Config is one benchmark invocation.
type Config struct {
	Jobs      int
	Workers   []int
	Pools     []int
	Modes     []string // phased, concurrent
	Prepared  []bool   // prepare hot-path statements (the default in the app)
	Batch     []string // write batching: all (default in the app), complete, none
	Writers   []int    // batches in flight at once (worker.Config.BatchWriters)
	Notify    []bool   // LISTEN/NOTIFY wake-ups on or off
	Polls     []time.Duration
	Rate      int // trickle mode: jobs enqueued per second
	EnqBatch  int // concurrent mode: jobs per enqueue statement (1 = single-row Enqueue)
	Producers int // concurrent mode: goroutines enqueueing in parallel
	Repeats   int
	Warmup    int
	Seed      int64
	HandlerMS int
	Timeout   time.Duration
	Out       string
	Label     string
}

// Record is one measured run (one JSONL line).
type Record struct {
	RunID      string  `json:"run_id"`
	Mode       string  `json:"mode"`
	Jobs       int     `json:"jobs"`
	Workers    int     `json:"workers"`
	Pool       int     `json:"pool"`
	Repeat     int     `json:"repeat"`
	OrderIndex int     `json:"order_index"`
	HandlerMS  int     `json:"handler_ms"`
	Prepared   bool    `json:"prepared"`
	Batch      string  `json:"batch"`
	Writers    int     `json:"batch_writers"`
	Notify     bool    `json:"notify"`
	PollMS     float64 `json:"poll_ms"`
	Rate       int     `json:"rate,omitempty"`
	EnqBatch   int     `json:"enqueue_batch,omitempty"`
	Producers  int     `json:"producers,omitempty"`
	EnqueueS   float64 `json:"enqueue_s,omitempty"`
	EnqueueRPS float64 `json:"enqueue_rate,omitempty"`
	DrainS     float64 `json:"drain_s,omitempty"`
	DrainRPS   float64 `json:"drain_rate,omitempty"`
	E2ES       float64 `json:"e2e_s,omitempty"`
	E2ERPS     float64 `json:"e2e_rate,omitempty"`

	PoolWaitCount int64 `json:"pool_wait_count"`
	// Worker write statements during the timed phase (claims include empty
	// polls). The demo handler adds one receipt statement per job on top.
	ClaimStmts    int64   `json:"claim_statements"`
	CompleteStmts int64   `json:"complete_statements"`
	PoolWaitMS    float64 `json:"pool_wait_ms"`
	LeaseExpired  int     `json:"lease_expired"`
	Retries       int     `json:"retries"`
	Attempts      int     `json:"attempts"`
	StaleAcks     float64 `json:"stale_acks"`

	WaitSamples int      `json:"wait_samples"`
	WaitP50MS   float64  `json:"wait_p50_ms"`
	WaitP95MS   *float64 `json:"wait_p95_ms,omitempty"`
	WaitP99MS   *float64 `json:"wait_p99_ms,omitempty"`
	MaxAgeMS    float64  `json:"max_queue_age_ms"`

	ClientCPUS     float64        `json:"client_cpu_s"`
	MachineBusyPct float64        `json:"machine_busy_pct"`
	Activity       map[string]int `json:"activity_samples"`

	Accepted  int    `json:"accepted"`
	Succeeded int    `json:"succeeded"`
	Receipts  int    `json:"receipts"`
	Valid     bool   `json:"valid"`
	Error     string `json:"error,omitempty"`
}

func ints(s string) ([]int, error) {
	var out []int
	for _, p := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad number %q", p)
		}
		out = append(out, n)
	}
	return out, nil
}

// Main parses flags and runs the benchmark.
func Main(ctx context.Context, args []string, stdout io.Writer, log *slog.Logger) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	jobs := fs.Int("jobs", 1000, "jobs per run")
	workers := fs.String("workers", "1,4,10", "comma-separated worker counts")
	pools := fs.String("pool", "12", "comma-separated connection pool sizes")
	modes := fs.String("modes", "phased", "phased (enqueue, then drain), concurrent (end-to-end) and/or trickle (one job at a time at --rate)")
	notify := fs.String("notify", "true", "true, false or true,false (LISTEN/NOTIFY wake-ups)")
	polls := fs.String("poll", "20ms", "comma list of worker poll intervals")
	rate := fs.Int("rate", 50, "trickle mode: jobs enqueued per second")
	enqBatch := fs.Int("enqueue-batch", 100, "concurrent mode: jobs per enqueue statement (1 = single-row Enqueue, as an API call does)")
	producers := fs.Int("producers", 1, "concurrent mode: goroutines enqueueing in parallel")
	repeats := fs.Int("repeats", 1, "measured runs per configuration")
	warmup := fs.Int("warmup", 200, "jobs in one untimed warmup run (0 = none)")
	seed := fs.Int64("seed", 1, "seed for keys and jitter")
	handlerMS := fs.Int("handler-ms", 0, "simulated work per job in ms (0 = receipt insert only)")
	timeout := fs.Duration("timeout", 15*time.Minute, "per-run limit")
	out := fs.String("out", "bench-results", "directory for run folders")
	label := fs.String("label", "", "name suffix for the run folder")
	prepared := fs.String("prepared", "true", "true, false or true,false (A/B of prepared hot-path statements)")
	writers := fs.String("batch-writers", "2", "comma list of batches in flight at once")
	batch := fs.String("batch", "all", "comma list of all, complete, none (batching of claims and completions across slots)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c := Config{Jobs: *jobs, Repeats: *repeats, Warmup: *warmup, Seed: *seed, HandlerMS: *handlerMS, Timeout: *timeout, Out: *out, Label: *label, Rate: *rate, EnqBatch: *enqBatch, Producers: *producers}
	var err error
	if c.Workers, err = ints(*workers); err != nil {
		return err
	}
	if c.Pools, err = ints(*pools); err != nil {
		return err
	}
	for _, v := range strings.Split(*prepared, ",") {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("bad --prepared value %q", v)
		}
		c.Prepared = append(c.Prepared, b)
	}
	if c.Writers, err = ints(*writers); err != nil {
		return err
	}
	for _, v := range strings.Split(*notify, ",") {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("bad --notify value %q", v)
		}
		c.Notify = append(c.Notify, b)
	}
	for _, v := range strings.Split(*polls, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d <= 0 {
			return fmt.Errorf("bad --poll value %q", v)
		}
		c.Polls = append(c.Polls, d)
	}
	if c.EnqBatch < 1 || c.Producers < 1 {
		return errors.New("--enqueue-batch and --producers must be at least 1")
	}
	if c.Rate < 1 {
		return errors.New("--rate must be at least 1")
	}
	for _, b := range strings.Split(*batch, ",") {
		b = strings.TrimSpace(b)
		if b != "all" && b != "complete" && b != "none" {
			return fmt.Errorf("bad --batch value %q", b)
		}
		c.Batch = append(c.Batch, b)
	}
	for _, m := range strings.Split(*modes, ",") {
		if m != "phased" && m != "concurrent" && m != "trickle" {
			return fmt.Errorf("unknown mode %q", m)
		}
		c.Modes = append(c.Modes, m)
	}
	return Run(ctx, c, os.Args, stdout, log)
}

type cfgKey struct {
	mode          string
	workers, pool int
	prepared      bool
	batch         string
	writers       int
	notify        bool
	poll          time.Duration
}

// Run executes the benchmark and writes meta.json, runs.jsonl and
// validation.json into a new folder under c.Out.
func Run(ctx context.Context, c Config, argv []string, stdout io.Writer, log *slog.Logger) error {
	url := os.Getenv("RELAYQ_DATABASE_URL")
	probe, err := store.Open(ctx, url, store.Options{Schema: "relayq_bench", MaxConns: 2})
	if err != nil {
		return err
	}
	if err := store.CheckDisposable(ctx, probe.DB, store.OptedIn()); err != nil {
		probe.Close()
		return err
	}
	meta := collectMeta(ctx, probe, c, argv)
	probe.Close()
	dir := filepath.Join(c.Out, time.Now().UTC().Format("20060102T150405Z")+"-"+short(meta["revision"].(string)))
	if c.Label != "" {
		dir += "-" + c.Label
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	mb, _ := json.MarshalIndent(meta, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), append(mb, '\n'), 0o644); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "runs.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	log.Info("bench", "dir", dir, "jobs", c.Jobs, "workers", c.Workers, "pools", c.Pools, "modes", c.Modes, "repeats", c.Repeats)

	if c.Warmup > 0 {
		r := one(ctx, url, c, cfgKey{"phased", c.Workers[len(c.Workers)-1], c.Pools[0], c.Prepared[0], c.Batch[0], c.Writers[0], c.Notify[0], c.Polls[0]}, c.Warmup, 0, 0, log)
		log.Info("warmup done (not recorded)", "drain_rate", int(r.DrainRPS), "error", r.Error)
	}
	var keys []cfgKey
	for _, m := range c.Modes {
		for _, p := range c.Pools {
			for _, w := range c.Workers {
				for _, pr := range c.Prepared {
					for _, b := range c.Batch {
						for _, bw := range c.Writers {
							if b == "none" && bw != c.Writers[0] {
								continue // writers only matter when batching
							}
							for _, nt := range c.Notify {
								for _, pl := range c.Polls {
									keys = append(keys, cfgKey{m, w, p, pr, b, bw, nt, pl})
								}
							}
						}
					}
				}
			}
		}
	}
	var records []Record
	order := 0
	for rep := 0; rep < c.Repeats; rep++ {
		seq := append([]cfgKey{}, keys...)
		if rep%2 == 1 { // alternate order so drift does not favour one configuration
			for i, j := 0, len(seq)-1; i < j; i, j = i+1, j-1 {
				seq[i], seq[j] = seq[j], seq[i]
			}
		}
		for _, k := range seq {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r := one(ctx, url, c, k, c.Jobs, rep, order, log)
			order++
			records = append(records, r)
			b, _ := json.Marshal(r)
			f.Write(append(b, '\n'))
			fmt.Fprintln(stdout, string(b))
		}
	}
	v := validate(records)
	vb, _ := json.MarshalIndent(v, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "validation.json"), append(vb, '\n'), 0o644); err != nil {
		return err
	}
	log.Info("bench finished", "dir", dir, "runs", len(records), "valid", v["all_valid"])
	if v["all_valid"] != true {
		return errors.New("some runs failed validation; see validation.json")
	}
	return nil
}

func short(rev string) string {
	if len(rev) > 12 {
		return rev[:12]
	}
	return rev
}

func validate(rs []Record) map[string]any {
	bad := []string{}
	for _, r := range rs {
		if !r.Valid {
			bad = append(bad, fmt.Sprintf("%s: accepted=%d succeeded=%d receipts=%d error=%q", r.RunID, r.Accepted, r.Succeeded, r.Receipts, r.Error))
		}
	}
	return map[string]any{"runs": len(rs), "invalid": bad, "all_valid": len(bad) == 0,
		"checks": []string{"every accepted job id is succeeded", "receipts == accepted", "attempts == accepted + retries"}}
}

func cmdOut(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func collectMeta(ctx context.Context, s *store.Store, c Config, argv []string) map[string]any {
	var pg string
	s.DB.QueryRowContext(ctx, `select version()`).Scan(&pg)
	dirty := cmdOut("git", "status", "--porcelain", "--untracked-files=no")
	sum := "unknown"
	if b, err := os.ReadFile("go.sum"); err == nil {
		h := sha256.Sum256(b)
		sum = hex.EncodeToString(h[:])
	}
	cpu, mem := "unknown", "unknown"
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "model name") {
				cpu = strings.TrimSpace(strings.SplitN(l, ":", 2)[1])
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		mem = strings.TrimSpace(strings.SplitN(strings.SplitN(string(b), "\n", 2)[0], ":", 2)[1])
	}
	return map[string]any{
		"revision": cmdOut("git", "rev-parse", "HEAD"), "dirty": dirty != "" && dirty != "unknown", "dirty_files": dirty,
		"schema_version": store.LatestVersion(), "seed": c.Seed, "jobs": c.Jobs, "workers": c.Workers, "pools": c.Pools,
		"modes": c.Modes, "prepared": c.Prepared, "batch": c.Batch, "batch_writers": c.Writers, "notify": c.Notify, "poll": fmt.Sprint(c.Polls), "rate": c.Rate, "enqueue_batch": c.EnqBatch, "producers": c.Producers, "repeats": c.Repeats, "warmup_jobs": c.Warmup, "handler_ms": c.HandlerMS,
		"hardware": map[string]any{"cpu": cpu, "logical_cpus": runtime.NumCPU(), "memory": mem, "os": runtime.GOOS + "/" + runtime.GOARCH},
		"go":       runtime.Version(), "postgres": pg, "go_sum_sha256": sum, "command": strings.Join(argv, " "),
		"started_at": time.Now().UTC().Format(time.RFC3339),
		"units": map[string]string{"*_rate": "jobs/s", "*_s": "seconds (wall clock)", "*_ms": "milliseconds",
			"client_cpu_s":     "user+sys CPU seconds of the bench process (workers run in-process)",
			"machine_busy_pct": "whole-machine non-idle CPU from /proc/stat during the timed phase (includes PostgreSQL when local)",
			"activity_samples": "pg_stat_activity samples of bench backends every 50 ms, by state/wait_event"},
		"definitions": map[string]string{
			"phased":     "enqueue all jobs (batched INSERT, 500 per statement), then start workers and time until all succeed",
			"concurrent": "start workers, then enqueue as fast as possible (enqueue_batch jobs per statement, from producers goroutines); e2e = first enqueue to last success",
			"trickle":    "start workers, wait 1 s, then enqueue one job at a time at a fixed rate; claim_statements include empty polls",
			"queue_wait": "job_attempts.started_at - eligible_at (database clock). In phased mode this is time spent in the backlog."},
	}
}

func cpuTimes() (busy, total uint64) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	f := strings.Fields(strings.SplitN(string(b), "\n", 2)[0])
	for i, v := range f[1:] {
		n, _ := strconv.ParseUint(v, 10, 64)
		total += n
		if i != 3 && i != 4 { // idle, iowait
			busy += n
		}
	}
	return
}

func rusage() float64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Sec+ru.Stime.Sec) + float64(ru.Utime.Usec+ru.Stime.Usec)/1e6
}

func one(ctx context.Context, url string, c Config, k cfgKey, n, rep, order int, log *slog.Logger) (r Record) {
	r = Record{Mode: k.mode, Jobs: n, Workers: k.workers, Pool: k.pool, Prepared: k.prepared, Batch: k.batch, Writers: k.writers,
		Notify: k.notify, PollMS: float64(k.poll) / 1e6, Repeat: rep, OrderIndex: order, HandlerMS: c.HandlerMS, Activity: map[string]int{}}
	if k.mode == "trickle" {
		r.Rate = c.Rate
	}
	if k.mode == "concurrent" {
		r.EnqBatch, r.Producers = c.EnqBatch, c.Producers
	}
	schema := store.RunSchema("bench")
	r.RunID = schema
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	app := "relayq-bench-" + schema[len(schema)-6:]
	s, err := store.Open(ctx, url, store.Options{Schema: schema, MaxConns: k.pool, AppName: app, NoPrepare: !k.prepared, NoNotify: !k.notify})
	if err != nil {
		r.Error = err.Error()
		return
	}
	defer s.Close()
	defer func() {
		dctx, dc := context.WithTimeout(context.Background(), time.Minute)
		defer dc()
		if err := s.DropSchema(dctx, true); err != nil {
			log.Warn("could not drop bench schema", "schema", schema, "err", err)
		}
	}()
	if _, err := s.Migrate(ctx, 0); err != nil {
		r.Error = err.Error()
		return
	}
	keys, payloads := make([]string, n), make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%d-%d", c.Seed, i)
		if c.HandlerMS > 0 {
			payloads[i] = fmt.Sprintf(`{"i":%d,"sleep_ms":%d}`, i, c.HandlerMS)
		} else {
			payloads[i] = fmt.Sprintf(`{"i":%d}`, i)
		}
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	p, err := worker.New(s, worker.Config{Queues: []string{"bench"}, Concurrency: k.workers, Lease: 30 * time.Second,
		PollInterval: k.poll, NoListen: !k.notify, Logger: quiet, Seed: uint64(c.Seed),
		NoClaimBatch: k.batch != "all", NoCompleteBatch: k.batch == "none", BatchWriters: k.writers},
		map[string]worker.Handler{"bench": demo.Handler(demo.Options{})})
	if err != nil {
		r.Error = err.Error()
		return
	}
	var accepted []int64
	var amu sync.Mutex
	enqueue := func(batch int) error {
		for i := 0; i < n; i += batch {
			j := min(i+batch, n)
			ids, err := s.EnqueueBatch(ctx, "bench", keys[i:j], payloads[i:j])
			if err != nil {
				return err
			}
			amu.Lock()
			accepted = append(accepted, ids...)
			amu.Unlock()
		}
		return nil
	}
	// parallelEnqueue splits the jobs across producers; batch 1 uses the
	// single-row Enqueue an API call runs, including its NOTIFY.
	parallelEnqueue := func(batch, producers int) error {
		var wg sync.WaitGroup
		errs := make(chan error, producers)
		per := (n + producers - 1) / producers
		for w := 0; w < producers; w++ {
			lo, hi := w*per, min((w+1)*per, n)
			if lo >= hi {
				break
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := lo; i < hi; i += batch {
					j := min(i+batch, hi)
					var ids []int64
					if batch == 1 {
						res, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "bench", Key: keys[i], Payload: json.RawMessage(payloads[i])})
						if err != nil {
							errs <- err
							return
						}
						ids = []int64{res.ID}
					} else {
						var err error
						if ids, err = s.EnqueueBatch(ctx, "bench", keys[i:j], payloads[i:j]); err != nil {
							errs <- err
							return
						}
					}
					amu.Lock()
					accepted = append(accepted, ids...)
					amu.Unlock()
				}
			}()
		}
		wg.Wait()
		close(errs)
		return <-errs
	}
	done := func() int { return int(p.Metrics().Finished.Value("bench", "succeeded")) }

	// Sample what bench backends are doing while the clock runs.
	sampleCtx, stopSample := context.WithCancel(ctx)
	defer stopSample()
	var smu sync.Mutex
	var swg sync.WaitGroup
	sampler := func() {
		defer swg.Done()
		mon, err := store.Open(sampleCtx, url, store.Options{Schema: schema, MaxConns: 1, AppName: "relayq-bench-monitor"})
		if err != nil {
			return
		}
		defer mon.Close()
		t := time.NewTicker(50 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-t.C:
			}
			rows, err := mon.DB.QueryContext(sampleCtx, `select coalesce(state,'?') || ':' || coalesce(wait_event_type || '/' || wait_event, 'cpu'), count(*)
from pg_stat_activity where application_name = $1 group by 1`, app)
			if err != nil {
				continue
			}
			for rows.Next() {
				var key string
				var c int
				if rows.Scan(&key, &c) == nil {
					smu.Lock()
					r.Activity[key] += c
					smu.Unlock()
				}
			}
			rows.Close()
		}
	}

	runPool := func() (stop func()) {
		pctx, pc := context.WithCancel(ctx)
		ch := make(chan struct{})
		go func() { p.Run(pctx); close(ch) }()
		return func() { pc(); <-ch }
	}
	waitAll := func() error {
		for done() < n {
			if ctx.Err() != nil {
				return fmt.Errorf("timed out with %d of %d done", done(), n)
			}
			time.Sleep(2 * time.Millisecond)
		}
		return nil
	}

	cpu0 := rusage()
	b0, t0 := cpuTimes()
	switch k.mode {
	case "phased":
		start := time.Now()
		if err := enqueue(500); err != nil {
			r.Error = err.Error()
			return
		}
		r.EnqueueS = time.Since(start).Seconds()
		r.EnqueueRPS = float64(n) / r.EnqueueS
		cpu0 = rusage()
		b0, t0 = cpuTimes()
		st0 := s.DB.Stats()
		swg.Add(1)
		go sampler()
		start = time.Now()
		stop := runPool()
		err := waitAll()
		r.DrainS = time.Since(start).Seconds()
		st1 := s.DB.Stats()
		stopSample()
		stop()
		if err != nil {
			r.Error = err.Error()
		}
		r.DrainRPS = float64(n) / r.DrainS
		r.ClaimStmts = int64(p.Metrics().Statements.Value("claim"))
		r.CompleteStmts = int64(p.Metrics().Statements.Value("complete"))
		r.PoolWaitCount = st1.WaitCount - st0.WaitCount
		r.PoolWaitMS = float64(st1.WaitDuration-st0.WaitDuration) / 1e6
	case "concurrent":
		st0 := s.DB.Stats()
		stop := runPool()
		swg.Add(1)
		go sampler()
		start := time.Now()
		eerr := parallelEnqueue(c.EnqBatch, c.Producers)
		r.EnqueueS = time.Since(start).Seconds()
		r.EnqueueRPS = float64(n) / r.EnqueueS
		err := waitAll()
		r.E2ES = time.Since(start).Seconds()
		st1 := s.DB.Stats()
		stopSample()
		stop()
		if eerr != nil {
			err = eerr
		}
		if err != nil {
			r.Error = err.Error()
		}
		r.E2ERPS = float64(n) / r.E2ES
		r.PoolWaitCount = st1.WaitCount - st0.WaitCount
		r.PoolWaitMS = float64(st1.WaitDuration-st0.WaitDuration) / 1e6
	case "trickle":
		// Low load: one job at a time at a fixed rate, so queue wait shows how
		// fast an idle worker notices new work, and claim statements show how
		// much polling costs the database while nothing is due.
		stop := runPool()
		time.Sleep(time.Second) // slots have polled once and are idle
		swg.Add(1)
		go sampler()
		claims0 := p.Metrics().Statements.Value("claim")
		start := time.Now()
		tick := time.NewTicker(time.Second / time.Duration(c.Rate))
		var eerr error
		for i := 0; i < n && eerr == nil; i++ {
			if i > 0 {
				<-tick.C
			}
			res, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "bench", Key: keys[i], Payload: json.RawMessage(payloads[i])})
			if err != nil {
				eerr = err
				break
			}
			amu.Lock()
			accepted = append(accepted, res.ID)
			amu.Unlock()
		}
		tick.Stop()
		r.EnqueueS = time.Since(start).Seconds()
		r.EnqueueRPS = float64(n) / r.EnqueueS
		err := waitAll()
		r.E2ES = time.Since(start).Seconds()
		stopSample()
		stop()
		if eerr != nil {
			err = eerr
		}
		if err != nil {
			r.Error = err.Error()
		}
		r.E2ERPS = float64(n) / r.E2ES
		r.ClaimStmts = int64(p.Metrics().Statements.Value("claim") - claims0)
		r.CompleteStmts = int64(p.Metrics().Statements.Value("complete"))
	}
	swg.Wait()
	r.ClientCPUS = rusage() - cpu0
	b1, t1 := cpuTimes()
	if t1 > t0 {
		r.MachineBusyPct = 100 * float64(b1-b0) / float64(t1-t0)
	}
	r.StaleAcks = p.Metrics().StaleAcks.Value("bench")

	qctx, qc := context.WithTimeout(context.Background(), 2*time.Minute)
	defer qc()
	var p50, p95, p99, maxAge float64
	s.DB.QueryRowContext(qctx, `select count(*),
 coalesce(percentile_cont(.5) within group (order by extract(epoch from started_at-eligible_at)),0),
 coalesce(percentile_cont(.95) within group (order by extract(epoch from started_at-eligible_at)),0),
 coalesce(percentile_cont(.99) within group (order by extract(epoch from started_at-eligible_at)),0),
 coalesce(max(extract(epoch from started_at-eligible_at)),0) from job_attempts`).Scan(&r.WaitSamples, &p50, &p95, &p99, &maxAge)
	r.WaitP50MS, r.MaxAgeMS = p50*1000, maxAge*1000
	if r.WaitSamples >= 20 {
		v := p95 * 1000
		r.WaitP95MS = &v
	}
	if r.WaitSamples >= 100 {
		v := p99 * 1000
		r.WaitP99MS = &v
	}
	s.DB.QueryRowContext(qctx, `select count(*) from job_events where kind='lease_expired'`).Scan(&r.LeaseExpired)
	s.DB.QueryRowContext(qctx, `select coalesce(sum(attempt_seq),0), coalesce(sum(greatest(attempt_seq-1,0)),0) from jobs`).Scan(&r.Attempts, &r.Retries)
	s.DB.QueryRowContext(qctx, `select count(*) from receipts`).Scan(&r.Receipts)
	r.Accepted = len(accepted)
	counts, err := s.StatusCounts(qctx, accepted)
	if err == nil {
		r.Succeeded = counts[store.Succeeded]
	}
	r.Valid = r.Error == "" && r.Accepted == n && r.Succeeded == n && r.Receipts == n && r.Attempts == n+r.Retries
	return r
}

// ReadRecords loads a runs.jsonl file (used by tests).
func ReadRecords(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Record
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r Record
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].OrderIndex < out[j].OrderIndex })
	return out, sc.Err()
}
