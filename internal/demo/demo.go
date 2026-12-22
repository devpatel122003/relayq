// Package demo is the synthetic receipt handler used by the demo, tests and
// benchmark. It never touches anything outside the receipts table.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/devpatel122003/relayq/internal/worker"
)

// Crash points.
const (
	BeforeReceipt = "before-receipt"
	AfterReceipt  = "after-receipt"
)

// ParseCrash accepts the original CRASH=before|after values too.
func ParseCrash(s string) (string, error) {
	switch s {
	case "":
		return "", nil
	case "before", BeforeReceipt:
		return BeforeReceipt, nil
	case "after", AfterReceipt:
		return AfterReceipt, nil
	}
	return "", fmt.Errorf("unknown crash point %q (want before-receipt or after-receipt)", s)
}

// Options configures Handler.
type Options struct {
	// Crash fires once, at the named point of the first job this process handles.
	Crash string
	// CrashFn is called at the crash point. Default: exit status 42 with no
	// cleanup, no acknowledgement and no lease release.
	CrashFn func(point string, j *worker.Job)
}

type payload struct {
	SleepMS int `json:"sleep_ms"`
}

// Handler returns the receipt handler. Payloads:
//
//	"poison"           retryable failure every time (ends dead at the cap)
//	"invalid"          permanent failure (dead after one attempt)
//	{"sleep_ms": N}    cooperative sleep with progress, then a receipt
//	anything else      write the receipt for queue/key
func Handler(o Options) worker.Handler {
	if o.CrashFn == nil {
		o.CrashFn = func(point string, j *worker.Job) {
			fmt.Fprintf(os.Stderr, "demo: crashing at %s (job %d attempt %d)\n", point, j.ID, j.AttemptSeq)
			os.Exit(42)
		}
	}
	var fired atomic.Bool
	crash := func(point string, j *worker.Job) {
		if o.Crash == point && !fired.Swap(true) {
			o.CrashFn(point, j)
		}
	}
	return func(ctx context.Context, j *worker.Job) error {
		switch string(j.Payload) {
		case `"poison"`:
			return errors.New("poison payload: always fails")
		case `"invalid"`:
			return worker.Permanent(errors.New("invalid payload"))
		}
		var p payload
		if json.Unmarshal(j.Payload, &p) == nil && p.SleepMS > 0 {
			end := time.Now().Add(time.Duration(p.SleepMS) * time.Millisecond)
			done := time.NewTimer(time.Until(end))
			defer done.Stop()
			tick := time.NewTicker(250 * time.Millisecond)
			defer tick.Stop()
		sleep:
			for {
				select {
				case <-ctx.Done():
					return fmt.Errorf("stopped early: %w", context.Cause(ctx))
				case <-done.C:
					break sleep
				case <-tick.C:
					left := time.Until(end).Milliseconds()
					_ = j.Progress(ctx, map[string]int64{"remaining_ms": max(left, 0)})
				}
			}
		}
		crash(BeforeReceipt, j)
		if _, err := j.Store().WriteReceipt(ctx, j.Lease); err != nil {
			return err
		}
		crash(AfterReceipt, j)
		return nil
	}
}
