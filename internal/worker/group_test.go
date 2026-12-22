package worker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Every caller gets the result for its own input, no request is lost or
// answered twice, batches never exceed max, and concurrent callers really are
// batched together while a write is in flight.
func TestGroupBatchesConcurrentCallers(t *testing.T) {
	var writes, biggest atomic.Int64
	seen := sync.Map{}
	g := &group[int, int]{max: 8, par: 1, write: func(b []*groupReq[int, int]) {
		writes.Add(1)
		if n := int64(len(b)); n > biggest.Load() {
			biggest.Store(n)
		}
		if len(b) > 8 {
			t.Errorf("batch of %d exceeds max", len(b))
		}
		time.Sleep(time.Millisecond) // a statement in flight, so others queue up
		for _, r := range b {
			if _, dup := seen.LoadOrStore(r.in, true); dup {
				t.Errorf("input %d written twice", r.in)
			}
			r.out = r.in * 10
		}
	}}
	const callers, each = 32, 50
	var wg sync.WaitGroup
	for c := 0; c < callers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				in := c*each + i
				if out, err := g.do(in); err != nil || out != in*10 {
					t.Errorf("input %d: got %d, %v", in, out, err)
				}
			}
		}()
	}
	wg.Wait()
	n := 0
	seen.Range(func(_, _ any) bool { n++; return true })
	if n != callers*each {
		t.Fatalf("wrote %d of %d inputs", n, callers*each)
	}
	if writes.Load() >= callers*each || biggest.Load() < 2 {
		t.Fatalf("no batching: %d writes for %d inputs, biggest batch %d", writes.Load(), callers*each, biggest.Load())
	}
	t.Logf("%d inputs in %d writes, biggest batch %d", callers*each, writes.Load(), biggest.Load())
	if g.active != 0 || len(g.pending) != 0 {
		t.Fatal("group left busy")
	}
}

// An idle group writes a lone request at once, alone.
func TestGroupWritesAloneWhenIdle(t *testing.T) {
	var sizes []int
	g := &group[int, int]{max: 8, par: 1, write: func(b []*groupReq[int, int]) {
		sizes = append(sizes, len(b))
		for _, r := range b {
			r.out = r.in
		}
	}}
	for i := 0; i < 3; i++ {
		if out, _ := g.do(i); out != i {
			t.Fatal(out)
		}
	}
	if len(sizes) != 3 || sizes[0] != 1 || sizes[2] != 1 {
		t.Fatal(sizes)
	}
}

// With par > 1, up to par batches are written at once and never more.
func TestGroupLimitsBatchesInFlight(t *testing.T) {
	var cur, peak atomic.Int64
	g := &group[int, int]{max: 4, par: 3, write: func(b []*groupReq[int, int]) {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		cur.Add(-1)
		for _, r := range b {
			r.out = r.in
		}
	}}
	var wg sync.WaitGroup
	for c := 0; c < 24; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if out, _ := g.do(c*100 + i); out != c*100+i {
					t.Errorf("wrong result %d", out)
				}
			}
		}()
	}
	wg.Wait()
	if p := peak.Load(); p > 3 || p < 2 {
		t.Fatalf("peak batches in flight %d, want 2..3", p)
	}
	if g.active != 0 || len(g.pending) != 0 {
		t.Fatal("group left busy")
	}
}
