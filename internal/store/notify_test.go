package store

import (
	"sync"
	"testing"
	"time"
)

// One enqueue per window carries the NOTIFY; the rest of the window is
// covered by a single later notification that wakes every slot.
func TestNotifierLimitsNotifications(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	n := &notifier{every: 200 * time.Millisecond, last: map[string]time.Time{}, pending: map[string]bool{},
		send: func(p string) { mu.Lock(); sent = append(sent, p); mu.Unlock() }}
	if !n.take("q") {
		t.Fatal("first enqueue should notify itself")
	}
	for i := 0; i < 10; i++ {
		if n.take("q") {
			t.Fatalf("enqueue %d inside the window notified itself", i)
		}
		n.later("q")
	}
	if !n.take("other") {
		t.Fatal("windows are per queue")
	}
	time.Sleep(260 * time.Millisecond) // the later notification fires at about 200 ms
	mu.Lock()
	got := append([]string(nil), sent...)
	mu.Unlock()
	if len(got) != 1 || got[0] != "q *" {
		t.Fatalf("later notifications: %v, want exactly one \"q *\"", got)
	}
	if n.take("q") {
		t.Fatal("the later notification starts a new window")
	}
	off := &notifier{every: -1}
	if !off.take("q") || !off.take("q") {
		t.Fatal("negative every: every enqueue notifies")
	}
}
