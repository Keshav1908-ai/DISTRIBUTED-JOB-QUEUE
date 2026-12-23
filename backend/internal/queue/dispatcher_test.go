package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"queueflow/internal/domain"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ref(id, q string, p domain.Priority, readyOffset time.Duration) domain.JobRef {
	return domain.JobRef{ID: id, QueueID: q, Priority: p, ReadyAt: t0.Add(readyOffset)}
}

func popN(t *testing.T, d *Dispatcher, n int) []string {
	t.Helper()
	var out []string
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		r, err := d.Pop(ctx)
		cancel()
		if err != nil {
			t.Fatalf("pop %d: %v", i, err)
		}
		out = append(out, r.ID)
		d.Done(r)
	}
	return out
}

func TestStrictPriorityThenFIFO(t *testing.T) {
	d := NewDispatcher(Config{})
	d.UpsertQueue(domain.Queue{ID: "q", Status: domain.QueueActive, PriorityPolicy: domain.PolicyStrict})
	d.Push(ref("low", "q", domain.PriorityLow, 0))
	d.Push(ref("n2", "q", domain.PriorityNormal, 2*time.Second))
	d.Push(ref("n1", "q", domain.PriorityNormal, time.Second))
	d.Push(ref("crit", "q", domain.PriorityCritical, 9*time.Second))
	d.Push(ref("high", "q", domain.PriorityHigh, 5*time.Second))
	got := fmt.Sprint(popN(t, d, 5))
	if want := "[crit high n1 n2 low]"; got != want {
		t.Fatalf("order %s, want %s", got, want)
	}
}

func TestAgingPreventsStarvation(t *testing.T) {
	d := NewDispatcher(Config{AgingInterval: 10 * time.Second})
	d.UpsertQueue(domain.Queue{ID: "q", Status: domain.QueueActive, PriorityPolicy: domain.PolicyAging})
	// The low job became ready 40s before a stream of critical jobs: it has
	// waited more than 3 intervals longer, so it must not be starved.
	d.Push(ref("old-low", "q", domain.PriorityLow, 0))
	for i := 0; i < 5; i++ {
		d.Push(ref(fmt.Sprintf("crit-%d", i), "q", domain.PriorityCritical, 40*time.Second+time.Duration(i)*time.Second))
	}
	if first := popN(t, d, 1)[0]; first != "old-low" {
		t.Fatalf("aged job should run first, got %s", first)
	}
	// A recent low job does not jump ahead of critical work.
	d.Push(ref("new-low", "q", domain.PriorityLow, 44*time.Second))
	if next := popN(t, d, 1)[0]; next != "crit-0" {
		t.Fatalf("fresh low job jumped the queue: %s", next)
	}
}

func TestWeightedShares(t *testing.T) {
	d := NewDispatcher(Config{})
	d.UpsertQueue(domain.Queue{ID: "q", Status: domain.QueueActive, PriorityPolicy: domain.PolicyWeighted})
	for i := 0; i < 100; i++ {
		for _, p := range domain.AllPriorities {
			d.Push(ref(fmt.Sprintf("%s-%03d", p, i), "q", p, time.Duration(i)))
		}
	}
	counts := map[byte]int{}
	for _, id := range popN(t, d, 150) {
		counts[id[0]]++ // c, h, n, l
	}
	// 8:4:2:1 of 150 = 80, 40, 20, 10.
	if counts['c'] != 80 || counts['h'] != 40 || counts['n'] != 20 || counts['l'] != 10 {
		t.Fatalf("weighted shares = %v", counts)
	}
}

func TestPauseConcurrencyAndRoundRobin(t *testing.T) {
	d := NewDispatcher(Config{})
	d.UpsertQueue(domain.Queue{ID: "a", Status: domain.QueueActive, PriorityPolicy: domain.PolicyStrict, MaxConcurrency: 1})
	d.UpsertQueue(domain.Queue{ID: "b", Status: domain.QueuePaused, PriorityPolicy: domain.PolicyStrict})
	d.Push(ref("a1", "a", domain.PriorityNormal, 0))
	d.Push(ref("a2", "a", domain.PriorityNormal, 1))
	d.Push(ref("b1", "b", domain.PriorityCritical, 0))

	ctx := context.Background()
	r1, _ := d.Pop(ctx)
	if r1.ID != "a1" {
		t.Fatalf("got %s", r1.ID)
	}
	// a is at max concurrency and b is paused: Pop must block.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	if _, err := d.Pop(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected block, got %v", err)
	}
	cancel()

	// Resuming b wakes a blocked Pop.
	got := make(chan string, 1)
	go func() { r, _ := d.Pop(ctx); got <- r.ID }()
	time.Sleep(20 * time.Millisecond)
	d.UpsertQueue(domain.Queue{ID: "b", Status: domain.QueueActive, PriorityPolicy: domain.PolicyStrict})
	select {
	case id := <-got:
		if id != "b1" {
			t.Fatalf("got %s", id)
		}
	case <-time.After(time.Second):
		t.Fatal("resume did not wake Pop")
	}
	// Releasing a1 frees a's slot.
	d.Done(r1)
	if r, _ := d.Pop(ctx); r.ID != "a2" {
		t.Fatalf("got %s", r.ID)
	}
}

func TestRateLimit(t *testing.T) {
	d := NewDispatcher(Config{})
	d.UpsertQueue(domain.Queue{ID: "q", Status: domain.QueueActive, PriorityPolicy: domain.PolicyStrict, RateLimitPerSec: 20})
	for i := 0; i < 30; i++ {
		d.Push(ref(fmt.Sprintf("j%02d", i), "q", domain.PriorityNormal, time.Duration(i)))
	}
	start := time.Now()
	popN(t, d, 30)
	// Burst of 20, then 10 more at 20/s ≈ 0.5s.
	if el := time.Since(start); el < 400*time.Millisecond || el > 2*time.Second {
		t.Fatalf("30 pops at 20/s took %s", el)
	}
}

func TestDedupRemoveAndBuffer(t *testing.T) {
	d := NewDispatcher(Config{MaxBuffered: 2})
	if !d.Push(ref("x", "q", domain.PriorityNormal, 0)) || !d.Push(ref("x", "q", domain.PriorityNormal, 0)) {
		t.Fatal("push")
	}
	if s := d.Stats(); s.Buffered != 1 {
		t.Fatalf("duplicate push buffered twice: %+v", s)
	}
	d.Push(ref("y", "q", domain.PriorityNormal, 1))
	if d.Push(ref("z", "q", domain.PriorityNormal, 2)) {
		t.Fatal("buffer limit not enforced")
	}
	if !d.Remove("x") || d.Remove("x") {
		t.Fatal("remove")
	}
	r, _ := d.Pop(context.Background())
	// An in-flight job cannot be re-buffered (reconcile may see it still QUEUED).
	d.Push(r)
	if s := d.Stats(); s.Buffered != 0 || s.InFlight != 1 {
		t.Fatalf("in-flight job re-buffered: %+v", s)
	}
	d.DeleteQueue("q")
	if s := d.Stats(); len(s.Queues) != 0 {
		t.Fatalf("queue not deleted: %+v", s)
	}
}

// Many concurrent poppers must never receive the same job twice.
func TestConcurrentPopUnique(t *testing.T) {
	d := NewDispatcher(Config{AgingInterval: time.Second})
	const n = 5000
	var (
		mu   sync.Mutex
		seen = map[string]int{}
		wg   sync.WaitGroup
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				r, err := d.Pop(ctx)
				if err != nil {
					return
				}
				mu.Lock()
				seen[r.ID]++
				done := len(seen) == n
				mu.Unlock()
				d.Done(r)
				if done {
					cancel()
				}
			}
		}()
	}
	for i := 0; i < n; i++ {
		d.Push(ref(fmt.Sprint(i), fmt.Sprint("q", i%7), domain.AllPriorities[i%4], time.Duration(i)))
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("popped %d unique of %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("job %s popped %d times", id, c)
		}
	}
}
