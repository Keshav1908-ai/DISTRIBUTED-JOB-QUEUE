package domain

import (
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"testing"
)

func TestTransitions(t *testing.T) {
	legal := []struct{ from, to Status }{
		{StatusCreated, StatusQueued},
		{StatusCreated, StatusScheduled},
		{StatusScheduled, StatusQueued},
		{StatusQueued, StatusProcessing},
		{StatusProcessing, StatusCompleted},
		{StatusProcessing, StatusRetrying},
		{StatusRetrying, StatusQueued},
		{StatusProcessing, StatusDeadLetter},
		{StatusProcessing, StatusQueued}, // lease recovery
		{StatusDeadLetter, StatusQueued}, // DLQ retry
		{StatusFailed, StatusQueued},
		{StatusQueued, StatusCancelled},
	}
	for _, c := range legal {
		if err := ValidateTransition(c.from, c.to); err != nil {
			t.Errorf("%s -> %s should be legal: %v", c.from, c.to, err)
		}
	}

	illegal := []struct{ from, to Status }{
		{StatusCompleted, StatusQueued}, // a completed job must never re-queue
		{StatusCompleted, StatusProcessing},
		{StatusCancelled, StatusQueued},
		{StatusQueued, StatusCompleted}, // must pass through PROCESSING
		{StatusScheduled, StatusProcessing},
		{StatusRetrying, StatusProcessing},
		{StatusQueued, StatusQueued},
	}
	for _, c := range illegal {
		err := ValidateTransition(c.from, c.to)
		if err == nil {
			t.Errorf("%s -> %s should be rejected", c.from, c.to)
			continue
		}
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("error should match ErrInvalidTransition: %v", err)
		}
	}
}

func TestEveryStatusHasTransitionEntry(t *testing.T) {
	for _, s := range AllStatuses {
		if !s.Valid() {
			t.Errorf("%s missing from transition table", s)
		}
	}
	if Status("BOGUS").Valid() {
		t.Error("unknown status reported valid")
	}
}

func TestTerminalStatesHaveNoAutomaticExits(t *testing.T) {
	// Terminal states may only go back to QUEUED (operator retry), never to
	// PROCESSING or anything else.
	for _, s := range AllStatuses {
		if !s.Terminal() {
			continue
		}
		for _, to := range AllStatuses {
			if CanTransition(s, to) && to != StatusQueued {
				t.Errorf("terminal %s may reach %s", s, to)
			}
		}
	}
}

func TestSourcesOf(t *testing.T) {
	got := SourcesOf(StatusCancelled)
	want := []Status{StatusCreated, StatusScheduled, StatusQueued, StatusProcessing, StatusRetrying}
	sortS := func(s []Status) { sort.Slice(s, func(i, j int) bool { return s[i] < s[j] }) }
	sortS(got)
	sortS(want)
	if len(got) != len(want) {
		t.Fatalf("SourcesOf(CANCELLED) = %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("SourcesOf(CANCELLED) = %v, want %v", got, want)
		}
	}
}

func TestPriorityParseAndJSON(t *testing.T) {
	for _, p := range AllPriorities {
		got, err := ParsePriority(p.String())
		if err != nil || got != p {
			t.Errorf("round trip %v: got %v, %v", p, got, err)
		}
	}
	if p, _ := ParsePriority(""); p != PriorityNormal {
		t.Errorf("empty priority = %v, want normal", p)
	}
	if p, _ := ParsePriority(" HIGH "); p != PriorityHigh {
		t.Errorf("case-insensitive parse failed: %v", p)
	}
	if _, err := ParsePriority("urgent"); err == nil {
		t.Error("unknown priority accepted")
	}
	if !(PriorityCritical < PriorityHigh && PriorityHigh < PriorityNormal && PriorityNormal < PriorityLow) {
		t.Error("priority ranks must sort most-urgent first")
	}

	b, _ := json.Marshal(struct{ P Priority }{PriorityCritical})
	if string(b) != `{"P":"critical"}` {
		t.Errorf("marshal = %s", b)
	}
	var v struct{ P Priority }
	if err := json.Unmarshal([]byte(`{"P":"low"}`), &v); err != nil || v.P != PriorityLow {
		t.Errorf("unmarshal = %v, %v", v.P, err)
	}
}

func TestNewIDUniqueAndSortable(t *testing.T) {
	const n = 2000
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); ids[i] = NewID("job") }(i)
	}
	wg.Wait()
	seen := make(map[string]bool, n)
	for _, id := range ids {
		if len(id) != len("job_")+26 {
			t.Fatalf("bad id length: %q", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
	a := newULID(mustTime("2026-01-01T00:00:00Z"))
	b := newULID(mustTime("2026-01-01T00:00:01Z"))
	if !(a[:10] < b[:10]) {
		t.Errorf("ULID time prefix not sortable: %s vs %s", a, b)
	}
}
