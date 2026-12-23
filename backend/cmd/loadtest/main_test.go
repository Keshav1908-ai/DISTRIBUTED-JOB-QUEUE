package main

import (
	"testing"
	"time"
)

func TestPercentilesAreNearestRank(t *testing.T) {
	v := make([]float64, 100)
	for i := range v {
		v[i] = float64(100 - i) // unsorted input: 100..1
	}
	d := distOf(v)
	if d.Count != 100 || d.P50 != 50 || d.P95 != 95 || d.P99 != 99 || d.Max != 100 || d.Mean != 50.5 {
		t.Fatalf("dist: %+v", d)
	}
	if v[0] != 100 {
		t.Fatal("distOf must not reorder the caller's slice")
	}
	if one := distOf([]float64{7}); one.P50 != 7 || one.P99 != 7 {
		t.Fatalf("single value: %+v", one)
	}
	if empty := distOf(nil); empty.Count != 0 {
		t.Fatalf("empty: %+v", empty)
	}
}

func TestSummarise(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(ms int) *time.Time { v := t0.Add(time.Duration(ms) * time.Millisecond); return &v }
	rows := []jobRow{
		{Priority: "high", Status: "COMPLETED", Attempts: 1, CreatedAt: t0, StartedAt: at(10), CompletedAt: at(20)},
		{Priority: "low", Status: "COMPLETED", Attempts: 2, CreatedAt: *at(100), StartedAt: at(300), CompletedAt: at(1000)},
		{Priority: "low", Status: "DEAD_LETTER", Attempts: 4, CreatedAt: *at(200), StartedAt: at(250), CompletedAt: at(900)},
		{Priority: "low", Status: "QUEUED", CreatedAt: *at(300)},
	}
	r := &Result{ByPriority: map[string]Dist{}}
	summarise(r, rows)
	if r.Completed != 2 || r.Failed != 1 || r.Lost != 1 || r.Retried != 2 {
		t.Fatalf("counts: %+v", r)
	}
	if r.DrainSecs != 1 || r.Throughput != 3 {
		t.Fatalf("drain %v throughput %v", r.DrainSecs, r.Throughput)
	}
	if r.EndToEnd.Count != 2 || r.EndToEnd.Max != 900 || r.Wait.Count != 3 {
		t.Fatalf("e2e %+v wait %+v", r.EndToEnd, r.Wait)
	}
	if r.ByPriority["high"].P50 != 10 || r.ByPriority["low"].Count != 2 {
		t.Fatalf("by priority: %+v", r.ByPriority)
	}
}

func TestValidate(t *testing.T) {
	ok := config{N: 1, Conc: 1, Priorities: []string{"low"}}
	if err := ok.validate(); err != nil {
		t.Fatal(err)
	}
	bad := ok
	bad.Priorities = []string{"urgent"}
	if bad.validate() == nil {
		t.Fatal("unknown priority accepted")
	}
	bad = ok
	bad.FailRate = 2
	if bad.validate() == nil {
		t.Fatal("fail rate 2 accepted")
	}
}
