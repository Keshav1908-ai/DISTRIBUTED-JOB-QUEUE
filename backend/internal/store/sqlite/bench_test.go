package sqlite

import (
	"context"
	"fmt"
	"testing"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

// BenchmarkCreateJob measures a durable submission: one write transaction
// inserting the job and its job.created event.
func BenchmarkCreateJob(b *testing.B) {
	db := openTest(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		j := newJob("bench", domain.PriorityNormal)
		if _, _, err := db.CreateJob(ctx, j, created(j.ID)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClaimAndFinish measures the worker's write path for one job: a
// compare-and-set claim (opening an attempt) and a fenced acknowledgement.
func BenchmarkClaimAndFinish(b *testing.B) {
	db := openTest(b)
	ctx := context.Background()
	registerWorker(b, db, "w1")
	ids := make([]string, 0, 1024)
	refill := func() {
		ids = ids[:0]
		for i := 0; i < 1024; i++ {
			j := newJob("bench", domain.PriorityNormal)
			if _, _, err := db.CreateJob(ctx, j, nil); err != nil {
				b.Fatal(err)
			}
			ids = append(ids, j.ID)
		}
	}
	refill()
	b.ReportAllocs()
	b.ResetTimer()
	n := 0
	for b.Loop() {
		if n == len(ids) {
			b.StopTimer()
			refill()
			n = 0
			b.StartTimer()
		}
		id := ids[n]
		n++
		tok := fmt.Sprintf("T%d", n)
		if _, err := db.ClaimJob(ctx, id, lease("w1", tok)); err != nil {
			b.Fatal(err)
		}
		if _, err := db.FinishAttempt(ctx, store.Finish{JobID: id, Token: tok, To: domain.StatusCompleted,
			Attempt: domain.AttemptSucceeded, Event: domain.Event{Component: "worker", Type: "job.completed", Message: "done"}}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCreateJobParallel shows the single-writer ceiling: parallel
// submitters serialise on SQLite's one write lock.
func BenchmarkCreateJobParallel(b *testing.B) {
	db := openTest(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.SetParallelism(4)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			j := newJob("bench", domain.PriorityNormal)
			if _, _, err := db.CreateJob(ctx, j, created(j.ID)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
