package queue

import (
	"context"
	"strconv"
	"testing"
	"time"

	"queueflow/internal/domain"
)

// BenchmarkPushPop measures one job through the in-memory dispatcher
// (push, priority selection, pop, done) with 1,000 jobs already waiting.
func BenchmarkPushPop(b *testing.B) {
	for _, policy := range []domain.PriorityPolicy{domain.PolicyStrict, domain.PolicyAging, domain.PolicyWeighted} {
		b.Run(string(policy), func(b *testing.B) {
			d := NewDispatcher(Config{})
			d.UpsertQueue(domain.Queue{ID: "q", Name: "q", Status: domain.QueueActive, PriorityPolicy: policy})
			ctx := context.Background()
			for i := 0; i < 1000; i++ {
				d.Push(ref("w"+strconv.Itoa(i), "q", domain.AllPriorities[i%4], time.Duration(i)*time.Millisecond))
			}
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				d.Push(ref("j"+strconv.Itoa(i), "q", domain.AllPriorities[i%4], time.Duration(i)*time.Millisecond))
				r, err := d.Pop(ctx)
				if err != nil {
					b.Fatal(err)
				}
				d.Done(r)
			}
		})
	}
}
