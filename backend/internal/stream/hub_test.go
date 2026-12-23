package stream

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/logging"
	"queueflow/internal/store/sqlite"
)

func openDB(t *testing.T) *sqlite.DB {
	t.Helper()
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "stream.db"), sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func appendEv(t *testing.T, db *sqlite.DB, typ string) domain.Event {
	t.Helper()
	ev, err := db.AppendEvent(context.Background(), domain.Event{Component: "test", Type: typ, Message: typ})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func recv(t *testing.T, s *Subscriber, event string) Message {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case m := <-s.C:
			if m.Event == event {
				return m
			}
		case <-deadline:
			t.Fatalf("no %q message", event)
		}
	}
}

func TestHubTailsEventsAndSendsStats(t *testing.T) {
	db := openDB(t)
	appendEv(t, db, "old.event") // before the hub starts: history, not streamed
	h := New(Config{PollInterval: 20 * time.Millisecond, StatsInterval: 50 * time.Millisecond}, db,
		func(context.Context) (any, error) { return map[string]int{"pending": 7}, nil }, logging.Discard())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	time.Sleep(50 * time.Millisecond)

	sub, backlog, err := h.Subscribe(ctx, 0)
	if err != nil || len(backlog) != 0 {
		t.Fatalf("subscribe: %v backlog=%d", err, len(backlog))
	}
	defer h.Unsubscribe(sub)
	want := appendEv(t, db, "job.completed")
	m := recv(t, sub, "event")
	var got domain.Event
	if err := json.Unmarshal(m.Data, &got); err != nil || got.ID != want.ID || m.ID != want.ID || got.Type != "job.completed" {
		t.Fatalf("event frame: %+v %s %v", m, m.Data, err)
	}
	st := recv(t, sub, "stats")
	if string(st.Data) != `{"pending":7}` {
		t.Fatalf("stats frame: %s", st.Data)
	}
	if h.Stats().Subscribers != 1 {
		t.Fatal("subscriber not counted")
	}
}

func TestHubBackfillsFromLastEventID(t *testing.T) {
	db := openDB(t)
	h := New(Config{}, db, nil, logging.Discard())
	first := appendEv(t, db, "a")
	appendEv(t, db, "b")
	appendEv(t, db, "c")
	sub, backlog, err := h.Subscribe(context.Background(), first.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Unsubscribe(sub)
	if len(backlog) != 2 || backlog[0].ID != first.ID+1 || backlog[1].ID != first.ID+2 {
		t.Fatalf("backlog: %+v", backlog)
	}
}

func TestSlowSubscriberIsDropped(t *testing.T) {
	db := openDB(t)
	h := New(Config{PollInterval: 10 * time.Millisecond, Buffer: 2}, db, nil, logging.Discard())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	time.Sleep(30 * time.Millisecond)
	slow, _, _ := h.Subscribe(ctx, 0)
	fast, _, _ := h.Subscribe(ctx, 0)
	defer h.Unsubscribe(fast)
	go func() { // fast reader drains
		for {
			select {
			case <-fast.C:
			case <-ctx.Done():
				return
			}
		}
	}()
	for i := 0; i < 10; i++ {
		appendEv(t, db, "burst")
	}
	select {
	case <-slow.Done:
	case <-time.After(3 * time.Second):
		t.Fatalf("slow subscriber was not dropped: stats=%+v buffered=%d", h.Stats(), len(slow.C))
	}
	select {
	case <-fast.Done:
		t.Fatal("fast subscriber dropped")
	default:
	}
	if h.Stats().Dropped != 1 {
		t.Fatalf("dropped=%d", h.Stats().Dropped)
	}
}
