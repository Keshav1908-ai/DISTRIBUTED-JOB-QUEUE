// Package stream fans system events out to dashboard clients over
// Server-Sent Events.
//
// The events table is the bus: the hub tails it by ID, so events written by
// standalone worker processes reach the dashboard too, and a reconnecting
// client resumes from Last-Event-ID without gaps (within the backfill cap).
package stream

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

// Message is one SSE frame.
type Message struct {
	ID    int64  // 0 = no id line (stats snapshots)
	Event string // SSE event name
	Data  []byte
}

// SnapshotFunc returns the periodic "stats" payload.
type SnapshotFunc func(ctx context.Context) (any, error)

type Config struct {
	PollInterval  time.Duration // events tail (default 250ms)
	StatsInterval time.Duration // stats snapshot (default 2s)
	Buffer        int           // per-subscriber channel (default 256)
	Backfill      int           // max events replayed on reconnect (default 500)
}

type Hub struct {
	cfg      Config
	events   store.EventRepository
	snapshot SnapshotFunc
	log      *slog.Logger

	mu      sync.Mutex
	subs    map[*Subscriber]struct{}
	lastID  atomic.Int64
	dropped int64
}

type Subscriber struct {
	C chan Message
	// Done is closed when the hub drops a slow subscriber.
	Done chan struct{}
	once sync.Once
	// after is the newest event the client already has (set before the
	// subscriber is registered, read-only afterwards). Live events at or
	// below it are skipped: no history flood, no backlog duplicates.
	after int64
}

func (s *Subscriber) kill() { s.once.Do(func() { close(s.Done) }) }

func New(cfg Config, events store.EventRepository, snapshot SnapshotFunc, log *slog.Logger) *Hub {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = 2 * time.Second
	}
	if cfg.Buffer <= 0 {
		cfg.Buffer = 256
	}
	if cfg.Backfill <= 0 {
		cfg.Backfill = 500
	}
	return &Hub{cfg: cfg, events: events, snapshot: snapshot, log: log, subs: map[*Subscriber]struct{}{}}
}

// Run tails events and emits snapshots until ctx ends.
func (h *Hub) Run(ctx context.Context) {
	// Start at the newest event (history is served by /events), unless a
	// client already subscribed: then nothing written since may be skipped.
	h.skipToHead(ctx)
	poll := time.NewTicker(h.cfg.PollInterval)
	stats := time.NewTicker(h.cfg.StatsInterval)
	defer poll.Stop()
	defer stats.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			if h.count() > 0 {
				h.tail(ctx)
			} else {
				h.skipToHead(ctx)
			}
		case <-stats.C:
			if h.count() > 0 && h.snapshot != nil {
				h.emitStats(ctx)
			}
		}
	}
}

func (h *Hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// skipToHead keeps lastID current while nobody listens, so the first
// subscriber does not receive a flood of old events. If someone subscribed
// while the query ran, the cursor is left alone: events written meanwhile
// may be theirs (re-delivery is harmless, clients dedupe by ID; loss is not).
func (h *Hub) skipToHead(ctx context.Context) {
	evs, err := h.events.ListEvents(ctx, store.EventFilter{Limit: 1})
	if err != nil || len(evs) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.subs) == 0 {
		h.lastID.Store(evs[0].ID)
	}
}

func (h *Hub) tail(ctx context.Context) {
	for i := 0; i < 10; i++ { // at most 10 pages per tick
		evs, err := h.events.ListEvents(ctx, store.EventFilter{AfterID: h.lastID.Load(), Ascending: true, Limit: 200})
		if err != nil {
			if ctx.Err() == nil {
				h.log.Warn("event stream tail failed", "error", err)
			}
			return
		}
		batch := make([]Message, len(evs))
		for i, ev := range evs {
			batch[i] = encodeEvent(ev)
		}
		if len(evs) > 0 {
			h.lastID.Store(evs[len(evs)-1].ID)
			h.broadcast(batch...)
		}
		if len(evs) < 200 {
			return
		}
	}
}

func encodeEvent(ev domain.Event) Message {
	b, _ := json.Marshal(ev)
	return Message{ID: ev.ID, Event: "event", Data: b}
}

func (h *Hub) emitStats(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := h.snapshot(ctx)
	if err != nil {
		h.log.Warn("stats snapshot failed", "error", err)
		return
	}
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	h.broadcast(Message{Event: "stats", Data: b})
}

// broadcast delivers a batch to every subscriber. A subscriber gets a short
// grace period to make room; one that cannot keep up is dropped (the client
// reconnects with Last-Event-ID and backfills) so it never stalls the rest.
func (h *Hub) broadcast(batch ...Message) {
	h.mu.Lock()
	subs := make([]*Subscriber, 0, len(h.subs))
	for s := range h.subs {
		subs = append(subs, s)
	}
	h.mu.Unlock()
	if len(subs) == 0 {
		return
	}
	for _, s := range subs {
		h.deliver(s, batch)
	}
}

// deliver gives one subscriber up to sendGrace to accept the batch. A slow
// subscriber is dropped on its first miss, so it delays at most one batch.
func (h *Hub) deliver(s *Subscriber, batch []Message) {
	var deadline <-chan time.Time
	for _, m := range batch {
		if m.ID != 0 && m.ID <= s.after {
			continue
		}
		select {
		case s.C <- m:
			continue
		default:
		}
		if deadline == nil {
			t := time.NewTimer(sendGrace)
			defer t.Stop()
			deadline = t.C
		}
		select {
		case s.C <- m:
		case <-s.Done:
			return
		case <-deadline:
			h.drop(s)
			return
		}
	}
}

// sendGrace bounds how long a broadcast waits for one subscriber.
const sendGrace = 200 * time.Millisecond

func (h *Hub) drop(s *Subscriber) {
	h.mu.Lock()
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		h.dropped++
	}
	h.mu.Unlock()
	s.kill()
}

// Subscribe registers a client. When lastEventID > 0 the missed events are
// returned for replay (capped at Backfill); the caller sends them first.
func (h *Hub) Subscribe(ctx context.Context, lastEventID int64) (*Subscriber, []Message, error) {
	var backlog []Message
	after := lastEventID
	if lastEventID > 0 {
		evs, err := h.events.ListEvents(ctx, store.EventFilter{AfterID: lastEventID, Ascending: true, Limit: h.cfg.Backfill})
		if err != nil {
			return nil, nil, err
		}
		for _, ev := range evs {
			backlog = append(backlog, encodeEvent(ev))
			after = ev.ID
		}
	} else {
		// A fresh client starts at the head: history is served by /events.
		head, err := h.events.ListEvents(ctx, store.EventFilter{Limit: 1})
		if err != nil {
			return nil, nil, err
		}
		if len(head) > 0 {
			after = head[0].ID
		}
	}
	s := &Subscriber{C: make(chan Message, h.cfg.Buffer), Done: make(chan struct{}), after: after}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	cursor := h.lastID.Load()
	h.mu.Unlock()
	// From here the hub delivers everything above cursor. If an idle hub
	// moved its cursor past after before we registered, the gap
	// (after, cursor] was never broadcast to us: replay it.
	for cursor > after {
		evs, err := h.events.ListEvents(ctx, store.EventFilter{AfterID: after, Ascending: true, Limit: 200})
		if err != nil {
			h.Unsubscribe(s)
			return nil, nil, err
		}
		for _, ev := range evs {
			if ev.ID > cursor {
				break
			}
			backlog = append(backlog, encodeEvent(ev))
			after = ev.ID
		}
		if len(evs) < 200 {
			break
		}
	}
	return s, backlog, nil
}

func (h *Hub) Unsubscribe(s *Subscriber) {
	h.mu.Lock()
	delete(h.subs, s)
	h.mu.Unlock()
	s.kill()
}

type Stats struct {
	Subscribers int   `json:"subscribers"`
	LastEventID int64 `json:"last_event_id"`
	Dropped     int64 `json:"dropped_subscribers"`
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Stats{Subscribers: len(h.subs), LastEventID: h.lastID.Load(), Dropped: h.dropped}
}
