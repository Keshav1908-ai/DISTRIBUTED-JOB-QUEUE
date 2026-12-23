// Package queue holds the dispatch layer: the QueueBackend contract and its
// in-memory implementation.
//
// The dispatcher is an index over SQLite, never the source of truth: every
// job it holds is QUEUED in the database and can be reloaded at any time.
// Losing the dispatcher's contents (crash, restart) loses no work. Handing
// a job out twice cannot cause double execution either, because workers
// must still win the database compare-and-set claim.
package queue

import (
	"container/heap"
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"queueflow/internal/domain"
)

// QueueBackend is the dispatch contract. A Redis implementation would keep
// per-queue sorted sets and do Pop with a Lua script.
type QueueBackend interface {
	// Push makes a QUEUED job available. Idempotent; returns false if the
	// buffer is full (the job stays durable and is picked up by reconcile).
	Push(ref domain.JobRef) bool
	// Remove withdraws a buffered job (e.g. it was cancelled).
	Remove(jobID string) bool
	// Pop blocks until a job is dispatchable under its queue's pause,
	// concurrency and rate limits, then marks it in flight.
	Pop(ctx context.Context) (domain.JobRef, error)
	// Done releases the in-flight slot taken by Pop.
	Done(ref domain.JobRef)
	UpsertQueue(q domain.Queue)
	DeleteQueue(queueID string)
	Stats() Stats
}

type Stats struct {
	Buffered int          `json:"buffered"`
	InFlight int          `json:"in_flight"`
	Queues   []QueueStats `json:"queues"`
}

type QueueStats struct {
	QueueID  string `json:"queue_id"`
	Name     string `json:"name"`
	Paused   bool   `json:"paused"`
	Policy   string `json:"policy"`
	Buffered int    `json:"buffered"`
	// ByPriority counts buffered jobs per level: critical, high, normal, low.
	ByPriority [4]int `json:"by_priority"`
	InFlight   int    `json:"in_flight"`
}

type Config struct {
	// AgingInterval is how long a job must wait to gain one priority level
	// under the aging policy. Zero makes aging behave like strict.
	AgingInterval time.Duration
	// MaxBuffered bounds memory (0 = unbounded).
	MaxBuffered int
	Now         func() time.Time
}

type Dispatcher struct {
	cfg      Config
	mu       sync.Mutex
	queues   map[string]*qstate
	order    []string // round-robin order over queues
	rr       int
	entries  map[string]*entry // buffered jobs by ID
	inflight map[string]string // job ID -> queue ID
	changed  chan struct{}     // closed and replaced on every state change (broadcast)
}

var _ QueueBackend = (*Dispatcher)(nil)

func NewDispatcher(cfg Config) *Dispatcher {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Dispatcher{
		cfg: cfg, queues: map[string]*qstate{}, entries: map[string]*entry{},
		inflight: map[string]string{}, changed: make(chan struct{}),
	}
}

type entry struct {
	ref   domain.JobRef
	q     *qstate
	index int
}

// level is a min-heap of entries ordered by readiness, then ID (FIFO).
type level []*entry

func (l level) Len() int { return len(l) }
func (l level) Less(i, j int) bool {
	if !l[i].ref.ReadyAt.Equal(l[j].ref.ReadyAt) {
		return l[i].ref.ReadyAt.Before(l[j].ref.ReadyAt)
	}
	return l[i].ref.ID < l[j].ref.ID
}
func (l level) Swap(i, j int) { l[i], l[j] = l[j], l[i]; l[i].index = i; l[j].index = j }
func (l *level) Push(x any)   { e := x.(*entry); e.index = len(*l); *l = append(*l, e) }
func (l *level) Pop() any {
	old := *l
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*l = old[:len(old)-1]
	e.index = -1
	return e
}

type qstate struct {
	cfg      domain.Queue
	levels   [4]level
	size     int
	inflight int
	tokens   float64
	refill   time.Time
	wrr      [4]int // smooth weighted round-robin state
}

var weights = [4]int{8, 4, 2, 1}

func (d *Dispatcher) broadcastLocked() {
	close(d.changed)
	d.changed = make(chan struct{})
}

func (d *Dispatcher) queueLocked(id string) *qstate {
	q := d.queues[id]
	if q == nil {
		q = &qstate{cfg: domain.Queue{ID: id, Name: id, Status: domain.QueueActive, PriorityPolicy: domain.PolicyAging}}
		d.queues[id] = q
		d.order = append(d.order, id)
		sort.Strings(d.order)
	}
	return q
}

func (d *Dispatcher) Push(ref domain.JobRef) bool {
	if !ref.Priority.Valid() {
		ref.Priority = domain.PriorityNormal
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.entries[ref.ID]; ok {
		return true
	}
	if _, ok := d.inflight[ref.ID]; ok {
		return true
	}
	if d.cfg.MaxBuffered > 0 && len(d.entries) >= d.cfg.MaxBuffered {
		return false
	}
	q := d.queueLocked(ref.QueueID)
	e := &entry{ref: ref, q: q}
	heap.Push(&q.levels[ref.Priority], e)
	q.size++
	d.entries[ref.ID] = e
	d.broadcastLocked()
	return true
}

func (d *Dispatcher) Remove(jobID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.entries[jobID]
	if !ok {
		return false
	}
	heap.Remove(&e.q.levels[e.ref.Priority], e.index)
	e.q.size--
	delete(d.entries, jobID)
	return true
}

func (d *Dispatcher) Done(ref domain.JobRef) {
	d.mu.Lock()
	defer d.mu.Unlock()
	qid, ok := d.inflight[ref.ID]
	if !ok {
		return
	}
	delete(d.inflight, ref.ID)
	if q := d.queues[qid]; q != nil && q.inflight > 0 {
		q.inflight--
	}
	d.broadcastLocked()
}

func (d *Dispatcher) UpsertQueue(cfg domain.Queue) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q := d.queueLocked(cfg.ID)
	if cfg.RateLimitPerSec != q.cfg.RateLimitPerSec {
		q.refill = time.Time{} // restart the token bucket with the new rate
	}
	cfg.Stats = nil
	q.cfg = cfg
	d.broadcastLocked()
}

func (d *Dispatcher) DeleteQueue(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q := d.queues[id]
	if q == nil {
		return
	}
	for _, lv := range q.levels {
		for _, e := range lv {
			delete(d.entries, e.ref.ID)
		}
	}
	delete(d.queues, id)
	for i, qid := range d.order {
		if qid == id {
			d.order = append(d.order[:i], d.order[i+1:]...)
			break
		}
	}
	d.rr = 0
	d.broadcastLocked()
}

func (d *Dispatcher) Pop(ctx context.Context) (domain.JobRef, error) {
	for {
		d.mu.Lock()
		ref, ok, wait := d.pickLocked()
		ch := d.changed
		d.mu.Unlock()
		if ok {
			return ref, nil
		}
		var (
			timer  *time.Timer
			timerC <-chan time.Time
		)
		if wait > 0 {
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return domain.JobRef{}, ctx.Err()
		case <-ch:
		case <-timerC:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// pickLocked round-robins over queues and returns the best eligible job, or
// how long to wait for a rate-limit token if that is all that blocks.
func (d *Dispatcher) pickLocked() (domain.JobRef, bool, time.Duration) {
	now := d.cfg.Now()
	n := len(d.order)
	var wait time.Duration
	for i := 0; i < n; i++ {
		idx := (d.rr + i) % n
		q := d.queues[d.order[idx]]
		if q.size == 0 || q.cfg.Status == domain.QueuePaused {
			continue
		}
		if q.cfg.MaxConcurrency > 0 && q.inflight >= q.cfg.MaxConcurrency {
			continue
		}
		if r := q.cfg.RateLimitPerSec; r > 0 {
			burst := math.Max(1, r)
			if q.refill.IsZero() {
				q.tokens, q.refill = burst, now
			}
			q.tokens = math.Min(burst, q.tokens+now.Sub(q.refill).Seconds()*r)
			q.refill = now
			if q.tokens < 1 {
				w := time.Duration((1 - q.tokens) / r * float64(time.Second))
				if w < time.Millisecond {
					w = time.Millisecond
				}
				if wait == 0 || w < wait {
					wait = w
				}
				continue
			}
			q.tokens--
		}
		lv := d.chooseLevel(q)
		e := heap.Pop(&q.levels[lv]).(*entry)
		q.size--
		q.inflight++
		delete(d.entries, e.ref.ID)
		d.inflight[e.ref.ID] = q.cfg.ID
		d.rr = (idx + 1) % n
		return e.ref, true, 0
	}
	return domain.JobRef{}, false, wait
}

func (d *Dispatcher) chooseLevel(q *qstate) int {
	best := -1
	switch {
	case q.cfg.PriorityPolicy == domain.PolicyWeighted:
		total := 0
		for l := range q.levels {
			if len(q.levels[l]) == 0 {
				continue
			}
			q.wrr[l] += weights[l]
			total += weights[l]
			if best < 0 || q.wrr[l] > q.wrr[best] {
				best = l
			}
		}
		q.wrr[best] -= total
	case q.cfg.PriorityPolicy == domain.PolicyAging && d.cfg.AgingInterval > 0:
		// key = ready_at + rank × interval. Comparing two jobs, "now"
		// cancels out, so the key is static: a job k levels less urgent
		// wins once it has waited k intervals longer.
		var bestKey time.Time
		for l := range q.levels {
			if len(q.levels[l]) == 0 {
				continue
			}
			key := q.levels[l][0].ref.ReadyAt.Add(time.Duration(l) * d.cfg.AgingInterval)
			if best < 0 || key.Before(bestKey) {
				best, bestKey = l, key
			}
		}
	default: // strict
		for l := range q.levels {
			if len(q.levels[l]) > 0 {
				return l
			}
		}
	}
	return best
}

func (d *Dispatcher) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := Stats{Buffered: len(d.entries), InFlight: len(d.inflight)}
	for _, id := range d.order {
		q := d.queues[id]
		qs := QueueStats{QueueID: id, Name: q.cfg.Name, Paused: q.cfg.Status == domain.QueuePaused,
			Policy: string(q.cfg.PriorityPolicy), Buffered: q.size, InFlight: q.inflight}
		for l := range q.levels {
			qs.ByPriority[l] = len(q.levels[l])
		}
		s.Queues = append(s.Queues, qs)
	}
	return s
}
