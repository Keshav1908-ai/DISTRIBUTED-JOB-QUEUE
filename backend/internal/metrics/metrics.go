// Package metrics computes dashboard analytics from SQLite, samples queue
// depth and worker utilisation into time series, and renders Prometheus text.
//
// Analytics are computed on demand from job_attempts/jobs with bounded row
// scans (MaxRows); results are marked Truncated when a window exceeds it.
// That is deliberate for a single-node prototype: no extra metrics store.
package metrics

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/queue"
	"queueflow/internal/store"
)

// MetricsCollector is the analytics contract the API depends on.
type MetricsCollector interface {
	Overview(ctx context.Context, r Range) (*Overview, error)
	Throughput(ctx context.Context, r Range, f store.MetricsFilter) (*Throughput, error)
	Latency(ctx context.Context, r Range, f store.MetricsFilter) (*Latency, error)
	Workers(ctx context.Context, r Range) (*WorkersReport, error)
	Failures(ctx context.Context, r Range, f store.MetricsFilter) (*Failures, error)
	QueueDepth(ctx context.Context, r Range, queueID string) (*QueueDepth, error)
	Priorities(ctx context.Context, r Range) (*Priorities, error)
	Prometheus(ctx context.Context) ([]byte, error)
	// Sample records one queue/worker time-series point (sampler loop).
	Sample(ctx context.Context) error
}

// MaxRows bounds every analytics scan.
const MaxRows = 50000

type Collector struct {
	st         store.Store
	dispatcher func() queue.Stats // nil when no dispatcher (tests)
	started    time.Time
	retain     time.Duration
	now        func() time.Time

	promMu   sync.Mutex
	promAt   time.Time
	promBody []byte
}

var _ MetricsCollector = (*Collector)(nil)

func New(st store.Store, dispatcher func() queue.Stats) *Collector {
	return &Collector{st: st, dispatcher: dispatcher, started: time.Now(), retain: 7 * 24 * time.Hour, now: time.Now}
}

// SetRetention changes how long samples are kept (default 7 days).
func (c *Collector) SetRetention(d time.Duration) {
	if d > 0 {
		c.retain = d
	}
}

// ---- ranges ----

// Range is an analytics window split into equal buckets.
type Range struct {
	From   time.Time
	To     time.Time
	Bucket time.Duration
	Label  string
}

var rangeDurations = map[string]time.Duration{
	"5m": 5 * time.Minute, "15m": 15 * time.Minute, "1h": time.Hour, "6h": 6 * time.Hour,
	"24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour,
}

// ParseRange maps "15m|1h|6h|24h|7d" (default 1h) to a window ending now
// with ~60 buckets.
func ParseRange(s string, now time.Time) (Range, error) {
	if s == "" {
		s = "1h"
	}
	d, ok := rangeDurations[s]
	if !ok {
		return Range{}, domain.Invalid("range", "must be one of 5m, 15m, 1h, 6h, 24h, 7d")
	}
	b := d / 60
	to := now.Truncate(b).Add(b) // align buckets so charts don't jitter
	return Range{From: to.Add(-d), To: to, Bucket: b, Label: s}, nil
}

func (r Range) n() int { return int(r.To.Sub(r.From) / r.Bucket) }

func (r Range) idx(t time.Time) int {
	if t.Before(r.From) || !t.Before(r.To) {
		return -1
	}
	return int(t.Sub(r.From) / r.Bucket)
}

func (r Range) at(i int) time.Time { return r.From.Add(time.Duration(i) * r.Bucket) }

func (r Range) previous() Range {
	d := r.To.Sub(r.From)
	return Range{From: r.From.Add(-d), To: r.From, Bucket: r.Bucket, Label: r.Label}
}

// ---- helpers ----

func percentile(sorted []int64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	// nearest-rank
	k := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if k < 0 {
		k = 0
	}
	if k >= len(sorted) {
		k = len(sorted) - 1
	}
	return float64(sorted[k])
}

func sortInts(v []int64) []int64 {
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	return v
}

func mean(v []int64) float64 {
	if len(v) == 0 {
		return 0
	}
	var s int64
	for _, x := range v {
		s += x
	}
	return float64(s) / float64(len(v))
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }

func isFailure(s domain.AttemptStatus) bool {
	return s == domain.AttemptFailed || s == domain.AttemptTimedOut || s == domain.AttemptAbandoned
}

// Failure categories used by DLQ and failure analytics.
const (
	CatTimeout          = "timeout"
	CatWorkerLost       = "worker_lost"
	CatPanic            = "panic"
	CatNoHandler        = "no_handler"
	CatUnrecoverable    = "unrecoverable"
	CatRetriesExhausted = "retries_exhausted"
	CatError            = "error"
	CatCancelled        = "cancelled"
)

// Classify names why an attempt failed. attempts/maxAttempts are only known
// for terminal jobs (DLQ); pass 0 otherwise.
func Classify(as domain.AttemptStatus, msg string, attempts, maxAttempts int) string {
	// Match the outcome first, then the exact prefixes the worker pool and
	// lease reaper write: a handler's own message ("upstream API timed
	// out") must not be mistaken for an execution timeout.
	switch {
	case as == domain.AttemptTimedOut || strings.HasPrefix(msg, "execution timed out"):
		return CatTimeout
	case as == domain.AttemptAbandoned || strings.HasSuffix(msg, "held the lease and stopped responding"):
		return CatWorkerLost
	case as == domain.AttemptCancelled:
		return CatCancelled
	case strings.HasPrefix(msg, "handler panic:"):
		return CatPanic
	case strings.HasPrefix(msg, "no handler registered"):
		return CatNoHandler
	}
	if maxAttempts > 0 {
		if attempts < maxAttempts {
			return CatUnrecoverable // permanent error skipped remaining retries
		}
		return CatRetriesExhausted
	}
	return CatError
}

// ---- overview ----

type PeriodStats struct {
	Created       int     `json:"created"`
	Succeeded     int     `json:"succeeded"`
	Failed        int     `json:"failed"` // failed attempts (incl. timeouts, lost)
	SuccessRate   float64 `json:"success_rate"`
	ThroughputMin float64 `json:"throughput_per_min"`
	AvgDurationMs float64 `json:"avg_duration_ms"`
	P95DurationMs float64 `json:"p95_duration_ms"`
	AvgWaitMs     float64 `json:"avg_wait_ms"`
}

type Overview struct {
	Range     string                `json:"range"`
	Counts    map[domain.Status]int `json:"counts"`
	Total     int                   `json:"total"`
	Pending   int                   `json:"pending"`
	Current   PeriodStats           `json:"current"`
	Previous  PeriodStats           `json:"previous"`
	Workers   WorkerSummary         `json:"workers"`
	Truncated bool                  `json:"truncated"`
}

type WorkerSummary struct {
	Total       int     `json:"total"` // not OFFLINE
	Busy        int     `json:"busy"`
	Degraded    int     `json:"degraded"`
	Slots       int     `json:"slots"`
	SlotsBusy   int     `json:"slots_busy"`
	Utilisation float64 `json:"utilisation"`
}

func summariseWorkers(ws []domain.Worker) WorkerSummary {
	var s WorkerSummary
	for _, w := range ws {
		if w.Status == domain.WorkerOffline {
			continue
		}
		s.Total++
		if w.Status == domain.WorkerDegraded {
			s.Degraded++
		}
		if w.ActiveJobs > 0 {
			s.Busy++
		}
		s.Slots += w.Concurrency
		s.SlotsBusy += w.ActiveJobs
	}
	if s.Slots > 0 {
		s.Utilisation = round2(float64(s.SlotsBusy) / float64(s.Slots))
	}
	return s
}

func (c *Collector) period(ctx context.Context, r Range) (PeriodStats, bool, error) {
	var p PeriodStats
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return p, false, err
	}
	created, err := c.st.CreatedJobs(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return p, false, err
	}
	waits, err := c.st.FirstAttemptWaits(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return p, false, err
	}
	var durs []int64
	for _, a := range att {
		switch {
		case a.Status == domain.AttemptSucceeded:
			p.Succeeded++
			durs = append(durs, a.DurationMs)
		case isFailure(a.Status):
			p.Failed++
		}
	}
	p.Created = len(created)
	if done := p.Succeeded + p.Failed; done > 0 {
		p.SuccessRate = round2(float64(p.Succeeded) / float64(done) * 100)
	}
	p.ThroughputMin = round2(float64(p.Succeeded) / r.To.Sub(r.From).Minutes())
	p.AvgDurationMs = round2(mean(durs))
	p.P95DurationMs = percentile(sortInts(durs), 95)
	w := make([]int64, len(waits))
	for i := range waits {
		w[i] = waits[i].WaitMs
	}
	p.AvgWaitMs = round2(mean(w))
	trunc := len(att) >= MaxRows || len(created) >= MaxRows || len(waits) >= MaxRows
	return p, trunc, nil
}

func (c *Collector) Overview(ctx context.Context, r Range) (*Overview, error) {
	counts, err := c.st.CountByStatus(ctx, "")
	if err != nil {
		return nil, err
	}
	o := &Overview{Range: r.Label, Counts: counts}
	for s, n := range counts {
		o.Total += n
		if s == domain.StatusQueued || s == domain.StatusScheduled || s == domain.StatusRetrying {
			o.Pending += n
		}
	}
	var t1, t2 bool
	if o.Current, t1, err = c.period(ctx, r); err != nil {
		return nil, err
	}
	if o.Previous, t2, err = c.period(ctx, r.previous()); err != nil {
		return nil, err
	}
	o.Truncated = t1 || t2
	ws, err := c.st.ListWorkers(ctx, false)
	if err != nil {
		return nil, err
	}
	o.Workers = summariseWorkers(ws)
	return o, nil
}

// ---- throughput ----

type ThroughputPoint struct {
	Time      time.Time `json:"time"`
	Created   int       `json:"created"`
	Completed int       `json:"completed"`
	Failed    int       `json:"failed"`
	Retried   int       `json:"retried"` // failed attempts that were not final
}

type Throughput struct {
	Range      string            `json:"range"`
	BucketSecs float64           `json:"bucket_seconds"`
	Points     []ThroughputPoint `json:"points"`
	Totals     ThroughputPoint   `json:"totals"`
	Truncated  bool              `json:"truncated"`
}

func (c *Collector) Throughput(ctx context.Context, r Range, f store.MetricsFilter) (*Throughput, error) {
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, f, MaxRows)
	if err != nil {
		return nil, err
	}
	created, err := c.st.CreatedJobs(ctx, r.From, r.To, f, MaxRows)
	if err != nil {
		return nil, err
	}
	t := &Throughput{Range: r.Label, BucketSecs: r.Bucket.Seconds(), Points: make([]ThroughputPoint, r.n()),
		Truncated: len(att) >= MaxRows || len(created) >= MaxRows}
	for i := range t.Points {
		t.Points[i].Time = r.at(i)
	}
	for _, cr := range created {
		if i := r.idx(cr.CreatedAt); i >= 0 {
			t.Points[i].Created++
			t.Totals.Created++
		}
	}
	// A failed attempt followed by a later attempt of the same job was a retry.
	last := map[string]int{}
	for _, a := range att {
		if a.Attempt > last[a.JobID] {
			last[a.JobID] = a.Attempt
		}
	}
	for _, a := range att {
		i := r.idx(a.FinishedAt)
		if i < 0 {
			continue
		}
		switch {
		case a.Status == domain.AttemptSucceeded:
			t.Points[i].Completed++
			t.Totals.Completed++
		case isFailure(a.Status):
			if a.Attempt < last[a.JobID] {
				t.Points[i].Retried++
				t.Totals.Retried++
			} else {
				t.Points[i].Failed++
				t.Totals.Failed++
			}
		}
	}
	return t, nil
}

// ---- latency ----

type Percentiles struct {
	Count int     `json:"count"`
	Avg   float64 `json:"avg"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
}

func percentiles(v []int64) Percentiles {
	sortInts(v)
	p := Percentiles{Count: len(v), Avg: round2(mean(v)), P50: percentile(v, 50), P95: percentile(v, 95), P99: percentile(v, 99)}
	if len(v) > 0 {
		p.Max = float64(v[len(v)-1])
	}
	return p
}

type LatencyPoint struct {
	Time time.Time `json:"time"`
	Percentiles
}

type Latency struct {
	Range string `json:"range"`
	// Execution: duration of successful attempts (ms).
	Execution Percentiles            `json:"execution"`
	Points    []LatencyPoint         `json:"points"`
	ByType    map[string]Percentiles `json:"by_type"`
	// Wait: time from enqueue to first start (ms).
	Wait           Percentiles            `json:"wait"`
	WaitPoints     []LatencyPoint         `json:"wait_points"`
	WaitByPriority map[string]Percentiles `json:"wait_by_priority"`
	Truncated      bool                   `json:"truncated"`
}

func (c *Collector) Latency(ctx context.Context, r Range, f store.MetricsFilter) (*Latency, error) {
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, f, MaxRows)
	if err != nil {
		return nil, err
	}
	waits, err := c.st.FirstAttemptWaits(ctx, r.From, r.To, f, MaxRows)
	if err != nil {
		return nil, err
	}
	n := r.n()
	buckets, wbuckets := make([][]int64, n), make([][]int64, n)
	byType, byPrio := map[string][]int64{}, map[string][]int64{}
	var all, allW []int64
	for _, a := range att {
		if a.Status != domain.AttemptSucceeded {
			continue
		}
		all = append(all, a.DurationMs)
		byType[a.Type] = append(byType[a.Type], a.DurationMs)
		if i := r.idx(a.FinishedAt); i >= 0 {
			buckets[i] = append(buckets[i], a.DurationMs)
		}
	}
	for _, w := range waits {
		allW = append(allW, w.WaitMs)
		byPrio[w.Priority.String()] = append(byPrio[w.Priority.String()], w.WaitMs)
		if i := r.idx(w.StartedAt); i >= 0 {
			wbuckets[i] = append(wbuckets[i], w.WaitMs)
		}
	}
	l := &Latency{Range: r.Label, Execution: percentiles(all), Wait: percentiles(allW),
		ByType: map[string]Percentiles{}, WaitByPriority: map[string]Percentiles{},
		Truncated: len(att) >= MaxRows || len(waits) >= MaxRows}
	for i := 0; i < n; i++ {
		l.Points = append(l.Points, LatencyPoint{Time: r.at(i), Percentiles: percentiles(buckets[i])})
		l.WaitPoints = append(l.WaitPoints, LatencyPoint{Time: r.at(i), Percentiles: percentiles(wbuckets[i])})
	}
	for k, v := range byType {
		l.ByType[k] = percentiles(v)
	}
	for k, v := range byPrio {
		l.WaitByPriority[k] = percentiles(v)
	}
	return l, nil
}

// ---- workers ----

type WorkerStat struct {
	domain.Worker
	Utilisation   float64 `json:"utilisation"`
	Succeeded     int     `json:"window_succeeded"`
	Failed        int     `json:"window_failed"`
	AvgDurationMs float64 `json:"window_avg_duration_ms"`
	BusyMs        int64   `json:"window_busy_ms"`
}

type UtilPoint struct {
	Time        time.Time `json:"time"`
	Workers     int       `json:"workers"`
	WorkersBusy int       `json:"workers_busy"`
	Slots       int       `json:"slots"`
	SlotsBusy   int       `json:"slots_busy"`
	Utilisation float64   `json:"utilisation"`
}

type WorkersReport struct {
	Range    string        `json:"range"`
	Summary  WorkerSummary `json:"summary"`
	Workers  []WorkerStat  `json:"workers"`
	Timeline []UtilPoint   `json:"timeline"`
}

func (c *Collector) Workers(ctx context.Context, r Range) (*WorkersReport, error) {
	ws, err := c.st.ListWorkers(ctx, true)
	if err != nil {
		return nil, err
	}
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return nil, err
	}
	type agg struct {
		ok, bad int
		durs    []int64
		busy    int64
	}
	per := map[string]*agg{}
	for _, a := range att {
		g := per[a.WorkerID]
		if g == nil {
			g = &agg{}
			per[a.WorkerID] = g
		}
		g.busy += a.DurationMs
		if a.Status == domain.AttemptSucceeded {
			g.ok++
			g.durs = append(g.durs, a.DurationMs)
		} else if isFailure(a.Status) {
			g.bad++
		}
	}
	rep := &WorkersReport{Range: r.Label, Summary: summariseWorkers(ws)}
	for _, w := range ws {
		s := WorkerStat{Worker: w}
		if w.Concurrency > 0 && w.Status != domain.WorkerOffline {
			s.Utilisation = round2(float64(w.ActiveJobs) / float64(w.Concurrency))
		}
		if g := per[w.ID]; g != nil {
			s.Succeeded, s.Failed, s.AvgDurationMs, s.BusyMs = g.ok, g.bad, round2(mean(g.durs)), g.busy
		} else if w.Status == domain.WorkerOffline {
			continue // offline and idle in the window: noise
		}
		rep.Workers = append(rep.Workers, s)
	}
	samples, err := c.st.MetricSamples(ctx, "*", r.From, r.To)
	if err != nil {
		return nil, err
	}
	rep.Timeline = utilTimeline(r, samples)
	return rep, nil
}

// utilTimeline averages samples into the range's buckets; empty buckets are
// omitted (the server was down).
func utilTimeline(r Range, samples []store.MetricSample) []UtilPoint {
	type acc struct{ w, wb, s, sb, n int }
	b := make([]acc, r.n())
	for _, s := range samples {
		if i := r.idx(s.Time); i >= 0 {
			b[i].w += s.WorkersTotal
			b[i].wb += s.WorkersBusy
			b[i].s += s.SlotsTotal
			b[i].sb += s.SlotsBusy
			b[i].n++
		}
	}
	var out []UtilPoint
	for i, a := range b {
		if a.n == 0 {
			continue
		}
		p := UtilPoint{Time: r.at(i), Workers: a.w / a.n, WorkersBusy: a.wb / a.n, Slots: a.s / a.n, SlotsBusy: a.sb / a.n}
		if a.s > 0 {
			p.Utilisation = round2(float64(a.sb) / float64(a.s))
		}
		out = append(out, p)
	}
	return out
}

// ---- failures ----

type Count struct {
	Key   string `json:"key"`
	Count int    `json:"count"`
}

type Failures struct {
	Range      string  `json:"range"`
	Total      int     `json:"total"`
	Attempts   int     `json:"attempts"`
	FailRate   float64 `json:"failure_rate"`
	ByCategory []Count `json:"by_category"`
	ByType     []Count `json:"by_type"`
	ByQueue    []Count `json:"by_queue"`
	TopErrors  []Count `json:"top_errors"`
	// DeadLetter summarises what is in the DLQ right now.
	DeadLetter struct {
		Total      int     `json:"total"`
		ByCategory []Count `json:"by_category"`
		ByType     []Count `json:"by_type"`
	} `json:"dead_letter"`
	Truncated bool `json:"truncated"`
}

func counted(m map[string]int, limit int) []Count {
	out := make([]Count, 0, len(m))
	for k, v := range m {
		out = append(out, Count{k, v})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Key < out[j].Key
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// errorKey normalises an error message for grouping (drops IDs and numbers).
func errorKey(msg string) string {
	if len(msg) > 120 {
		msg = msg[:120]
	}
	var b strings.Builder
	digits := false
	for _, r := range msg {
		if r >= '0' && r <= '9' {
			if !digits {
				b.WriteByte('#')
			}
			digits = true
			continue
		}
		digits = false
		b.WriteRune(r)
	}
	return b.String()
}

func (c *Collector) Failures(ctx context.Context, r Range, f store.MetricsFilter) (*Failures, error) {
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, f, MaxRows)
	if err != nil {
		return nil, err
	}
	qnames := c.queueNames(ctx)
	cat, typ, que, errs := map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}
	out := &Failures{Range: r.Label, Truncated: len(att) >= MaxRows}
	for _, a := range att {
		if a.Status == domain.AttemptCancelled {
			continue
		}
		out.Attempts++
		if !isFailure(a.Status) {
			continue
		}
		out.Total++
		cat[Classify(a.Status, a.Error, 0, 0)]++
		typ[a.Type]++
		que[nameOr(qnames, a.QueueID)]++
		errs[errorKey(a.Error)]++
	}
	if out.Attempts > 0 {
		out.FailRate = round2(float64(out.Total) / float64(out.Attempts) * 100)
	}
	out.ByCategory, out.ByType, out.ByQueue, out.TopErrors = counted(cat, 0), counted(typ, 10), counted(que, 10), counted(errs, 10)

	facts, err := c.st.DeadLetterFacts(ctx, MaxRows)
	if err != nil {
		return nil, err
	}
	dcat, dtyp := map[string]int{}, map[string]int{}
	for _, d := range facts {
		dcat[Classify(d.AttemptStatus, d.LastError, d.Attempts, d.MaxAttempts)]++
		dtyp[d.Type]++
	}
	out.DeadLetter.Total = len(facts)
	out.DeadLetter.ByCategory, out.DeadLetter.ByType = counted(dcat, 0), counted(dtyp, 10)
	return out, nil
}

func (c *Collector) queueNames(ctx context.Context) map[string]string {
	m := map[string]string{}
	if qs, err := c.st.ListQueues(ctx); err == nil {
		for _, q := range qs {
			m[q.ID] = q.Name
		}
	}
	return m
}

func nameOr(m map[string]string, id string) string {
	if n, ok := m[id]; ok {
		return n
	}
	return id
}

// ---- queue depth ----

type DepthPoint struct {
	Time       time.Time `json:"time"`
	Pending    int       `json:"pending"`
	Processing int       `json:"processing"`
}

type QueueDepth struct {
	Range   string       `json:"range"`
	QueueID string       `json:"queue_id"` // "*" = all queues
	Points  []DepthPoint `json:"points"`
	Current DepthPoint   `json:"current"`
}

func (c *Collector) QueueDepth(ctx context.Context, r Range, queueID string) (*QueueDepth, error) {
	if queueID == "" {
		queueID = "*"
	}
	samples, err := c.st.MetricSamples(ctx, queueID, r.From, r.To)
	if err != nil {
		return nil, err
	}
	type acc struct{ p, w, n int }
	b := make([]acc, r.n())
	for _, s := range samples {
		if i := r.idx(s.Time); i >= 0 {
			b[i].p += s.Pending
			b[i].w += s.Processing
			b[i].n++
		}
	}
	out := &QueueDepth{Range: r.Label, QueueID: queueID}
	for i, a := range b {
		if a.n > 0 {
			out.Points = append(out.Points, DepthPoint{Time: r.at(i), Pending: a.p / a.n, Processing: a.w / a.n})
		}
	}
	stats, err := c.st.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	out.Current.Time = c.now().UTC()
	for id, s := range stats {
		if queueID == "*" || id == queueID {
			out.Current.Pending += s.Pending
			out.Current.Processing += s.Processing
		}
	}
	return out, nil
}

// ---- priorities ----

type PriorityRow struct {
	Priority  string      `json:"priority"`
	Created   int         `json:"created"`
	Buffered  int         `json:"buffered"` // ready in the dispatcher now
	Wait      Percentiles `json:"wait"`
	Succeeded int         `json:"succeeded"`
}

type Priorities struct {
	Range string        `json:"range"`
	Rows  []PriorityRow `json:"rows"`
}

func (c *Collector) Priorities(ctx context.Context, r Range) (*Priorities, error) {
	created, err := c.st.CreatedJobs(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return nil, err
	}
	waits, err := c.st.FirstAttemptWaits(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return nil, err
	}
	att, err := c.st.FinishedAttempts(ctx, r.From, r.To, store.MetricsFilter{}, MaxRows)
	if err != nil {
		return nil, err
	}
	levels := []domain.Priority{domain.PriorityCritical, domain.PriorityHigh, domain.PriorityNormal, domain.PriorityLow}
	rows := map[domain.Priority]*PriorityRow{}
	w := map[domain.Priority][]int64{}
	out := &Priorities{Range: r.Label}
	for _, p := range levels {
		rows[p] = &PriorityRow{Priority: p.String()}
	}
	for _, cr := range created {
		if row := rows[cr.Priority]; row != nil {
			row.Created++
		}
	}
	for _, x := range waits {
		w[x.Priority] = append(w[x.Priority], x.WaitMs)
	}
	for _, a := range att {
		if row := rows[a.Priority]; row != nil && a.Status == domain.AttemptSucceeded {
			row.Succeeded++
		}
	}
	if c.dispatcher != nil {
		for _, q := range c.dispatcher().Queues {
			for i, p := range levels {
				rows[p].Buffered += q.ByPriority[i]
			}
		}
	}
	for _, p := range levels {
		rows[p].Wait = percentiles(w[p])
		out.Rows = append(out.Rows, *rows[p])
	}
	return out, nil
}

// ---- sampler ----

// Sample writes one point per queue, a global point ("*"), and one point
// per live worker. Old samples are pruned past the retention window.
func (c *Collector) Sample(ctx context.Context) error {
	now := c.now().UTC().Truncate(time.Second)
	stats, err := c.st.QueueStats(ctx)
	if err != nil {
		return err
	}
	ws, err := c.st.ListWorkers(ctx, false)
	if err != nil {
		return err
	}
	sum := summariseWorkers(ws)
	global := store.MetricSample{Time: now, QueueID: "*", WorkersTotal: sum.Total, WorkersBusy: sum.Busy,
		SlotsTotal: sum.Slots, SlotsBusy: sum.SlotsBusy}
	qs := make([]store.MetricSample, 0, len(stats)+1)
	for id, s := range stats {
		qs = append(qs, store.MetricSample{Time: now, QueueID: id, Pending: s.Pending, Processing: s.Processing})
		global.Pending += s.Pending
		global.Processing += s.Processing
	}
	qs = append(qs, global)
	wsamples := make([]store.WorkerSample, 0, len(ws))
	for _, w := range ws {
		if w.Status == domain.WorkerOffline {
			continue
		}
		wsamples = append(wsamples, store.WorkerSample{Time: now, WorkerID: w.ID, Status: w.Status,
			ActiveJobs: w.ActiveJobs, Concurrency: w.Concurrency, CPUPercent: w.CPUPercent, MemBytes: w.MemBytes})
	}
	return c.st.WriteSamples(ctx, now, qs, wsamples, c.retain)
}

// ---- prometheus ----

// DurationBuckets are the histogram bounds in seconds.
var DurationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300}

type promWriter struct{ b strings.Builder }

func (p *promWriter) head(name, typ, help string) {
	fmt.Fprintf(&p.b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

func (p *promWriter) val(name string, labels string, v float64) {
	if labels != "" {
		labels = "{" + labels + "}"
	}
	fmt.Fprintf(&p.b, "%s%s %s\n", name, labels, fmtFloat(v))
}

func fmtFloat(v float64) string {
	if v == math.Trunc(v) && math.Abs(v) < 1e15 {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%g", v)
}

func esc(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

// Prometheus renders the text exposition format; cached for 5s because
// scrapes aggregate over the whole attempts table.
func (c *Collector) Prometheus(ctx context.Context) ([]byte, error) {
	c.promMu.Lock()
	defer c.promMu.Unlock()
	if c.promBody != nil && c.now().Sub(c.promAt) < 5*time.Second {
		return c.promBody, nil
	}
	var p promWriter

	counts, err := c.st.CountByStatus(ctx, "")
	if err != nil {
		return nil, err
	}
	p.head("queueflow_jobs", "gauge", "Jobs by current status.")
	for _, s := range domain.AllStatuses {
		p.val("queueflow_jobs", fmt.Sprintf(`status="%s"`, s), float64(counts[s]))
	}

	stats, err := c.st.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	names := c.queueNames(ctx)
	ids := make([]string, 0, len(stats))
	for id := range stats {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	p.head("queue_jobs_pending", "gauge", "Jobs waiting (queued, scheduled, retrying) per queue.")
	for _, id := range ids {
		p.val("queue_jobs_pending", fmt.Sprintf(`queue="%s"`, esc(nameOr(names, id))), float64(stats[id].Pending))
	}
	p.head("queue_jobs_processing", "gauge", "Jobs being executed per queue.")
	for _, id := range ids {
		p.val("queue_jobs_processing", fmt.Sprintf(`queue="%s"`, esc(nameOr(names, id))), float64(stats[id].Processing))
	}

	totals, err := c.st.AttemptTotals(ctx)
	if err != nil {
		return nil, err
	}
	p.head("jobs_completed_total", "counter", "Successful job attempts.")
	p.val("jobs_completed_total", "", float64(totals[domain.AttemptSucceeded]))
	p.head("jobs_failed_total", "counter", "Failed job attempts (errors, timeouts, lost workers).")
	p.val("jobs_failed_total", "", float64(totals[domain.AttemptFailed]+totals[domain.AttemptTimedOut]+totals[domain.AttemptAbandoned]))
	p.head("job_attempts_total", "counter", "Finished attempts by outcome.")
	for _, s := range []domain.AttemptStatus{domain.AttemptSucceeded, domain.AttemptFailed, domain.AttemptTimedOut,
		domain.AttemptCancelled, domain.AttemptAbandoned} {
		p.val("job_attempts_total", fmt.Sprintf(`outcome="%s"`, s), float64(totals[s]))
	}

	ws, err := c.st.ListWorkers(ctx, false)
	if err != nil {
		return nil, err
	}
	byStatus := map[domain.WorkerStatus]int{}
	for _, w := range ws {
		byStatus[w.Status]++
	}
	sum := summariseWorkers(ws)
	p.head("workers_active", "gauge", "Workers that are not offline.")
	p.val("workers_active", "", float64(sum.Total))
	p.head("workers", "gauge", "Workers by status.")
	for _, s := range []domain.WorkerStatus{domain.WorkerOnline, domain.WorkerBusy, domain.WorkerIdle, domain.WorkerDegraded} {
		p.val("workers", fmt.Sprintf(`status="%s"`, s), float64(byStatus[s]))
	}
	p.head("worker_slots", "gauge", "Execution slots of live workers.")
	p.val("worker_slots", "", float64(sum.Slots))
	p.head("worker_slots_busy", "gauge", "Execution slots currently running a job.")
	p.val("worker_slots_busy", "", float64(sum.SlotsBusy))

	bounds := make([]int64, len(DurationBuckets))
	for i, b := range DurationBuckets {
		bounds[i] = int64(b * 1000)
	}
	hc, sumMs, total, err := c.st.DurationHistogram(ctx, bounds)
	if err != nil {
		return nil, err
	}
	p.head("job_execution_duration_seconds", "histogram", "Duration of successful job attempts.")
	for i, b := range DurationBuckets {
		p.val("job_execution_duration_seconds_bucket", fmt.Sprintf(`le="%s"`, fmtFloat(b)), float64(hc[i]))
	}
	p.val("job_execution_duration_seconds_bucket", `le="+Inf"`, float64(total))
	p.val("job_execution_duration_seconds_sum", "", float64(sumMs)/1000)
	p.val("job_execution_duration_seconds_count", "", float64(total))

	if c.dispatcher != nil {
		d := c.dispatcher()
		p.head("dispatcher_buffered_jobs", "gauge", "Ready jobs held in the in-memory dispatcher.")
		p.val("dispatcher_buffered_jobs", "", float64(d.Buffered))
		p.head("dispatcher_in_flight_jobs", "gauge", "Jobs handed to workers and not yet finished.")
		p.val("dispatcher_in_flight_jobs", "", float64(d.InFlight))
	}
	p.head("queueflow_uptime_seconds", "gauge", "Seconds since the server started.")
	p.val("queueflow_uptime_seconds", "", math.Round(c.now().Sub(c.started).Seconds()))

	c.promBody, c.promAt = []byte(p.b.String()), c.now()
	return c.promBody, nil
}
