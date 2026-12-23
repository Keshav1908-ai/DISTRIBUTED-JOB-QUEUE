// Command loadtest drives a running QueueFlow server through its public API
// and reports what a client experiences: submit latency, how long jobs wait
// before a worker starts them, end-to-end completion time and sustained
// throughput. It needs nothing but Go (no k6, no extra services).
//
//	go run ./cmd/loadtest -n 5000 -rate 500 -c 32
//	go run ./cmd/loadtest -n 2000 -rate 0 -work-ms 20 -workers 8 -json result.json
//
// Every run uses its own queue (loadtest-<time>), so results never mix with
// other traffic; the queue is deleted afterwards unless -keep is set.
//
// The server's per-IP API rate limit (QF_API_RATE_LIMIT, default 500/s)
// applies to this client like any other. Rejections are counted separately as
// "rate_limited" (that limit) and "backpressure" (queue/system depth limits);
// set QF_API_RATE_LIMIT=0 on the server to measure raw capacity.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	API        string
	N          int
	Rate       float64
	Conc       int
	WorkMs     int
	FailRate   float64
	Type       string
	Priorities []string
	Workers    int
	Policy     string
	Wait       time.Duration
	Keep       bool
	JSONOut    string
	Label      string
	CrashAfter time.Duration
}

func main() {
	var cfg config
	var prios string
	flag.StringVar(&cfg.API, "api", "http://127.0.0.1:8080", "QueueFlow base URL")
	flag.IntVar(&cfg.N, "n", 2000, "jobs to submit")
	flag.Float64Var(&cfg.Rate, "rate", 200, "target submissions per second (0 = as fast as -c allows)")
	flag.IntVar(&cfg.Conc, "c", 16, "concurrent HTTP clients")
	flag.IntVar(&cfg.WorkMs, "work-ms", 5, "simulated work per job in ms (duration_ms payload)")
	flag.Float64Var(&cfg.FailRate, "fail-rate", 0, "chance an attempt fails (0–1); failures retry with backoff")
	flag.StringVar(&cfg.Type, "type", "email.send", "job type (a registered demo handler)")
	flag.StringVar(&prios, "priorities", "low,normal,high,critical", "priorities to cycle through")
	flag.IntVar(&cfg.Workers, "workers", 0, "resize the embedded pool before the run (0 = leave as is)")
	flag.StringVar(&cfg.Policy, "policy", "aging", "priority policy of the test queue: strict, aging or weighted")
	flag.DurationVar(&cfg.Wait, "wait", 5*time.Minute, "how long to wait for jobs to finish after submitting")
	flag.BoolVar(&cfg.Keep, "keep", false, "keep the test queue and its jobs afterwards")
	flag.StringVar(&cfg.JSONOut, "json", "", "also write the result as JSON to this file")
	flag.StringVar(&cfg.Label, "label", "", "free-text label stored in the JSON result")
	flag.DurationVar(&cfg.CrashAfter, "crash-after", 0, "crash the busiest embedded worker this long after the first submit (0 = never)")
	flag.Parse()
	cfg.Priorities = strings.Split(prios, ",")
	cfg.API = strings.TrimRight(cfg.API, "/")
	if err := cfg.validate(); err != nil {
		fail("%v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	res, err := run(ctx, cfg, os.Stdout)
	if err != nil {
		fail("%v", err)
	}
	res.print(os.Stdout)
	if cfg.JSONOut != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(cfg.JSONOut, append(b, '\n'), 0o644); err != nil {
			fail("write %s: %v", cfg.JSONOut, err)
		}
	}
	if res.Lost > 0 {
		os.Exit(2)
	}
}

func (c config) validate() error {
	switch {
	case c.N < 1:
		return errors.New("-n must be at least 1")
	case c.Conc < 1:
		return errors.New("-c must be at least 1")
	case c.Rate < 0:
		return errors.New("-rate must be 0 or more")
	case c.FailRate < 0 || c.FailRate > 1:
		return errors.New("-fail-rate must be between 0 and 1")
	case c.WorkMs < 0:
		return errors.New("-work-ms must be 0 or more")
	}
	for _, p := range c.Priorities {
		switch p {
		case "low", "normal", "high", "critical":
		default:
			return fmt.Errorf("unknown priority %q", p)
		}
	}
	return nil
}

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "loadtest: "+format+"\n", a...)
	os.Exit(1)
}

// ---- result ----

// Dist summarises a latency distribution in milliseconds.
type Dist struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func distOf(ms []float64) Dist {
	if len(ms) == 0 {
		return Dist{}
	}
	s := slices.Clone(ms)
	slices.Sort(s)
	sum := 0.0
	for _, v := range s {
		sum += v
	}
	return Dist{Count: len(s), Mean: sum / float64(len(s)), P50: pct(s, 50), P95: pct(s, 95), P99: pct(s, 99), Max: s[len(s)-1]}
}

// pct is the nearest-rank percentile of sorted values.
func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[max(0, min(len(sorted)-1, rank-1))]
}

// Crash records a worker killed mid-run and how the queue recovered.
type Crash struct {
	Worker  string    `json:"worker"`
	At      time.Time `json:"at"`
	Holding int       `json:"jobs_held"`
	// Recovered counts jobs that needed another attempt and completed after
	// the crash; LastRecoveredSecs is when the last of them completed.
	Recovered         int     `json:"jobs_recovered"`
	LastRecoveredSecs float64 `json:"last_recovered_after_seconds"`
}

type Result struct {
	Label     string    `json:"label,omitempty"`
	StartedAt time.Time `json:"started_at"`
	Queue     string    `json:"queue"`
	Config    struct {
		N        int     `json:"n"`
		Rate     float64 `json:"target_rate"`
		Conc     int     `json:"clients"`
		WorkMs   int     `json:"work_ms"`
		FailRate float64 `json:"fail_rate"`
		Type     string  `json:"type"`
		Policy   string  `json:"policy"`
	} `json:"config"`
	Server struct {
		Workers     int `json:"workers"`
		Slots       int `json:"slots"`
		Concurrency int `json:"concurrency_per_worker"`
	} `json:"server"`

	Accepted     int     `json:"accepted"`
	RateLimited  int     `json:"rate_limited"`
	Backpressure int     `json:"backpressure"`
	Errors       int     `json:"errors"`
	SubmitSecs   float64 `json:"submit_seconds"`
	SubmitRate   float64 `json:"submit_rate"`
	Submit       Dist    `json:"submit_latency"`

	Completed  int             `json:"completed"`
	Failed     int             `json:"failed"`
	Lost       int             `json:"unfinished"`
	DrainSecs  float64         `json:"drain_seconds"`
	Throughput float64         `json:"throughput_per_sec"`
	Wait       Dist            `json:"queue_wait"`
	EndToEnd   Dist            `json:"end_to_end"`
	Retried    int             `json:"jobs_retried"`
	Crash      *Crash          `json:"crash,omitempty"`
	ByPriority map[string]Dist `json:"queue_wait_by_priority"`
}

func (r *Result) print(w io.Writer) {
	f := func(d Dist) string {
		return fmt.Sprintf("p50 %s  p95 %s  p99 %s  max %s", ms(d.P50), ms(d.P95), ms(d.P99), ms(d.Max))
	}
	fmt.Fprintf(w, "\nQueueFlow load test  %s\n", r.StartedAt.Format(time.RFC3339))
	fmt.Fprintf(w, "  server        %d workers × %d = %d slots\n", r.Server.Workers, r.Server.Concurrency, r.Server.Slots)
	fmt.Fprintf(w, "  workload      %d × %s, %d ms work, fail rate %.2f, %s policy\n", r.Config.N, r.Config.Type, r.Config.WorkMs, r.Config.FailRate, r.Config.Policy)
	target := "unthrottled"
	if r.Config.Rate > 0 {
		target = fmt.Sprintf("%.0f/s target", r.Config.Rate)
	}
	fmt.Fprintf(w, "\nSubmit (%d clients, %s)\n", r.Config.Conc, target)
	fmt.Fprintf(w, "  accepted      %d in %.2fs  (%.0f/s)\n", r.Accepted, r.SubmitSecs, r.SubmitRate)
	if r.RateLimited+r.Backpressure+r.Errors > 0 {
		fmt.Fprintf(w, "  rejected      %d rate limited, %d backpressure, %d errors\n", r.RateLimited, r.Backpressure, r.Errors)
	}
	fmt.Fprintf(w, "  latency       %s\n", f(r.Submit))
	fmt.Fprintf(w, "\nProcessing\n")
	fmt.Fprintf(w, "  finished      %d completed, %d failed, %d unfinished  (%.2fs after first submit)\n", r.Completed, r.Failed, r.Lost, r.DrainSecs)
	fmt.Fprintf(w, "  throughput    %.0f jobs/s\n", r.Throughput)
	if r.Retried > 0 {
		fmt.Fprintf(w, "  retried       %d jobs needed more than one attempt\n", r.Retried)
	}
	if c := r.Crash; c != nil {
		fmt.Fprintf(w, "  crash         %s crashed holding %d jobs; %d jobs recovered, the last completed %.1fs after the crash\n",
			c.Worker, c.Holding, c.Recovered, c.LastRecoveredSecs)
	}
	fmt.Fprintf(w, "  queue wait    %s\n", f(r.Wait))
	fmt.Fprintf(w, "  end to end    %s\n", f(r.EndToEnd))
	if len(r.ByPriority) > 1 {
		fmt.Fprintf(w, "  wait p95 by priority:")
		for _, p := range []string{"critical", "high", "normal", "low"} {
			if d, ok := r.ByPriority[p]; ok {
				fmt.Fprintf(w, "  %s %s", p, ms(d.P95))
			}
		}
		fmt.Fprintln(w)
	}
}

func ms(v float64) string {
	switch {
	case v < 10:
		return fmt.Sprintf("%.1fms", v)
	case v < 1000:
		return fmt.Sprintf("%.0fms", v)
	default:
		return fmt.Sprintf("%.2fs", v/1000)
	}
}

// ---- run ----

type client struct {
	base string
	http *http.Client
}

func (c *client) do(ctx context.Context, method, path string, body any, out any) (int, string, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, "", err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return 0, "", err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		var e struct {
			Error struct{ Code, Message string }
		}
		_ = json.Unmarshal(data, &e)
		return resp.StatusCode, e.Error.Code, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, e.Error.Message)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, "", fmt.Errorf("%s %s: decode: %w", method, path, err)
		}
	}
	return resp.StatusCode, "", nil
}

type jobRow struct {
	ID          string     `json:"id"`
	Priority    string     `json:"priority"`
	Status      string     `json:"status"`
	Attempts    int        `json:"attempts"`
	CreatedAt   time.Time  `json:"created_at"`
	StartedAt   *time.Time `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at"`
}

func run(ctx context.Context, cfg config, log io.Writer) (*Result, error) {
	tr := &http.Transport{MaxIdleConns: cfg.Conc * 2, MaxIdleConnsPerHost: cfg.Conc * 2, IdleConnTimeout: 30 * time.Second}
	c := &client{base: cfg.API, http: &http.Client{Timeout: 30 * time.Second, Transport: tr}}

	if _, _, err := c.do(ctx, "GET", "/health", nil, nil); err != nil {
		return nil, fmt.Errorf("server not reachable at %s (start it with: go run ./cmd/api): %w", cfg.API, err)
	}
	if cfg.Workers > 0 {
		if _, _, err := c.do(ctx, "PUT", "/api/v1/workers/scale", map[string]int{"workers": cfg.Workers}, nil); err != nil {
			return nil, err
		}
		time.Sleep(500 * time.Millisecond) // let new workers register
	}

	r := &Result{Label: cfg.Label, StartedAt: time.Now().UTC(), ByPriority: map[string]Dist{}}
	r.Config.N, r.Config.Rate, r.Config.Conc, r.Config.WorkMs = cfg.N, cfg.Rate, cfg.Conc, cfg.WorkMs
	r.Config.FailRate, r.Config.Type, r.Config.Policy = cfg.FailRate, cfg.Type, cfg.Policy
	var status struct {
		Engine *struct {
			Workers     int `json:"workers"`
			Concurrency int `json:"concurrency"`
		} `json:"engine"`
	}
	if _, _, err := c.do(ctx, "GET", "/api/v1/system/status", nil, &status); err == nil && status.Engine != nil {
		r.Server.Workers, r.Server.Concurrency = status.Engine.Workers, status.Engine.Concurrency
		r.Server.Slots = status.Engine.Workers * status.Engine.Concurrency
	}

	r.Queue = fmt.Sprintf("loadtest-%d", time.Now().UnixMilli())
	if _, _, err := c.do(ctx, "POST", "/api/v1/queues", map[string]any{
		"name": r.Queue, "description": "cmd/loadtest run (safe to delete)", "priority_policy": cfg.Policy,
	}, nil); err != nil {
		return nil, fmt.Errorf("create test queue: %w", err)
	}
	if !cfg.Keep {
		defer func() {
			dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _, _ = c.do(dctx, "DELETE", "/api/v1/queues/"+url.PathEscape(r.Queue)+"?force=true", nil, nil)
		}()
	}

	fmt.Fprintf(log, "submitting %d jobs to %s ...\n", cfg.N, r.Queue)
	crashDone := make(chan struct{})
	if cfg.CrashAfter > 0 {
		go func() {
			defer close(crashDone)
			select {
			case <-time.After(cfg.CrashAfter):
			case <-ctx.Done():
				return
			}
			if cr, err := crashBusiest(ctx, c); err != nil {
				fmt.Fprintf(log, "crash skipped: %v\n", err)
			} else {
				fmt.Fprintf(log, "crashed %s while it held %d jobs\n", cr.Worker, cr.Holding)
				r.Crash = cr
			}
		}()
	} else {
		close(crashDone)
	}
	lat := submitAll(ctx, c, cfg, r)
	r.Submit = distOf(lat)
	if r.SubmitSecs > 0 {
		r.SubmitRate = float64(r.Accepted) / r.SubmitSecs
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	<-crashDone
	fmt.Fprintf(log, "waiting for %d accepted jobs to finish ...\n", r.Accepted)
	if err := waitDone(ctx, c, cfg, r, log); err != nil {
		return nil, err
	}
	rows, err := fetchJobs(ctx, c, r.Queue)
	if err != nil {
		return nil, err
	}
	summarise(r, rows)
	return r, nil
}

// submitAll paces submissions with a shared schedule (not a per-client
// ticker), so the aggregate rate matches -rate whatever -c is.
func submitAll(ctx context.Context, c *client, cfg config, r *Result) []float64 {
	var (
		next                        atomic.Int64
		mu                          sync.Mutex
		lat                         = make([]float64, 0, cfg.N)
		accepted, limited, bp, errs atomic.Int64
		wg                          sync.WaitGroup
	)
	start := time.Now()
	interval := time.Duration(0)
	if cfg.Rate > 0 {
		interval = time.Duration(float64(time.Second) / cfg.Rate)
	}
	for w := 0; w < cfg.Conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= cfg.N || ctx.Err() != nil {
					return
				}
				if interval > 0 {
					if d := time.Until(start.Add(time.Duration(i) * interval)); d > 0 {
						select {
						case <-time.After(d):
						case <-ctx.Done():
							return
						}
					}
				}
				payload := map[string]any{"duration_ms": cfg.WorkMs}
				if cfg.FailRate > 0 {
					payload["fail_rate"] = cfg.FailRate
				}
				body := map[string]any{
					"name": "loadtest-" + strconv.Itoa(i), "type": cfg.Type, "queue": r.Queue,
					"priority": cfg.Priorities[i%len(cfg.Priorities)], "payload": payload,
					"retry": map[string]any{"strategy": "fixed", "base_delay_ms": 50},
				}
				t0 := time.Now()
				code, ecode, err := c.do(ctx, "POST", "/api/v1/jobs", body, nil)
				d := float64(time.Since(t0).Microseconds()) / 1000
				switch {
				case err == nil:
					accepted.Add(1)
					mu.Lock()
					lat = append(lat, d)
					mu.Unlock()
				case code == http.StatusTooManyRequests && ecode == "rate_limited":
					limited.Add(1)
				case code == http.StatusTooManyRequests:
					bp.Add(1)
				default:
					if ctx.Err() == nil && errs.Add(1) <= 3 {
						fmt.Fprintf(os.Stderr, "submit error: %v\n", err)
					}
				}
			}
		}()
	}
	wg.Wait()
	r.SubmitSecs = time.Since(start).Seconds()
	r.Accepted, r.RateLimited, r.Backpressure, r.Errors = int(accepted.Load()), int(limited.Load()), int(bp.Load()), int(errs.Load())
	return lat
}

type queueStats struct {
	Stats *struct {
		Pending, Processing, Completed, Failed, Cancelled, Total int
	} `json:"stats"`
}

func waitDone(ctx context.Context, c *client, cfg config, r *Result, log io.Writer) error {
	deadline := time.Now().Add(cfg.Wait)
	lastPrint := time.Now()
	for {
		var q queueStats
		if _, _, err := c.do(ctx, "GET", "/api/v1/queues/"+url.PathEscape(r.Queue), nil, &q); err != nil {
			return err
		}
		if q.Stats == nil {
			return errors.New("queue response has no stats")
		}
		done := q.Stats.Completed + q.Stats.Failed + q.Stats.Cancelled
		if done >= r.Accepted {
			return nil
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(log, "gave up after %s: %d of %d finished\n", cfg.Wait, done, r.Accepted)
			return nil
		}
		if time.Since(lastPrint) > 5*time.Second {
			fmt.Fprintf(log, "  %d/%d finished, %d waiting, %d running\n", done, r.Accepted, q.Stats.Pending, q.Stats.Processing)
			lastPrint = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func crashBusiest(ctx context.Context, c *client) (*Crash, error) {
	var st struct {
		Engine *struct {
			Pool []struct {
				ID      string `json:"id"`
				Running int    `json:"running"`
				Crashed bool   `json:"crashed"`
			} `json:"pool"`
		} `json:"engine"`
	}
	if _, _, err := c.do(ctx, "GET", "/api/v1/system/status", nil, &st); err != nil {
		return nil, err
	}
	if st.Engine == nil {
		return nil, errors.New("server has no embedded worker pool")
	}
	best := -1
	for i, w := range st.Engine.Pool {
		if !w.Crashed && w.Running > 0 && (best < 0 || w.Running > st.Engine.Pool[best].Running) {
			best = i
		}
	}
	if best < 0 {
		return nil, errors.New("no embedded worker is busy")
	}
	w := st.Engine.Pool[best]
	at := time.Now()
	if _, _, err := c.do(ctx, "POST", "/api/v1/workers/"+url.PathEscape(w.ID)+"/crash", nil, nil); err != nil {
		return nil, err
	}
	return &Crash{Worker: w.ID, At: at.UTC(), Holding: w.Running}, nil
}

func fetchJobs(ctx context.Context, c *client, queue string) ([]jobRow, error) {
	var all []jobRow
	for offset := 0; ; offset += 500 {
		var page struct {
			Jobs  []jobRow `json:"jobs"`
			Total int      `json:"total"`
		}
		path := fmt.Sprintf("/api/v1/jobs?queue=%s&limit=500&offset=%d&sort=created_at&order=asc", url.QueryEscape(queue), offset)
		if _, _, err := c.do(ctx, "GET", path, nil, &page); err != nil {
			return nil, err
		}
		all = append(all, page.Jobs...)
		if len(page.Jobs) < 500 || len(all) >= page.Total {
			return all, nil
		}
	}
}

func summarise(r *Result, rows []jobRow) {
	var wait, e2e []float64
	byPrio := map[string][]float64{}
	var first, last time.Time
	for _, j := range rows {
		if first.IsZero() || j.CreatedAt.Before(first) {
			first = j.CreatedAt
		}
		if j.Attempts > 1 {
			r.Retried++
			if cr := r.Crash; cr != nil && j.Status == "COMPLETED" && j.CompletedAt != nil && j.CompletedAt.After(cr.At) {
				cr.Recovered++
				cr.LastRecoveredSecs = max(cr.LastRecoveredSecs, j.CompletedAt.Sub(cr.At).Seconds())
			}
		}
		switch j.Status {
		case "COMPLETED":
			r.Completed++
		case "FAILED", "DEAD_LETTER", "CANCELLED":
			r.Failed++
		default:
			r.Lost++
		}
		if j.StartedAt != nil {
			w := float64(j.StartedAt.Sub(j.CreatedAt).Microseconds()) / 1000
			wait = append(wait, w)
			byPrio[j.Priority] = append(byPrio[j.Priority], w)
		}
		if j.CompletedAt != nil {
			if j.CompletedAt.After(last) {
				last = *j.CompletedAt
			}
			if j.Status == "COMPLETED" {
				e2e = append(e2e, float64(j.CompletedAt.Sub(j.CreatedAt).Microseconds())/1000)
			}
		}
	}
	r.Wait, r.EndToEnd = distOf(wait), distOf(e2e)
	for p, v := range byPrio {
		r.ByPriority[p] = distOf(v)
	}
	if !last.IsZero() {
		r.DrainSecs = last.Sub(first).Seconds()
		if r.DrainSecs > 0 {
			r.Throughput = float64(r.Completed+r.Failed) / r.DrainSecs
		}
	}
}
