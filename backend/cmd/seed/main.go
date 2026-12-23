// Command seed fills a running QueueFlow server with demo queues and jobs via
// the public REST API (so it exercises the same validation as real clients).
//
//	go run ./cmd/seed -n 200
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type queueSpec struct {
	Name, Description, Policy string
	Concurrency               int
}

var demoQueues = []queueSpec{
	{"emails", "Transactional and marketing email delivery", "aging", 8},
	{"reports", "PDF/CSV report generation", "strict", 2},
	{"files", "Upload processing: thumbnails, virus scan, transcoding", "aging", 4},
	{"ai-inference", "Batched model inference requests", "weighted", 2},
}

type jobSpec struct {
	queue, typ, name string
	payload          func(i int) map[string]any
	weight           int
}

// The demo handlers registered in Phase 2 interpret these payload fields:
// duration_ms (simulated work), fail_rate (0..1 chance an attempt fails).
var demoJobs = []jobSpec{
	{"emails", "email.send", "send-welcome-email", func(i int) map[string]any {
		return map[string]any{"to": fmt.Sprintf("user%d@example.com", i), "template": "welcome", "duration_ms": 150 + rand.IntN(400)}
	}, 35},
	{"reports", "report.generate", "generate-monthly-report", func(i int) map[string]any {
		return map[string]any{"report_id": fmt.Sprintf("RPT-%04d", 1000+i), "format": "pdf", "duration_ms": 1500 + rand.IntN(3000)}
	}, 15},
	{"files", "file.process", "process-upload", func(i int) map[string]any {
		return map[string]any{"file_id": fmt.Sprintf("F-%05d", i), "size_kb": 50 + rand.IntN(20000), "duration_ms": 400 + rand.IntN(1500)}
	}, 20},
	{"ai-inference", "ai.inference", "run-inference", func(i int) map[string]any {
		return map[string]any{"model": "sentiment-v2", "batch": 8 + rand.IntN(56), "duration_ms": 800 + rand.IntN(2500)}
	}, 15},
	{"default", "demo.flaky", "flaky-third-party-sync", func(i int) map[string]any {
		return map[string]any{"endpoint": "https://api.example.com/sync", "fail_rate": 0.6, "duration_ms": 300}
	}, 10},
	{"default", "demo.always_fail", "broken-webhook", func(i int) map[string]any {
		return map[string]any{"fail_rate": 1.0, "error": "upstream returned 500", "duration_ms": 100}
	}, 3},
	{"default", "demo.long_running", "nightly-reindex", func(i int) map[string]any {
		return map[string]any{"duration_ms": 20000 + rand.IntN(20000)}
	}, 2},
}

func main() {
	api := flag.String("api", "http://127.0.0.1:8080", "QueueFlow base URL")
	n := flag.Int("n", 100, "number of jobs to submit")
	conc := flag.Int("c", 8, "concurrent submitters")
	delayed := flag.Float64("delayed", 0.1, "fraction of jobs scheduled 10s–10m in the future")
	flag.Parse()

	client := &http.Client{Timeout: 10 * time.Second}
	if err := ping(client, *api); err != nil {
		fmt.Fprintf(os.Stderr, "seed: server not reachable at %s: %v\n(start it with: go run ./cmd/api)\n", *api, err)
		os.Exit(1)
	}

	for _, q := range demoQueues {
		code, body, err := post(client, *api+"/api/v1/queues", map[string]any{
			"name": q.Name, "description": q.Description, "priority_policy": q.Policy, "max_concurrency": q.Concurrency,
		}, "")
		switch {
		case err != nil:
			fail("create queue %s: %v", q.Name, err)
		case code == http.StatusCreated:
			fmt.Printf("created queue %-13s (%s)\n", q.Name, q.Policy)
		case code == http.StatusConflict:
			fmt.Printf("queue %-13s already exists\n", q.Name)
		default:
			fail("create queue %s: HTTP %d %s", q.Name, code, body)
		}
	}

	total := 0
	for _, j := range demoJobs {
		total += j.weight
	}
	pick := func() jobSpec {
		r := rand.IntN(total)
		for _, j := range demoJobs {
			if r -= j.weight; r < 0 {
				return j
			}
		}
		return demoJobs[0]
	}
	prio := func() string {
		switch r := rand.IntN(100); {
		case r < 5:
			return "critical"
		case r < 25:
			return "high"
		case r < 80:
			return "normal"
		default:
			return "low"
		}
	}

	var (
		ok, failed atomic.Int64
		wg         sync.WaitGroup
		next       atomic.Int64
	)
	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1))
				if i > *n {
					return
				}
				spec := pick()
				req := map[string]any{
					"name": spec.name, "type": spec.typ, "queue": spec.queue,
					"priority": prio(), "payload": spec.payload(i),
					"max_retries": 3, "retry": map[string]any{"strategy": "exponential_jitter", "base_delay_ms": 1000},
				}
				if spec.typ == "demo.long_running" {
					req["timeout"] = 60
				}
				if rand.Float64() < *delayed {
					req["delay_seconds"] = 10 + rand.IntN(590)
				}
				code, body, err := post(client, *api+"/api/v1/jobs", req, fmt.Sprintf("seed-%d-%d", start.UnixNano(), i))
				if err != nil || code != http.StatusCreated {
					failed.Add(1)
					fmt.Fprintf(os.Stderr, "job %d: HTTP %d %v %s\n", i, code, err, body)
					continue
				}
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	fmt.Printf("submitted %d jobs (%d failed) in %s — %.0f jobs/s\n", ok.Load(), failed.Load(),
		el.Round(time.Millisecond), float64(ok.Load())/el.Seconds())
	if failed.Load() > 0 {
		os.Exit(1)
	}
}

func ping(c *http.Client, api string) error {
	resp, err := c.Get(api + "/ready")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

func post(c *http.Client, url string, v any, idemKey string) (int, string, error) {
	b, _ := json.Marshal(v)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, string(body), nil
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "seed: "+format+"\n", args...)
	os.Exit(1)
}
