package handlers

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sort"

	"queueflow/internal/jobs"
)

// Workload presets for the dashboard's demo generator. Each produces jobs
// for the demo handlers; Build is pure so it can be tested and reused.

type DemoQueue struct {
	Name, Description, Policy string
	Concurrency               int
}

// DemoQueues are created on demand by the workload endpoint.
var DemoQueues = []DemoQueue{
	{"emails", "Transactional and marketing email delivery", "aging", 8},
	{"reports", "PDF/CSV report generation", "strict", 2},
	{"files", "Upload processing: thumbnails, virus scan, transcoding", "aging", 4},
	{"ai-inference", "Batched model inference requests", "weighted", 2},
}

type template struct {
	queue, typ, name string
	payload          func(i int) map[string]any
	timeout          int
}

var templates = map[string]template{
	"email": {"emails", "email.send", "send-email", func(i int) map[string]any {
		return map[string]any{"to": fmt.Sprintf("user%d@example.com", i), "template": "welcome", "duration_ms": 150 + rand.IntN(400)}
	}, 0},
	"report": {"reports", "report.generate", "generate-report", func(i int) map[string]any {
		return map[string]any{"report_id": fmt.Sprintf("RPT-%05d", i), "format": "pdf", "duration_ms": 1500 + rand.IntN(3000)}
	}, 0},
	"file": {"files", "file.process", "process-upload", func(i int) map[string]any {
		return map[string]any{"file_id": fmt.Sprintf("F-%05d", i), "size_kb": 50 + rand.IntN(20000), "duration_ms": 400 + rand.IntN(1500)}
	}, 0},
	"ai": {"ai-inference", "ai.inference", "run-inference", func(i int) map[string]any {
		return map[string]any{"model": "sentiment-v2", "batch": 8 + rand.IntN(56), "duration_ms": 800 + rand.IntN(2500)}
	}, 0},
	"flaky": {"default", "demo.flaky", "flaky-sync", func(i int) map[string]any {
		return map[string]any{"fail_rate": 0.6, "duration_ms": 300}
	}, 0},
	"failing": {"default", "demo.always_fail", "broken-webhook", func(i int) map[string]any {
		return map[string]any{"error": "upstream returned 500", "duration_ms": 100}
	}, 0},
	"permanent": {"default", "demo.permanent_fail", "invalid-customer", func(i int) map[string]any {
		return map[string]any{"customer_id": fmt.Sprintf("C-%d", i)}
	}, 0},
	"panic": {"default", "demo.panic", "buggy-handler", func(i int) map[string]any { return map[string]any{} }, 0},
	"long": {"default", "demo.long_running", "nightly-reindex", func(i int) map[string]any {
		return map[string]any{"duration_ms": 15000 + rand.IntN(15000)}
	}, 60},
	"timeout": {"default", "demo.timeout", "stuck-export", func(i int) map[string]any {
		return map[string]any{"duration_ms": 30000}
	}, 3},
	"instant": {"default", "email.send", "instant-noop", func(i int) map[string]any {
		return map[string]any{"duration_ms": 5}
	}, 0},
}

type preset struct {
	Description string         `json:"description"`
	Mix         map[string]int `json:"mix"` // template → weight
	Priorities  [4]int         `json:"-"`   // critical, high, normal, low weights
	MaxRetries  int            `json:"-"`
}

var presets = map[string]preset{
	"mixed": {"Realistic mix of emails, reports, files, AI and some failures",
		map[string]int{"email": 35, "report": 15, "file": 20, "ai": 15, "flaky": 10, "failing": 3, "long": 2}, [4]int{5, 20, 55, 20}, 3},
	"emails":    {"Burst of short email jobs", map[string]int{"email": 1}, [4]int{0, 10, 80, 10}, 3},
	"reports":   {"Slow report generation jobs", map[string]int{"report": 1}, [4]int{0, 20, 60, 20}, 3},
	"files":     {"File processing jobs", map[string]int{"file": 1}, [4]int{0, 10, 70, 20}, 3},
	"ai":        {"AI inference jobs", map[string]int{"ai": 1}, [4]int{10, 30, 50, 10}, 3},
	"failing":   {"Jobs that fail and land in the DLQ", map[string]int{"failing": 3, "flaky": 3, "permanent": 2, "panic": 1}, [4]int{0, 0, 100, 0}, 2},
	"long":      {"Long-running jobs (crash a worker while they run)", map[string]int{"long": 1}, [4]int{0, 0, 100, 0}, 3},
	"timeouts":  {"Jobs that exceed their timeout", map[string]int{"timeout": 1}, [4]int{0, 0, 100, 0}, 1},
	"priority":  {"Equal mix of all priorities (watch critical jump the line)", map[string]int{"file": 1}, [4]int{25, 25, 25, 25}, 3},
	"load-test": {"Near-instant jobs for throughput testing", map[string]int{"instant": 1}, [4]int{5, 15, 60, 20}, 3},
}

// PresetInfo is the presets listing for the UI.
type PresetInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

func Presets() []PresetInfo {
	out := make([]PresetInfo, 0, len(presets))
	for k, p := range presets {
		out = append(out, PresetInfo{k, p.Description})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// WorkloadRequest asks for Count jobs of a preset.
type WorkloadRequest struct {
	Preset string `json:"preset"`
	Count  int    `json:"count"`
	// Priority overrides the preset's priority mix when set.
	Priority string `json:"priority"`
	// Queue overrides every template's queue when set.
	Queue string `json:"queue"`
}

// Build turns a workload request into submit requests. seq offsets names.
func Build(req WorkloadRequest, seq int) ([]jobs.SubmitRequest, error) {
	if req.Preset == "" {
		req.Preset = "mixed"
	}
	p, ok := presets[req.Preset]
	if !ok {
		return nil, fmt.Errorf("unknown preset %q", req.Preset)
	}
	if req.Count < 1 || req.Count > 5000 {
		return nil, fmt.Errorf("count must be between 1 and 5000")
	}
	keys := make([]string, 0, len(p.Mix))
	total := 0
	for k, w := range p.Mix {
		keys = append(keys, k)
		total += w
	}
	sort.Strings(keys)
	ptotal := p.Priorities[0] + p.Priorities[1] + p.Priorities[2] + p.Priorities[3]
	levels := [4]string{"critical", "high", "normal", "low"}
	out := make([]jobs.SubmitRequest, 0, req.Count)
	for i := 0; i < req.Count; i++ {
		r := rand.IntN(total)
		var t template
		for _, k := range keys {
			if r -= p.Mix[k]; r < 0 {
				t = templates[k]
				break
			}
		}
		prio := req.Priority
		if prio == "" {
			r := rand.IntN(ptotal)
			for l, w := range p.Priorities {
				if r -= w; r < 0 {
					prio = levels[l]
					break
				}
			}
		}
		q := t.queue
		if req.Queue != "" {
			q = req.Queue
		}
		payload, _ := json.Marshal(t.payload(seq + i))
		retries := p.MaxRetries
		sr := jobs.SubmitRequest{Name: t.name, Type: t.typ, Queue: q, Payload: payload, Priority: prio,
			MaxRetries: &retries, Retry: &jobs.RetryPolicy{Strategy: "exponential_jitter"}}
		base := int64(500)
		sr.Retry.BaseDelayMs = &base
		if t.timeout > 0 {
			to := t.timeout
			sr.Timeout = &to
		}
		out = append(out, sr)
	}
	return out, nil
}
