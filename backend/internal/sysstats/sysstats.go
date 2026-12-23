// Package sysstats samples this process's CPU and memory usage using only
// the standard library (no cgo, no external agents).
package sysstats

import (
	"runtime"
	"sync"
	"time"
)

// Sample is one reading for the current process.
type Sample struct {
	// CPUPercent is process CPU time over wall time since the previous
	// reading, normalised to all cores (0–100).
	CPUPercent float64
	// MemBytes is memory obtained from the OS by the Go runtime (≈ RSS).
	MemBytes   int64
	Goroutines int
}

// Sampler caches readings so many workers in one process share one sample.
type Sampler struct {
	mu       sync.Mutex
	lastCPU  time.Duration
	lastWall time.Time
	last     Sample
	minGap   time.Duration
}

func NewSampler() *Sampler {
	s := &Sampler{minGap: time.Second}
	s.lastCPU, _ = processCPUTime()
	s.lastWall = time.Now()
	return s
}

// Read returns a sample no older than ~1s.
func (s *Sampler) Read() Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if now.Sub(s.lastWall) < s.minGap && s.last.MemBytes != 0 {
		return s.last
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	out := Sample{MemBytes: int64(ms.Sys), Goroutines: runtime.NumGoroutine()}
	if cpu, ok := processCPUTime(); ok {
		wall := now.Sub(s.lastWall)
		if wall > 0 {
			pct := float64(cpu-s.lastCPU) / float64(wall) / float64(runtime.NumCPU()) * 100
			out.CPUPercent = min(100, max(0, pct))
		}
		s.lastCPU = cpu
	}
	s.lastWall = now
	s.last = out
	return out
}
