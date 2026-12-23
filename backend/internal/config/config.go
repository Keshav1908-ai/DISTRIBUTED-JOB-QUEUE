// Package config loads settings from the environment, optionally seeded from
// a .env file. Real environment variables always win over the file.
package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Env         string // development | production
	HTTPAddr    string
	DBPath      string
	LogLevel    string // debug | info | warn | error
	LogFormat   string // json | text
	CORSOrigins []string

	// Job defaults applied when a submission omits them.
	DefaultMaxRetries     int
	DefaultTimeoutSeconds int
	MaxPayloadBytes       int

	// Worker pool.
	Workers           int
	WorkerConcurrency int
	EmbeddedWorkers   bool

	// Reliability tuning.
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	TimeoutGrace      time.Duration
	AgingInterval     time.Duration
	DispatchBuffer    int

	// Protection and observability.
	MaxPending       int     // 0 = unlimited; above it submissions get 429
	APIRateLimit     float64 // req/s per client IP; 0 disables
	APIRateBurst     int
	SchedulerTick    time.Duration
	MetricsInterval  time.Duration
	MetricsRetention time.Duration

	// UIDir is the built dashboard served at /; missing = API only.
	UIDir string

	ShutdownTimeout time.Duration
}

// Load reads envFile (if it exists) then the process environment.
func Load(envFile string) (Config, error) {
	if envFile != "" {
		if err := loadDotEnv(envFile); err != nil && !os.IsNotExist(err) {
			return Config{}, err
		}
	}
	var errs []string
	c := Config{
		Env:                   str("QF_ENV", "development"),
		HTTPAddr:              str("QF_HTTP_ADDR", "127.0.0.1:8080"),
		DBPath:                str("QF_DB_PATH", "data/queueflow.db"),
		LogLevel:              str("QF_LOG_LEVEL", "info"),
		LogFormat:             str("QF_LOG_FORMAT", "text"),
		CORSOrigins:           list("QF_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"),
		DefaultMaxRetries:     integer("QF_DEFAULT_MAX_RETRIES", 3, &errs),
		DefaultTimeoutSeconds: integer("QF_DEFAULT_TIMEOUT_SECONDS", 60, &errs),
		MaxPayloadBytes:       integer("QF_MAX_PAYLOAD_BYTES", 256<<10, &errs),
		Workers:               integer("QF_WORKERS", 4, &errs),
		WorkerConcurrency:     integer("QF_WORKER_CONCURRENCY", 4, &errs),
		EmbeddedWorkers:       boolean("QF_EMBEDDED_WORKERS", true, &errs),
		ShutdownTimeout:       duration("QF_SHUTDOWN_TIMEOUT", 30*time.Second, &errs),
		LeaseTTL:              duration("QF_LEASE_TTL", 15*time.Second, &errs),
		HeartbeatInterval:     duration("QF_HEARTBEAT_INTERVAL", 2*time.Second, &errs),
		TimeoutGrace:          duration("QF_TIMEOUT_GRACE", 2*time.Second, &errs),
		AgingInterval:         duration("QF_AGING_INTERVAL", 15*time.Second, &errs),
		DispatchBuffer:        integer("QF_DISPATCH_BUFFER", 10000, &errs),
		MaxPending:            integer("QF_MAX_PENDING", 100000, &errs),
		APIRateLimit:          float("QF_API_RATE_LIMIT", 500, &errs),
		APIRateBurst:          integer("QF_API_RATE_BURST", 1000, &errs),
		SchedulerTick:         duration("QF_SCHEDULER_TICK", time.Second, &errs),
		MetricsInterval:       duration("QF_METRICS_INTERVAL", 10*time.Second, &errs),
		MetricsRetention:      duration("QF_METRICS_RETENTION", 7*24*time.Hour, &errs),
		UIDir:                 str("QF_UI_DIR", "../frontend/dist"),
	}
	if c.MaxPending < 0 {
		errs = append(errs, "QF_MAX_PENDING must be >= 0")
	}
	if c.APIRateLimit < 0 || c.APIRateBurst < 0 {
		errs = append(errs, "QF_API_RATE_LIMIT and QF_API_RATE_BURST must be >= 0")
	}
	if c.SchedulerTick < 100*time.Millisecond || c.SchedulerTick > time.Minute {
		errs = append(errs, "QF_SCHEDULER_TICK must be between 100ms and 1m")
	}
	if c.MetricsInterval < time.Second {
		errs = append(errs, "QF_METRICS_INTERVAL must be >= 1s")
	}
	if c.MetricsRetention < time.Hour {
		errs = append(errs, "QF_METRICS_RETENTION must be >= 1h")
	}
	if c.LeaseTTL < time.Second {
		errs = append(errs, "QF_LEASE_TTL must be >= 1s")
	}
	if c.HeartbeatInterval < 100*time.Millisecond || c.HeartbeatInterval > c.LeaseTTL/2 {
		errs = append(errs, "QF_HEARTBEAT_INTERVAL must be >= 100ms and at most half of QF_LEASE_TTL")
	}
	if c.DispatchBuffer < 100 {
		errs = append(errs, "QF_DISPATCH_BUFFER must be >= 100")
	}
	if c.DefaultMaxRetries < 0 || c.DefaultMaxRetries > 25 {
		errs = append(errs, "QF_DEFAULT_MAX_RETRIES must be 0..25")
	}
	if c.DefaultTimeoutSeconds < 1 || c.DefaultTimeoutSeconds > 3600 {
		errs = append(errs, "QF_DEFAULT_TIMEOUT_SECONDS must be 1..3600")
	}
	if c.Workers < 0 || c.Workers > 64 {
		errs = append(errs, "QF_WORKERS must be 0..64")
	}
	if c.WorkerConcurrency < 1 || c.WorkerConcurrency > 256 {
		errs = append(errs, "QF_WORKER_CONCURRENCY must be 1..256")
	}
	if c.MaxPayloadBytes < 1024 {
		errs = append(errs, "QF_MAX_PAYLOAD_BYTES must be >= 1024")
	}
	if len(errs) > 0 {
		return c, fmt.Errorf("config: %s", strings.Join(errs, "; "))
	}
	return c, nil
}

// loadDotEnv sets KEY=VALUE pairs that are not already in the environment.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && strings.IndexByte(v[1:], v[0]) >= 0 {
			// Quoted value: keep everything up to the closing quote.
			v = v[1 : 1+strings.IndexByte(v[1:], v[0])]
		} else if i := strings.Index(v, " #"); i >= 0 {
			// Unquoted value: strip an inline " # comment".
			v = strings.TrimSpace(v[:i])
		}
		if _, set := os.LookupEnv(k); !set {
			os.Setenv(k, v)
		}
	}
	return sc.Err()
}

func str(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func list(k, def string) []string {
	var out []string
	for _, p := range strings.Split(str(k, def), ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func integer(k string, def int, errs *[]string) int {
	v := str(k, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: not an integer: %q", k, v))
		return def
	}
	return n
}

func boolean(k string, def bool, errs *[]string) bool {
	v := str(k, "")
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: not a boolean: %q", k, v))
		return def
	}
	return b
}

func duration(k string, def time.Duration, errs *[]string) time.Duration {
	v := str(k, "")
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: not a duration: %q", k, v))
		return def
	}
	return d
}

func float(k string, def float64, errs *[]string) float64 {
	v := str(k, "")
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: not a number: %q", k, v))
		return def
	}
	return f
}
