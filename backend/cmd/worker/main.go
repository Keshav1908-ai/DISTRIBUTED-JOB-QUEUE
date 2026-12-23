// Command worker runs a standalone worker process. It shares only the SQLite
// database file with the api process and claims jobs with an atomic
// pick-and-claim statement, so several worker processes (and the api's
// embedded workers) can run side by side without double execution.
//
// The api process must be running: it owns the control-plane loops that
// promote scheduled/retrying jobs and recover expired leases.
//
//	go run ./cmd/worker -workers 2 -concurrency 4
//
// Kill it with Ctrl+C for a graceful drain, or terminate it abruptly
// (taskkill /F, kill -9) to watch the api detect the dead worker and
// recover its jobs.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"queueflow/internal/config"
	"queueflow/internal/handlers"
	"queueflow/internal/logging"
	"queueflow/internal/store/sqlite"
	"queueflow/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "queueflow-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	envFile := flag.String("env", ".env", "optional .env file to load")
	workers := flag.Int("workers", 1, "number of logical workers in this process")
	conc := flag.Int("concurrency", 0, "slots per worker (default QF_WORKER_CONCURRENCY)")
	name := flag.String("name", "", "worker ID prefix (default: random)")
	flag.Parse()

	cfg, err := config.Load(*envFile)
	if err != nil {
		return err
	}
	if *conc <= 0 {
		*conc = cfg.WorkerConcurrency
	}
	log := logging.New("queueflow-worker", cfg.LogLevel, cfg.LogFormat)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := sqlite.Open(ctx, cfg.DBPath, sqlite.Options{ReadConns: 2})
	if err != nil {
		return err
	}
	defer db.Close()

	reg := worker.NewRegistry()
	handlers.Register(reg)

	prefix := *name
	if prefix == "" {
		host, _ := os.Hostname()
		prefix = fmt.Sprintf("ext-%s-%d", host, os.Getpid())
	}
	pool := worker.NewPool(worker.Config{
		Workers: *workers, Concurrency: *conc, Mode: "standalone", IDPrefix: prefix,
		LeaseTTL: cfg.LeaseTTL, HeartbeatInterval: cfg.HeartbeatInterval, TimeoutGrace: cfg.TimeoutGrace,
	}, db, &worker.PollSource{Store: db, TTL: cfg.LeaseTTL, AgingInterval: cfg.AgingInterval,
		MinPoll: 50 * time.Millisecond, MaxPoll: time.Second}, reg, log)

	log.Info("standalone worker starting", "db", db.Path(), "workers", *workers, "concurrency", *conc)
	pool.Start()
	<-ctx.Done()

	shutCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	pool.Stop(shutCtx)
	return nil
}
