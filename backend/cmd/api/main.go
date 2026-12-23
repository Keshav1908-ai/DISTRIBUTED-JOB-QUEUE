// Command api runs the QueueFlow server: REST API, SQLite persistence, the
// control-plane loops (scheduler, lease reaper, heartbeat monitor) and, by
// default, an embedded worker pool.
//
//	go run ./cmd/api
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"queueflow/internal/api"
	"queueflow/internal/config"
	"queueflow/internal/engine"
	"queueflow/internal/handlers"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/queues"
	"queueflow/internal/store/sqlite"
	"queueflow/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "queueflow:", err)
		os.Exit(1)
	}
}

func run() error {
	envFile := flag.String("env", ".env", "optional .env file to load")
	flag.Parse()

	cfg, err := config.Load(*envFile)
	if err != nil {
		return err
	}
	log := logging.New("queueflow-api", cfg.LogLevel, cfg.LogFormat)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	openCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	db, err := sqlite.Open(openCtx, cfg.DBPath, sqlite.Options{})
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	log.Info("database ready", "path", db.Path())

	reg := worker.NewRegistry()
	handlers.Register(reg)

	eng := engine.New(engine.Config{
		EmbeddedWorkers: cfg.EmbeddedWorkers, Workers: cfg.Workers, Concurrency: cfg.WorkerConcurrency,
		LeaseTTL: cfg.LeaseTTL, HeartbeatInterval: cfg.HeartbeatInterval, TimeoutGrace: cfg.TimeoutGrace,
		AgingInterval: cfg.AgingInterval, DispatchBuffer: cfg.DispatchBuffer,
	}, db, reg, log)

	jobSvc := jobs.NewService(db, jobs.Defaults{
		MaxRetries: cfg.DefaultMaxRetries, TimeoutSeconds: cfg.DefaultTimeoutSeconds,
		MaxPayloadBytes: cfg.MaxPayloadBytes,
	}, log)
	jobSvc.SetEnqueuer(eng)
	queueSvc := queues.NewService(db, log)
	queueSvc.SetObserver(eng.QueueChanged)

	startCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	err = eng.Start(startCtx)
	cancel()
	if err != nil {
		return err
	}

	srv := api.New(api.Deps{Store: db, Jobs: jobSvc, Queues: queueSvc, Engine: eng, Log: log}, api.Options{
		CORSOrigins: cfg.CORSOrigins, MaxPayloadBytes: cfg.MaxPayloadBytes, HandlerTypes: reg.Types(),
	})

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		// WriteTimeout is left at 0 so SSE streams are not cut off;
		// non-streaming handlers are bounded by their request contexts.
		IdleTimeout:    120 * time.Second,
		MaxHeaderBytes: 1 << 20,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("http server listening", "addr", "http://"+cfg.HTTPAddr, "env", cfg.Env)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
			eng.Stop(shutCtx)
			cancel()
			return fmt.Errorf("http server: %w", err)
		}
	case <-ctx.Done():
		log.Info("shutdown signal received; draining")
	}

	// Order: stop taking requests, then drain workers (finish or release
	// in-flight jobs), then close the database (deferred).
	shutCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpSrv.Shutdown(shutCtx); err != nil {
		log.Error("http shutdown", "error", err)
	}
	eng.Stop(shutCtx)
	log.Info("shutdown complete")
	return nil
}
