// Package sqlite implements store.Store on a local SQLite file using the
// pure-Go modernc.org/sqlite driver (no CGO, no server process).
//
// Concurrency model:
//   - writer: a pool of exactly ONE connection with _txlock=immediate. SQLite
//     allows one writer at a time anyway; funnelling writes through a single
//     connection turns lock contention into an orderly Go-side queue instead
//     of SQLITE_BUSY retries, and BEGIN IMMEDIATE takes the write lock up
//     front so read-then-write transactions cannot deadlock on upgrade.
//   - reader: a pool of query_only connections. In WAL mode readers never
//     block the writer and see a consistent snapshot.
package sqlite

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver

	"queueflow/internal/store"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// DB is the SQLite-backed store.
type DB struct {
	w          *sql.DB
	r          *sql.DB
	path       string
	now        func() time.Time
	maxPending int
}

var _ store.Store = (*DB)(nil)

// Options tune Open. Zero values are sensible defaults.
type Options struct {
	ReadConns int
	// MaxPending rejects new jobs once this many are pending system-wide
	// (0 = unlimited). Per-queue limits come from queues.max_depth.
	MaxPending int
	// Now overrides the clock (tests).
	Now func() time.Time
}

// Open creates the database file if needed, applies pending migrations and
// returns a ready store. path must be a plain filesystem path.
func Open(ctx context.Context, path string, opt Options) (*DB, error) {
	if path == "" {
		return nil, errors.New("sqlite: empty database path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: resolve path: %w", err)
	}
	if strings.ContainsRune(abs, '?') {
		return nil, fmt.Errorf("sqlite: database path may not contain '?': %s", abs)
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return nil, fmt.Errorf("sqlite: create data dir: %w", err)
	}

	// A plain path (no "file:" prefix) is split at the first '?' by the
	// driver, so characters such as '&' or spaces in the path are safe.
	base := abs + "?_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)" +
		"&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"

	w, err := sql.Open("sqlite", base+"&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("sqlite: open writer: %w", err)
	}
	w.SetMaxOpenConns(1)
	w.SetMaxIdleConns(1)
	w.SetConnMaxLifetime(0)
	w.SetConnMaxIdleTime(0)

	r, err := sql.Open("sqlite", base+"&_query_only=1")
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("sqlite: open reader: %w", err)
	}
	n := opt.ReadConns
	if n <= 0 {
		n = max(4, runtime.NumCPU())
	}
	r.SetMaxOpenConns(n)
	r.SetMaxIdleConns(n)

	db := &DB{w: w, r: r, path: abs, now: opt.Now, maxPending: opt.MaxPending}
	if db.now == nil {
		db.now = time.Now
	}
	if err := db.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Path returns the absolute database file path.
func (db *DB) Path() string { return db.path }

func (db *DB) Ping(ctx context.Context) error {
	if err := db.w.PingContext(ctx); err != nil {
		return err
	}
	return db.r.PingContext(ctx)
}

// Stall holds the single writer connection for d, blocking every write in
// the system. It is a chaos tool: it simulates a storage outage so the
// dashboard can show latency, backpressure and recovery. Capped at 15s.
func (db *DB) Stall(ctx context.Context, d time.Duration) error {
	if d <= 0 || d > 15*time.Second {
		return fmt.Errorf("stall duration must be in (0, 15s]")
	}
	tx, err := db.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	t := time.NewTimer(d)
	select {
	case <-t.C:
	case <-ctx.Done():
		t.Stop()
	}
	return tx.Rollback()
}

func (db *DB) Close() error {
	return errors.Join(db.r.Close(), db.w.Close())
}

// migrate applies embedded migrations in filename order, each in its own
// transaction, recording them in schema_migrations.
func (db *DB) migrate(ctx context.Context) error {
	if _, err := db.w.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    TEXT PRIMARY KEY,
		applied_at INTEGER NOT NULL
	)`); err != nil {
		return fmt.Errorf("sqlite: create schema_migrations: %w", err)
	}
	files, err := fs.Glob(migrationFS, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)

	for _, f := range files {
		version := strings.TrimSuffix(filepath.Base(f), ".sql")
		var exists int
		if err := db.w.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM schema_migrations WHERE version = ?`, version).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			continue
		}
		body, err := migrationFS.ReadFile(f)
		if err != nil {
			return err
		}
		err = db.tx(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, string(body)); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx,
				`INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`, version, ms(db.now()))
			return err
		})
		if err != nil {
			return fmt.Errorf("sqlite: migration %s: %w", version, err)
		}
	}
	return nil
}

// tx runs fn inside a write transaction (BEGIN IMMEDIATE via _txlock).
func (db *DB) tx(ctx context.Context, fn func(*sql.Tx) error) (err error) {
	tx, err := db.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// ---- time and null helpers ----

func ms(t time.Time) int64 { return t.UnixMilli() }

func msPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixMilli()
}

func fromMs(v int64) time.Time { return time.UnixMilli(v).UTC() }

func fromNullMs(v sql.NullInt64) *time.Time {
	if !v.Valid {
		return nil
	}
	t := fromMs(v.Int64)
	return &t
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}
