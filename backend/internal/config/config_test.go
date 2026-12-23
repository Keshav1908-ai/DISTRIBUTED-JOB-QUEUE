package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDotEnvAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, ".env")
	os.WriteFile(f, []byte("# comment\nQF_WORKERS=7\nexport QF_HTTP_ADDR=\"127.0.0.1:9999\"\nQF_LOG_LEVEL=debug\n"), 0o644)
	t.Setenv("QF_LOG_LEVEL", "warn") // real env wins over the file
	t.Setenv("QF_WORKERS", "")       // empty real env still counts as "set"; falls back to default
	c, err := Load(f)
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != "127.0.0.1:9999" || c.LogLevel != "warn" || c.Workers != 4 {
		t.Fatalf("got %+v", c)
	}
}

func TestDotEnvInlineCommentsAndQuotes(t *testing.T) {
	f := filepath.Join(t.TempDir(), ".env")
	os.WriteFile(f, []byte("QF_LOG_FORMAT=json      # text | json\nQF_DB_PATH=\"data/my # db.db\" # note\n"), 0o644)
	t.Setenv("QF_LOG_FORMAT", "")
	os.Unsetenv("QF_LOG_FORMAT")
	os.Unsetenv("QF_DB_PATH")
	t.Cleanup(func() { os.Unsetenv("QF_LOG_FORMAT"); os.Unsetenv("QF_DB_PATH") })
	c, err := Load(f)
	if err != nil {
		t.Fatal(err)
	}
	if c.LogFormat != "json" || c.DBPath != "data/my # db.db" {
		t.Fatalf("got format=%q db=%q", c.LogFormat, c.DBPath)
	}
}

func TestInvalidValues(t *testing.T) {
	t.Setenv("QF_WORKERS", "lots")
	t.Setenv("QF_DEFAULT_TIMEOUT_SECONDS", "0")
	if _, err := Load(""); err == nil {
		t.Fatal("expected config error")
	}
}

func TestMissingEnvFileIsFine(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.env")); err != nil {
		t.Fatal(err)
	}
}
