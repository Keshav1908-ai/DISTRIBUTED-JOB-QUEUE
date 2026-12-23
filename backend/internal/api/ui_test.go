package api

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"queueflow/internal/store/sqlite"
)

func TestDashboardServing(t *testing.T) {
	dir := t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(filepath.Join(dir, "assets"), 0o755))
	must(os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html><div id=root></div>"), 0o644))
	must(os.WriteFile(filepath.Join(dir, "assets", "app-abc.js"), []byte("console.log(1)"), 0o644))
	// A file outside the UI dir that traversal must never reach.
	must(os.WriteFile(filepath.Join(filepath.Dir(dir), "secret.txt"), []byte("nope"), 0o644))

	h := newOpsHarness(t, sqlite.Options{}, Options{UIDir: dir}, false)

	if w := h.do("GET", "/", ""); w.Code != 200 || !strings.Contains(w.Body.String(), "id=root") {
		t.Fatalf("index: %d %q", w.Code, w.Body)
	}
	// Client-side routes fall back to index.html.
	w := h.do("GET", "/jobs/0190abcd", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "id=root") || w.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("spa fallback: %d %q %q", w.Code, w.Body, w.Header().Get("Cache-Control"))
	}
	if w.Header().Get("Content-Security-Policy") == "" {
		t.Fatal("dashboard pages must carry a CSP")
	}
	w = h.do("GET", "/assets/app-abc.js", "")
	if w.Code != 200 || !strings.Contains(w.Header().Get("Cache-Control"), "immutable") {
		t.Fatalf("asset: %d %q", w.Code, w.Header().Get("Cache-Control"))
	}
	// Missing assets are real 404s, not the app shell.
	if w := h.do("GET", "/assets/missing.js", ""); w.Code != http.StatusNotFound {
		t.Fatalf("missing asset: %d", w.Code)
	}
	for _, p := range []string{"/../secret.txt", "/assets/../../secret.txt", "/%2e%2e/secret.txt"} {
		if w := h.do("GET", p, ""); strings.Contains(w.Body.String(), "nope") {
			t.Fatalf("traversal %s leaked a file", p)
		}
	}
	// Unknown API routes keep the JSON 404.
	w = h.do("GET", "/api/v1/nope", "")
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "not_found") {
		t.Fatalf("api 404: %d %q", w.Code, w.Body)
	}
	if w := h.do("POST", "/jobs", ""); w.Code != http.StatusNotFound {
		t.Fatalf("POST to a page path: %d", w.Code)
	}
}

func TestDashboardMissingMeansAPIOnly(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{UIDir: filepath.Join(t.TempDir(), "nope")}, false)
	w := h.do("GET", "/", "")
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "not_found") {
		t.Fatalf("no UI: %d %q", w.Code, w.Body)
	}
}
