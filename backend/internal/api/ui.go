package api

import (
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/gin-gonic/gin"
)

// uiHandler serves the built dashboard (frontend/dist) with a single-page
// app fallback: unknown non-API paths get index.html so client-side routes
// like /jobs/<id> survive a reload. Hashed assets are cached for a year.
//
// Returns nil when dir has no index.html (dashboard not built): API-only.
func uiHandler(dir string) func(c *gin.Context) bool {
	if dir == "" {
		return nil
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil
	}
	if _, err := os.Stat(filepath.Join(root, "index.html")); err != nil {
		return nil
	}
	fs := http.Dir(root)
	return func(c *gin.Context) bool {
		if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
			return false
		}
		p := c.Request.URL.Path
		if strings.HasPrefix(p, "/api/") || p == "/metrics" || p == "/health" || p == "/ready" {
			return false
		}
		clean := path.Clean("/" + p)
		// http.Dir rejects ".." and resolves inside root only.
		if f, err := fs.Open(clean); err == nil {
			st, serr := f.Stat()
			f.Close()
			if serr == nil && !st.IsDir() {
				if strings.HasPrefix(clean, "/assets/") {
					c.Header("Cache-Control", "public, max-age=31536000, immutable")
				}
				c.FileFromFS(clean, fs)
				return true
			}
		}
		if path.Ext(clean) != "" {
			return false // a missing asset is a real 404, not the app
		}
		c.Header("Cache-Control", "no-cache")
		c.File(filepath.Join(root, "index.html"))
		return true
	}
}
