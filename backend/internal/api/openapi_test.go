package api

import (
	"encoding/json"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"testing"

	"queueflow/internal/store/sqlite"
)

// TestOpenAPIMatchesRoutes fails when a route is added without documenting
// it, or the spec documents a route that doesn't exist.
func TestOpenAPIMatchesRoutes(t *testing.T) {
	b, err := openapiJSON()
	if err != nil {
		t.Fatalf("spec is not valid YAML: %v", err)
	}
	var spec struct {
		OpenAPI string                                `json:"openapi"`
		Paths   map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(b, &spec); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(spec.OpenAPI, "3.") {
		t.Fatalf("openapi version %q", spec.OpenAPI)
	}
	documented := map[string]bool{}
	for path, ops := range spec.Paths {
		for method := range ops {
			if method == "parameters" {
				continue
			}
			documented[strings.ToUpper(method)+" "+path] = true
		}
	}

	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	srv := h.srv
	param := regexp.MustCompile(`:([a-z_]+)`)
	routed := map[string]bool{}
	for _, r := range srv.router.Routes() {
		routed[r.Method+" "+param.ReplaceAllString(r.Path, "{$1}")] = true
	}
	var missing, extra []string
	for k := range routed {
		if !documented[k] {
			missing = append(missing, k)
		}
	}
	for k := range documented {
		if !routed[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("spec out of date\n  routes not documented: %v\n  documented but not routed: %v", missing, extra)
	}
}

// TestOpenAPIRefsResolve catches typos in $ref targets.
func TestOpenAPIRefsResolve(t *testing.T) {
	b, err := openapiJSON()
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	var walk func(v any)
	checked := 0
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			if ref, ok := x["$ref"].(string); ok {
				checked++
				var cur any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					m, ok := cur.(map[string]any)
					if !ok || m[part] == nil {
						t.Errorf("unresolved $ref %s", ref)
						return
					}
					cur = m[part]
				}
			}
			for _, c := range x {
				walk(c)
			}
		case []any:
			for _, c := range x {
				walk(c)
			}
		}
	}
	walk(doc)
	if checked < 50 {
		t.Fatalf("only %d refs found; spec not parsed as expected", checked)
	}
}

func TestOpenAPIServed(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	w := h.do("GET", "/api/openapi.json", "")
	if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Type"), "json") || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("json: %d %s", w.Code, w.Header().Get("Content-Type"))
	}
	w = h.do("GET", "/api/openapi.yaml", "")
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Body.String(), "openapi: 3.1.0") {
		t.Fatalf("yaml: %d", w.Code)
	}
}
