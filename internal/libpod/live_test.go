//go:build linux

package libpod

import (
	"net/http"
	"net/http/httputil"
	"os"
	"strings"
	"testing"
)

// The only live mutations are newly named, helper-managed resources. The
// fixture never uses force removal of a volume or network, even on failure.
func TestLiveOwnership(t *testing.T) {
	if os.Getenv("LIBPOD_LIVE") != "1" {
		t.Skip("requires rootless Podman")
	}
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Proxy both consumer and helper through an independent namespace check.
	proxy := &httputil.ReverseProxy{Transport: c.transport, Rewrite: func(r *httputil.ProxyRequest) { r.Out.URL.Scheme = "http"; r.Out.URL.Host = "localhost" }}
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v5.4.2/libpod/") || strings.Contains(r.URL.Path, "..") || strings.Contains(r.URL.Path, "prune") {
			t.Errorf("forbidden route %s", r.URL)
			http.NotFound(w, r)
			return
		}
		t.Log(r.Method, r.URL.RequestURI())
		proxy.ServeHTTP(w, r)
	})
	c, err = New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	created := make([]Resource, 0, 4)
	defer func() {
		if s := sessionFor(c.Socket); s.writer != nil {
			closeSession(t, c)
		}
		for _, r := range created {
			err := c.JSON(t.Context(), "GET", "/"+string(r.Kind)+"/"+r.Name+"/json", nil, nil, nil)
			if !IsStatus(err, 404) {
				t.Errorf("%s %s after EOF: %v", r.Kind, r.Name, err)
			} else {
				t.Log(r.Kind, r.Name, "absent")
			}
		}
	}()
	for _, k := range []Kind{Volume, Network, Volume} {
		r, err := c.Create(t.Context(), k, map[string]any{"name": ""})
		if err != nil {
			t.Fatal(err)
		}
		created = append(created, r)
		t.Log(k, r.Name)
		if _, err = c.Create(t.Context(), k, map[string]any{"name": r.Name, "IgnoreIfExists": true}); !IsStatus(err, 409) {
			t.Fatal("expected preexisting resource conflict", err)
		}
	}
	if image := os.Getenv("LIBPOD_CACHED_IMAGE"); image != "" {
		name := "tc-go-check-" + token()
		t.Log(Container, name)
		r, err := c.Create(t.Context(), Container, map[string]any{"name": name, "image": image, "command": []string{"true"}})
		if err != nil {
			t.Fatal(err)
		}
		created = append(created, r)
	}
	if err = c.Remove(t.Context(), created[2]); err != nil {
		t.Fatal(err)
	}
}
