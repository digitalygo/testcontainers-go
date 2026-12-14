//go:build linux

package libpod

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func socketServer(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(l) }()
	t.Cleanup(func() { _ = server.Close() })
	t.Setenv("CONTAINER_HOST", "unix://"+path)
	return path
}

func TestSocket(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://unused")
	t.Setenv("XDG_RUNTIME_DIR", "/tmp/run")
	t.Setenv("CONTAINER_HOST", "")
	for _, bad := range []string{"", "unix:", "unix:/path", "unix://remote/s", "unix:///", "unix:////foo", "unix:///a/../b", "unix:///s?", "unix:///s#", "unix:///s%00", "unix:///s%2Fother", "unix:///s\n", "tcp://localhost:123"} {
		t.Setenv("CONTAINER_HOST", bad)
		if path, err := Socket(); err == nil {
			t.Errorf("accepted %q as %q", bad, path)
		}
	}
	_ = os.Unsetenv("CONTAINER_HOST")
	if path, err := Socket(); err != nil || path != "/tmp/run/podman/podman.sock" {
		t.Fatal(path, err)
	}
	_ = os.Unsetenv("XDG_RUNTIME_DIR")
	if path, err := Socket(); err != nil || path != fmt.Sprintf("/run/user/%d/podman/podman.sock", os.Geteuid()) {
		t.Fatal(path, err)
	}
}

func info(w http.ResponseWriter, version string, rootless bool) {
	w.Header().Set("Libpod-API-Version", version)
	fmt.Fprintf(w, `{"version":{"Version":%q,"APIVersion":%q},"host":{"os":"linux","security":{"rootless":%t}}}`, version, version, rootless)
}

func TestProof(t *testing.T) {
	for _, tt := range []struct {
		version      string
		rootless, ok bool
	}{{"5.4.1", true, false}, {"5.4.2", false, false}, {"5.4.2-rc", true, false}, {"5.4.2", true, true}, {"5.10.0", true, true}} {
		socketServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v5.4.2/libpod/info" {
				t.Errorf("unexpected %s", r.URL)
			}
			info(w, tt.version, tt.rootless)
		})
		if _, err := New(t.Context()); (err == nil) != tt.ok {
			t.Errorf("%+v: %v", tt, err)
		}
	}
}

func TestRoutes(t *testing.T) {
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v5.4.2/libpod/info":
			info(w, "5.4.2", true)
		case "/v5.4.2/libpod/redirect":
			http.Redirect(w, r, "/docker", http.StatusTemporaryRedirect)
		case "/v5.4.2/libpod/stall":
			<-r.Context().Done()
		default:
			t.Errorf("unexpected %s", r.URL)
			http.NotFound(w, r)
		}
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"//docker", "/../docker", "/%2e%2e/docker", "/%252e%252e/docker", "/foo?test", "http://bad", "/redirect"} {
		_, err = c.Do(t.Context(), "GET", path, nil, nil, nil)
		if err == nil {
			t.Fatal(path)
		}
		if path == "/redirect" && !IsStatus(err, 307) {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err = c.Do(ctx, "GET", "/stall", nil, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestLiveInfo(t *testing.T) {
	if os.Getenv("LIBPOD_LIVE") != "1" {
		t.Skip("requires rootless Podman")
	}
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Log(c.Socket, c.Version)
}
