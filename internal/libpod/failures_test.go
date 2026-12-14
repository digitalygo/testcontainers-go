//go:build linux

package libpod

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestUpgradeCancellation(t *testing.T) {
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix+"/info" {
			info(w, "5.4.2", true)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: tcp\r\nConnection: Upgrade\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(io.Discard, conn)
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	resp, err := c.Do(ctx, "POST", "/exec/abc/start", nil, nil, http.Header{"Connection": {"Upgrade"}, "Upgrade": {"tcp"}})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	done := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, resp.Body); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("upgrade survived context cancellation")
	}
}

func TestConformanceReadiness(t *testing.T) {
	var requests atomic.Int32
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != prefix+"/info" {
			t.Error("created before helper ready")
			http.NotFound(w, r)
			return
		}
		info(w, "5.4.2", requests.Add(1) == 1)
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Create(t.Context(), Container, map[string]any{}); err == nil || requests.Load() != 2 {
		t.Fatal("failed to reject rootful helper", err)
	}
}

func TestConformanceLostReply(t *testing.T) {
	// This fixture exits while the real helper is awaiting the daemon response.
	// The daemon does not complete its POST until the fixture has exited.
	if os.Getenv("TC_LIBPOD_CHILD") == "inflight" {
		c, err := New(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = c.Create(context.Background(), Volume, map[string]any{"name": "inflight"}) }()
		var b [1]byte
		_, _ = os.Stdin.Read(b[:])
		return
	}
	posted := make(chan struct{})
	release := make(chan struct{})
	removed := make(chan struct{})
	var created atomic.Bool
	var volume map[string]any
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == prefix+"/info":
			info(w, "5.4.2", true)
		case r.Method == http.MethodPost && r.URL.Path == prefix+"/volumes/create":
			if err := json.NewDecoder(r.Body).Decode(&volume); err != nil {
				t.Error(err)
				return
			}
			volume["CreatedAt"] = "now"
			close(posted)
			<-release
			created.Store(true)
			_ = json.NewEncoder(w).Encode(volume)
		case r.Method == http.MethodGet && r.URL.Path == prefix+"/volumes/inflight/json":
			if !created.Load() {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(volume)
		case r.Method == http.MethodDelete && r.URL.RequestURI() == prefix+"/volumes/inflight":
			w.WriteHeader(http.StatusNoContent)
			close(removed)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	})
	cmd := exec.Command("/proc/self/exe", "-test.run=^TestConformanceLostReply$")
	cmd.Env = append(os.Environ(), "TC_LIBPOD_CHILD=inflight")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-posted:
	case <-time.After(8 * time.Second):
		close(release)
		_ = stdin.Close()
		_ = cmd.Wait()
		t.Fatal("POST did not reach daemon")
	}
	_, _ = stdin.Write([]byte{1})
	err = cmd.Wait()
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-removed:
	case <-time.After(8 * time.Second):
		t.Fatal("lost create result on EOF")
	}
}

func TestConformanceNetworkReport(t *testing.T) {
	id := strings.Repeat("1", 64)
	var deletes atomic.Int32
	var labels map[string]string
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == prefix+"/info":
			info(w, "5.4.2", true)
			return
		case r.Method == http.MethodPost:
			var body inspection
			_ = json.NewDecoder(r.Body).Decode(&body)
			labels = body.Labels
		case r.Method == http.MethodDelete:
			deletes.Add(1)
			_, _ = io.WriteString(w, `[{"Err":{}}]`)
			return
		case r.Method == http.MethodGet && labels == nil:
			http.NotFound(w, r)
			return
		case r.Method == http.MethodGet && deletes.Load() > 0:
			id = strings.Repeat("2", 64)
		}
		_ = json.NewEncoder(w).Encode(inspection{ID: id, Name: "net", Labels: labels})
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Create(t.Context(), Network, map[string]any{"name": "net"})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Remove(t.Context(), r); err == nil {
		t.Error("treated 200 with failed network removal as success")
	}
	closeSession(t, c)
	if deletes.Load() != 1 {
		t.Fatal("removed replacement network")
	}
}

func TestConformanceCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var created atomic.Bool
	var obj inspection
	var attempts atomic.Int32
	removed := make(chan struct{})
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == prefix+"/info":
			info(w, "5.4.2", true)
			return
		case r.Method == http.MethodPost:
			_ = json.NewDecoder(r.Body).Decode(&obj)
			obj.CreatedAt = "now"
			created.Store(true)
			cancel()
			time.Sleep(50 * time.Millisecond)
		case r.Method == http.MethodGet && !created.Load():
			http.NotFound(w, r)
			return
		case r.Method == http.MethodDelete:
			if attempts.Add(1) == 1 {
				http.Error(w, "try again", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			close(removed)
			return
		}
		_ = json.NewEncoder(w).Encode(obj)
	})
	c, err := New(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Create(ctx, Volume, map[string]any{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-removed:
	case <-time.After(5 * time.Second):
		t.Fatal("missing rollback")
	}
	closeSession(t, c)
}
