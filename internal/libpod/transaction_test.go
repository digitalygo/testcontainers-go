//go:build linux

package libpod

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// Give each real serve loop separate pipes and a separate client-side gate.
func pipeHelper(t *testing.T, socket string) *Client {
	t.Helper()
	in, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reader, out, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{Socket: token()}
	s := sessionFor(c.Socket)
	s.writer, s.reader, s.replies = writer, reader, json.NewDecoder(reader)
	go func() {
		defer close(s.done)
		defer in.Close()
		defer out.Close()
		if err := serve(socket, in, out); err != nil {
			t.Error(err)
		}
	}()
	t.Cleanup(func() { closeSession(t, c); sessions.Delete(c.Socket) })
	var ready reply
	if err := s.replies.Decode(&ready); err != nil || ready.Resource.Session == "" {
		t.Fatal(err, ready)
	}
	return c
}

type volumePeer struct {
	t                          *testing.T
	mu                         sync.Mutex
	objects                    map[string]inspection
	attached                   map[string][]string
	posted, release            chan struct{}
	failPost, failDelete, late bool
	deletes                    []string
	endpoint, canonical        string
}

func (p *volumePeer) handle(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, prefix+"/") {
		p.t.Error(r.URL)
		http.NotFound(w, r)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, prefix+"/"), "/")
	if parts[0] == "info" {
		info(w, "5.4.2", true)
		return
	}
	key := parts[1]
	var spec struct {
		Name     string
		Labels   map[string]string
		Volumes  []struct{ Name string }
		Networks map[string]json.RawMessage
	}
	if r.Method == http.MethodPost {
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
			p.t.Error(err)
			return
		}
		if parts[0] == "containers" {
			if p.late {
				w.Header().Set("Content-Length", "0")
				w.WriteHeader(http.StatusInternalServerError)
				if err := http.NewResponseController(w).Flush(); err != nil {
					p.t.Error(err)
				}
			}
			close(p.posted)
			<-p.release // allow a competing helper to attempt teardown before setup
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	enc := json.NewEncoder(w)
	switch r.Method {
	case http.MethodGet:
		if parts[0] == "networks" && key == p.endpoint && key != "default" {
			key = p.canonical
		}
		obj, ok := p.objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = enc.Encode(obj)
	case http.MethodPost:
		obj := inspection{Name: spec.Name, Labels: spec.Labels, CreatedAt: "now"}
		switch parts[0] {
		case "containers":
			obj.ID = strings.Repeat("a", 64)
			obj.Config.Labels = spec.Labels
			for _, v := range spec.Volumes {
				if _, ok := p.objects[v.Name]; !ok || v.Name == "" {
					p.t.Errorf("implicit untracked volume %q", v.Name)
				}
				p.attached[obj.ID] = append(p.attached[obj.ID], v.Name)
			}
			if p.endpoint != "" && string(spec.Networks[p.endpoint]) != `{"aliases":["db"]}` {
				p.t.Error("changed endpoint", spec.Networks)
			}
			for name := range spec.Networks {
				if name == p.endpoint {
					name = p.canonical
				}
				if _, ok := p.objects[name]; !ok {
					p.t.Errorf("lost network %q", name)
				}
				p.attached[obj.ID] = append(p.attached[obj.ID], name)
			}
			p.objects[obj.ID] = obj
		case "networks":
			obj.ID = strings.Repeat("b", 64)
		}
		p.objects[obj.Name] = obj
		if parts[0] == "containers" && p.late {
			return
		}
		if obj.ID != "" && p.failPost {
			http.Error(w, "lost result", http.StatusInternalServerError)
			return
		}
		_ = enc.Encode(obj)
	case http.MethodDelete:
		if parts[0] == "volumes" || parts[0] == "networks" {
			if key == "external" || r.URL.RawQuery != "" {
				p.t.Error("unsafe delete", r.URL)
			}
			for _, names := range p.attached {
				for _, name := range names {
					if name == key {
						http.Error(w, "busy", http.StatusConflict)
						return
					}
				}
			}
		} else if p.failDelete {
			p.failDelete = false
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		p.deletes = append(p.deletes, parts[0])
		delete(p.attached, key)
		delete(p.objects, p.objects[key].Name)
		delete(p.objects, key)
		if parts[0] == "networks" {
			_ = enc.Encode([]struct{}{{}})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		p.t.Error(r.Method)
	}
}

func newPeer(t *testing.T) (*volumePeer, string) {
	t.Helper()
	p := &volumePeer{t: t, objects: map[string]inspection{"external": {Name: "external", ID: strings.Repeat("e", 64)}}, attached: make(map[string][]string), posted: make(chan struct{}), release: make(chan struct{})}
	return p, socketServer(t, p.handle)
}

func TestConformanceNetworkAttachment(t *testing.T) {
	for _, mode := range []string{"success", "cancel", "late", "id", "prefix", "default"} {
		t.Run(mode, func(t *testing.T) {
			p, socket := newPeer(t)
			p.late = mode == "late"
			t.Cleanup(func() {
				p.mu.Lock()
				defer p.mu.Unlock()
				if len(p.objects) != 1 || strings.Join(p.deletes, ",") != "containers,networks" {
					t.Error("unsafe teardown", p.deletes)
				}
			})
			a, b := pipeHelper(t, socket), pipeHelper(t, socket)
			resume := sync.OnceFunc(func() { close(p.release) })
			defer resume()
			n, err := a.Create(t.Context(), Network, map[string]any{"name": "shared-" + token()})
			if err != nil {
				t.Fatal(err)
			}
			key := n.Name
			switch mode {
			case "id":
				key = n.ID
			case "prefix":
				key = n.ID[:9]
			case "default":
				key = "default"
			}
			p.mu.Lock()
			p.endpoint, p.canonical = key, n.Name
			p.mu.Unlock()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var c Resource
			done := make(chan error, 1)
			go func() {
				var createErr error
				c, createErr = b.Create(ctx, Container, map[string]any{"networks": map[string]any{key: map[string][]string{"aliases": {"db"}}, "external": struct{}{}}})
				done <- createErr
			}()
			select {
			case <-p.posted:
			case <-time.After(3 * time.Second):
				t.Fatal("no setup")
			}
			switch mode {
			case "cancel":
				cancel()
				if err = <-done; !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "late":
				if err = <-done; !IsStatus(err, 500) {
					t.Fatal(err)
				}
			}
			wait, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer stop()
			err = a.Remove(wait, n)
			resume()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("teardown crossed setup: %v", err)
			}
			if mode != "late" && mode != "cancel" {
				if err = <-done; err != nil {
					t.Fatal(err)
				}
				if err = a.Remove(t.Context(), n); !IsStatus(err, 409) {
					t.Error("expected busy", err)
				}
				if err = b.Remove(t.Context(), c); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestConformanceVolumeConflict(t *testing.T) {
	t.Run("one helper", func(t *testing.T) { volumeConflict(t, false) })
	t.Run("two helpers", func(t *testing.T) { volumeConflict(t, true) })
}

func volumeConflict(t *testing.T, independent bool) {
	t.Helper()
	p, socket := newPeer(t)
	a := pipeHelper(t, socket)
	b := a
	if independent {
		b = pipeHelper(t, socket)
	}
	v, err := a.Create(t.Context(), Volume, map[string]any{"name": "shared"})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan Resource, 1)
	go func() {
		c, err := b.Create(t.Context(), Container, map[string]any{"volumes": []map[string]string{{"Name": "shared"}, {"Name": "external"}}})
		if err != nil {
			t.Error(err)
		}
		result <- c
	}()
	select {
	case <-p.posted:
	case <-time.After(3 * time.Second):
		close(p.release)
		t.Fatal("no container POST")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	err = a.Remove(ctx, v)
	close(p.release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("teardown crossed transaction: %v", err)
	}
	c := <-result
	if err = a.Remove(t.Context(), v); !IsStatus(err, 409) {
		t.Error("expected busy volume", err)
	}
	if err = b.Remove(t.Context(), c); err != nil {
		t.Error(err)
	}
	if err = a.Remove(t.Context(), v); err != nil {
		t.Error(err)
	}
}

func TestConformanceVolumeLateCommit(t *testing.T) {
	p, socket := newPeer(t)
	p.late = true
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.objects) != 1 || strings.Join(p.deletes, ",") != "containers,volumes,volumes" {
			t.Error("late commit cleanup", p.deletes)
		}
	})
	a, b := pipeHelper(t, socket), pipeHelper(t, socket)
	v, err := a.Create(t.Context(), Volume, map[string]any{"name": "late-shared"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Create(t.Context(), Container, map[string]any{"volumes": []VolumeMount{{Name: v.Name}, {}}})
	if !IsStatus(err, 500) {
		close(p.release)
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	err = a.Remove(ctx, v)
	close(p.release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("removed before late setup", err)
	}
	// Closing B's pipe must resolve the late commit and release the gate
	// before A's EOF cleanup can finish. Cleanups run in reverse order.
}

func TestConformancePartialAcquisition(t *testing.T) {
	p, socket := newPeer(t)
	p.objects["prefix"] = inspection{Name: "prefix-other"}
	c := pipeHelper(t, socket)
	close(p.release)
	_, err := c.Create(t.Context(), Container, map[string]any{"volumes": []VolumeMount{{}, {Name: "prefix"}}})
	if err == nil {
		t.Fatal("accepted a non-exact lookup")
	}
	select {
	case <-p.posted:
		t.Fatal("posted after failed preflight")
	default:
	}
	deadline := time.Now().Add(4 * time.Second)
	for {
		p.mu.Lock()
		clean := len(p.objects) == 2 && len(p.deletes) == 1 && p.objects["prefix"].Name == "prefix-other"
		p.mu.Unlock()
		if clean {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("partial volume set leaked")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConformanceVolumeEOF(t *testing.T) {
	p, socket := newPeer(t)
	p.failDelete = true
	close(p.release)
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.objects) != 2 || p.objects["named"].Name != "named" || len(p.objects["named"].Labels) != 0 || strings.Join(p.deletes, ",") != "containers,volumes" {
			t.Error("EOF lost dependencies", p.deletes)
		}
	})
	c := pipeHelper(t, socket)
	_, err := c.Create(t.Context(), Container, map[string]any{"volumes": []VolumeMount{{Name: "external"}, {Name: "named"}, {Name: "named"}, {}}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestConformanceVolumeBusyRetry(t *testing.T) {
	p, socket := newPeer(t)
	close(p.release)
	c := pipeHelper(t, socket)
	r, err := c.Create(t.Context(), Container, map[string]any{"volumes": []VolumeMount{{}}})
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.attached["sibling"] = p.attached[r.ID]
	p.mu.Unlock()
	if err = c.Remove(t.Context(), r); !IsStatus(err, 409) {
		t.Fatal(err)
	}
	p.mu.Lock()
	delete(p.attached, "sibling")
	p.mu.Unlock()
	if err = c.Remove(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.objects) != 1 || strings.Join(p.deletes, ",") != "containers,volumes" {
		t.Error("unexpected retry", p.deletes)
	}
}

func TestConformanceVolumeRollback(t *testing.T) {
	for _, mode := range []string{"cancel", "ambiguous", "retry"} {
		t.Run(mode, func(t *testing.T) {
			p, socket := newPeer(t)
			p.failPost, p.failDelete = mode == "ambiguous", true
			c := pipeHelper(t, socket)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				<-p.posted
				if mode == "cancel" {
					cancel()
				}
				close(p.release)
			}()
			r, err := c.Create(ctx, Container, map[string]any{"volumes": []map[string]string{{"Name": "external"}, {"Name": ""}, {"Name": ""}}})
			switch mode {
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "ambiguous":
				if !IsStatus(err, 500) {
					t.Fatal(err)
				}
			case "retry":
				if err != nil {
					t.Fatal(err)
				}
				if err = c.Remove(ctx, r); !IsStatus(err, 503) {
					t.Fatal(err)
				}
				if err = c.Remove(ctx, r); err != nil {
					t.Fatal(err)
				}
			}
			deadline := time.Now().Add(6 * time.Second)
			for {
				p.mu.Lock()
				clean := len(p.objects) == 1 && strings.Join(p.deletes, ",") == "containers,volumes,volumes"
				p.mu.Unlock()
				if clean {
					return
				}
				if time.Now().After(deadline) {
					t.Fatal("missing ordered rollback")
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}
