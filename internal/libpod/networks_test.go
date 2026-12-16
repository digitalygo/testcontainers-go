//go:build linux

package libpod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConformanceNetworkRevalidation(t *testing.T) {
	for _, mode := range []string{"changed name", "changed ID", "missing", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			var reads atomic.Int32
			socketServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == prefix+"/info" {
					info(w, "5.4.2", true)
					return
				}
				if r.Method != http.MethodGet || r.URL.Path != prefix+"/networks/abc/json" {
					t.Error("unexpected request", r.Method, r.URL)
					http.NotFound(w, r)
					return
				}
				obj := inspection{Name: "shared", ID: "abc" + strings.Repeat("1", 61)}
				if reads.Add(1) == 2 {
					switch mode {
					case "changed name":
						obj.Name = "other"
					case "changed ID":
						obj.ID = "abc" + strings.Repeat("2", 61)
					case "missing":
						http.NotFound(w, r)
						return
					case "invalid":
						obj.ID = ""
					}
				}
				_ = json.NewEncoder(w).Encode(obj)
			})
			c, err := New(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			o := newOwner(c)
			_, err = o.create(t.Context(), Container, []byte(`{"networks":{"abc":{"aliases":["db"]}}}`))
			if err == nil || reads.Load() != 2 || len(o.entries) != 0 {
				t.Fatal("revalidation must precede submission", err, reads.Load(), o.entries)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			unlock, err := lockNames(ctx, Network, []string{"shared"})
			if err != nil {
				t.Fatal(err)
			}
			unlock()
		})
	}
}

func TestConformanceNetworkCreateDuringSetup(t *testing.T) {
	p, _ := newPeer(t)
	// The peer assigns all newly created networks an ID of 64 b's.
	p.endpoint, p.canonical = "bbbb", "external"
	p.objects["external"] = inspection{Name: "external", ID: "bbbb" + strings.Repeat("e", 60)}
	const endpoints = `{"bbbb":{"aliases":["db"]},"external":{"interface_name":"eth3"}}`
	close(p.release)
	setup, resume := make(chan struct{}), make(chan struct{})
	preflight, posted := make(chan struct{}, 1), make(chan struct{})
	var reads atomic.Int32
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case prefix + "/networks/second/json":
			select {
			case preflight <- struct{}{}:
			default:
			}
		case prefix + "/networks/create":
			close(posted)
		case prefix + "/containers/create":
			body, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Contains(body, []byte(endpoints)) {
				t.Error("changed duplicate endpoint options", err, string(body))
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			close(setup)
			<-resume
		}
		if r.URL.Path == prefix+"/networks/bbbb/json" || r.URL.Path == prefix+"/containers/create" {
			reads.Add(1)
			p.mu.Lock()
			other := p.objects["second"]
			p.mu.Unlock()
			if strings.HasPrefix(other.ID, p.endpoint) {
				http.Error(w, "ambiguous network prefix", http.StatusBadRequest)
				return
			}
		}
		p.handle(w, r)
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	borrower, writer := newOwner(c), newOwner(c)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := borrower.create(ctx, Container, []byte(`{"networks":`+endpoints+`}`))
		done <- err
	}()
	select {
	case <-setup:
	case <-ctx.Done():
		close(resume)
		t.Fatal("no setup")
	}
	written := make(chan error, 1)
	go func() {
		_, err := writer.create(ctx, Network, []byte(`{"name":"second"}`))
		written <- err
	}()
	select {
	case <-preflight:
	case <-ctx.Done():
		close(resume)
		t.Fatal("no network preflight")
	}
	select {
	case <-posted:
		t.Error("network creation crossed setup")
	case <-time.After(150 * time.Millisecond):
	}
	close(resume)
	if err = <-done; err != nil || reads.Load() != 3 || len(borrower.entries) != 1 {
		t.Fatal("prefix was not stable through setup", err, reads.Load())
	}
	if err = <-written; err != nil {
		t.Fatal(err)
	}
	if _, err = borrower.resolveNetwork(ctx, p.endpoint); !IsStatus(err, 400) {
		t.Fatal("expected ambiguous prefix after create", err)
	}
	if err = errors.Join(borrower.cleanup(), writer.cleanup()); err != nil {
		t.Fatal(err)
	}
}

func TestConformanceUncertainNetworkCreate(t *testing.T) {
	p, _ := newPeer(t)
	p.failPost = true
	close(p.release)
	p.endpoint, p.canonical = "eeee", "external"
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	o := newOwner(c)
	if _, err = o.create(t.Context(), Network, []byte(`{"name":"second"}`)); !IsStatus(err, 500) {
		t.Fatal(err)
	}
	p.mu.Lock()
	late := p.objects["second"]
	p.objects["second"] = inspection{Name: "second", ID: strings.Repeat("f", 64)}
	p.mu.Unlock()
	pending := o.entries[late.Labels[ResourceLabel]]
	defer pending.unlock()
	o.reconcile()
	if len(o.entries) != 1 || pending.ID != "" {
		t.Fatal("retired or adopted before grace")
	}
	for kind, spec := range map[Kind]string{
		Container: `{"networks":{"eeee":{"aliases":["db"]}}}`,
		Network:   `{"name":"third"}`,
	} {
		wait, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
		_, err = o.create(wait, kind, []byte(spec))
		stop()
		if !errors.Is(err, context.DeadlineExceeded) || len(o.entries) != 1 {
			t.Fatal("pending create did not exclude", kind, err)
		}
	}
	p.mu.Lock()
	p.objects["second"] = late
	p.mu.Unlock()
	o.reconcile()
	if len(o.entries) != 0 || pending.release != nil {
		t.Fatal("creation bind blocked reconciliation")
	}
}

func TestConformanceImplicitNetwork(t *testing.T) {
	unlock, err := lockNames(t.Context(), Network, []string{defaultNetworkLock})
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	for _, mode := range []string{"", "bridge", "none", "host"} {
		spec := map[string]json.RawMessage{}
		if mode != "" {
			spec["netns"] = json.RawMessage(`{"nsmode":"` + mode + `"}`)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
		e := &entry{}
		err = newOwner(nil).acquireNetworks(ctx, e, spec)
		cancel()
		e.unlock()
		if mode == "host" || mode == "none" {
			if err != nil {
				t.Error(mode, err)
			}
		} else if !errors.Is(err, context.DeadlineExceeded) {
			t.Error(mode, err)
		}
	}
}

func TestConformanceUncertainName(t *testing.T) {
	for _, outcome := range []string{"late", "expired"} {
		t.Run(outcome, func(t *testing.T) {
			p, _ := newPeer(t)
			p.failPost = true
			close(p.release)
			c, err := New(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			o := newOwner(c)
			_, err = o.create(t.Context(), Container, []byte(`{"name":"pending","networks":{"external":{}},"volumes":[{"Dest":"/data"}]}`))
			if !IsStatus(err, 500) {
				t.Fatal(err)
			}
			var pending *entry
			for _, e := range o.entries {
				if e.Kind == Container {
					pending = e
				}
			}
			if pending == nil || pending.ID != "" || len(pending.volumes) != 1 {
				t.Fatal("missing uncertain transaction")
			}
			defer pending.unlock()
			p.mu.Lock()
			result := p.objects["pending"]
			delete(p.objects, result.ID)
			delete(p.attached, result.ID)
			p.objects["pending"] = inspection{Name: "pending", ID: strings.Repeat("f", 64)}
			p.mu.Unlock()
			for range 2 {
				o.reconcile()
			}
			v := pending.volumes[0]
			if len(o.entries) != 2 || pending.ID != "" || !v.pendingUntil.IsZero() {
				t.Fatal("early retirement or adoption")
			}
			for kind, name := range map[Kind]string{Network: "external", Volume: v.Name} {
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
				unlock, err := lockNames(ctx, kind, []string{name})
				cancel()
				if unlock != nil {
					unlock()
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("lost dependency bind", kind, err)
				}
			}
			want := "volumes"
			if outcome == "late" {
				p.mu.Lock()
				p.objects[result.ID], p.objects[result.Name] = result, result
				p.attached[result.ID] = []string{"external", v.Name}
				p.mu.Unlock()
				want = "containers,volumes"
			} else {
				pending.pendingUntil = time.Now().Add(-time.Second)
			}
			if err = o.cleanup(); err != nil {
				t.Fatal(err)
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			if len(o.entries) != 0 || strings.Join(p.deletes, ",") != want || outcome == "expired" && p.objects["pending"].ID != strings.Repeat("f", 64) {
				t.Fatal("unexpected cleanup", p.deletes, p.objects)
			}
		})
	}
}
