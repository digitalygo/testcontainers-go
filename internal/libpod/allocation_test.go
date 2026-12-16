//go:build linux

package libpod

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestULID(t *testing.T) {
	if got := ulid(1469918176385, [10]byte{}); got != "01ARYZ6S410000000000000000" {
		t.Fatal(got)
	}
	if got := ulid(1<<48-1, [10]byte{255, 255, 255, 255, 255, 255, 255, 255, 255, 255}); got != "7"+strings.Repeat("Z", 25) {
		t.Fatal(got)
	}
}

func TestConformanceAllocation(t *testing.T) {
	for _, k := range []Kind{Network, Volume} {
		for _, mode := range []string{"existing", "competing", "exhausted", "explicit", "uncertain", "lost", "unconfirmed", "transient"} {
			t.Run(string(k)+"/"+mode, func(t *testing.T) { checkAllocation(t, k, mode) })
		}
	}
}

func checkAllocation(t *testing.T, k Kind, mode string) {
	t.Helper()
	var mu sync.Mutex
	var posts, deletes int
	seen := make(map[string]bool)
	valid := regexp.MustCompile(`^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$`)
	foreign := inspection{ID: strings.Repeat("b", 64), CreatedAt: "before", Labels: map[string]string{SessionLabel: "sibling", ResourceLabel: "theirs"}}
	objects := make(map[string]inspection)
	socket := socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == prefix+"/info" {
			info(w, "5.4.2", true)
			return
		}
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix+"/"+string(k)+"/"), "/json")
		enc := json.NewEncoder(w)
		switch r.Method {
		case http.MethodGet:
			if !valid.MatchString(name) && (mode != "explicit" || name != "requested") {
				t.Error("invalid allocation name", name)
			}
			seen[name] = true
			if mode == "transient" || mode == "unconfirmed" && posts == 1 {
				http.Error(w, "temporary", http.StatusServiceUnavailable)
				return
			}
			if mode == "exhausted" || mode == "explicit" || mode == "existing" && len(seen) == 1 {
				foreign.Name = name
				objects[name] = foreign
			}
			obj, ok := objects[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = enc.Encode(obj)
		case http.MethodPost:
			posts++
			var obj inspection
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil || !seen[obj.Name] || obj.Labels[ResourceLabel] == "" {
				t.Error("invalid managed POST", err)
			}
			if posts == 1 && (mode == "competing" || mode == "unconfirmed") {
				foreign.Name = obj.Name
				objects[obj.Name] = foreign
				if k == Volume {
					http.Error(w, `{"cause":"volume already exists"}`, http.StatusInternalServerError)
				} else {
					http.Error(w, "conflict", http.StatusConflict)
				}
				return
			}
			obj.CreatedAt, obj.ID = "now", strings.Repeat("a", 64)
			objects[obj.Name] = obj
			switch mode {
			case "lost":
				panic(http.ErrAbortHandler)
			case "uncertain":
				http.Error(w, "temporary", http.StatusInternalServerError)
			default:
				_ = enc.Encode(obj)
			}
		case http.MethodDelete:
			if objects[name].Labels[SessionLabel] == "sibling" || r.URL.RawQuery != "" {
				t.Error("foreign or forced delete", name)
			}
			deletes++
			delete(objects, name)
			_, _ = w.Write([]byte(`[{"Err":null}]`))
		}
	})
	c := pipeHelper(t, socket)
	name := ""
	if mode == "explicit" {
		name = "requested"
	}
	r, err := c.Create(t.Context(), k, map[string]any{"name": name})
	wantPosts, wantNames, wantDeletes := 0, 1, 0
	switch mode {
	case "existing", "competing":
		wantPosts, wantNames, wantDeletes = 1, 2, 1
		if mode == "competing" {
			wantPosts++
		}
		if err != nil || r.Name == "" {
			t.Fatal(r, err)
		}
		if err = c.Remove(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	case "exhausted":
		wantNames = 3
	case "unconfirmed":
		wantPosts = 1
		mu.Lock()
		mode = "resolved"
		mu.Unlock()
	case "lost", "uncertain":
		wantPosts, wantDeletes = 1, 1
	}
	if wantNames != 2 && err == nil {
		t.Fatal("unexpected adoption or retry")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		ok := posts == wantPosts && len(seen) == wantNames && deletes == wantDeletes
		mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("posts=%d names=%d deletes=%d err=%v", posts, len(seen), deletes, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConformanceCompetingVolume(t *testing.T) {
	p, socket := newPeer(t)
	close(p.release)
	a := pipeHelper(t, socket)
	var winner Resource
	var once sync.Once
	// Let A win the exact candidate between B's preflight and its volume POST.
	race := socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix+"/volumes/create" {
			data, err := io.ReadAll(r.Body)
			var spec inspection
			if err != nil || json.Unmarshal(data, &spec) != nil {
				t.Error("invalid volume request")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
			conflict := false
			once.Do(func() {
				winner, err = a.Create(t.Context(), Volume, map[string]any{"name": spec.Name})
				if err != nil {
					t.Error(err)
				}
				conflict = true
			})
			if conflict {
				http.Error(w, `{"cause":"volume already exists"}`, http.StatusInternalServerError)
				return
			}
		}
		p.handle(w, r)
	})
	b := pipeHelper(t, race)
	app, err := b.Create(t.Context(), Container, map[string]any{"volumes": []VolumeMount{{Dest: "/data"}}})
	if err != nil {
		t.Fatal(err)
	}
	once.Do(func() { t.Error("no volume POST") })
	p.mu.Lock()
	attached := p.attached[app.ID]
	if len(attached) != 1 || attached[0] == winner.Name || p.objects[attached[0]].Labels[SessionLabel] != app.Session {
		t.Error("adopted sibling mount")
	}
	p.mu.Unlock()
	if err = b.Remove(t.Context(), app); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	if len(p.objects) != 2 || p.objects[winner.Name].Labels[ResourceLabel] != winner.Marker {
		t.Error("removed or relabeled sibling")
	}
	p.mu.Unlock()
	if err = a.Remove(t.Context(), winner); err != nil {
		t.Fatal(err)
	}
}

func TestConformanceAbsenceGrace(t *testing.T) {
	var mu sync.Mutex
	status := 404
	truncated := false
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == prefix+"/info":
			info(w, "5.4.2", true)
		case r.Method == http.MethodPost:
			http.Error(w, "unknown", http.StatusInternalServerError)
		default:
			if truncated {
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(status)
				_, _ = w.Write([]byte("interrupted"))
				return
			}
			http.Error(w, "missing", status)
		}
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	o := newOwner(c)
	before := time.Now()
	if _, err = o.create(t.Context(), Network, []byte(`{}`)); !IsStatus(err, 500) {
		t.Fatal(err)
	}
	o.reconcile()
	if len(o.entries) != 1 {
		t.Fatal("retired on early 404")
	}
	for _, e := range o.entries {
		if e.pendingUntil.Before(before.Add(30 * time.Second)) {
			t.Fatal("short grace")
		}
		e.pendingUntil = before
	}
	mu.Lock()
	status = 503
	mu.Unlock()
	o.reconcile()
	if len(o.entries) != 1 {
		t.Fatal("retired on transient failure")
	}
	mu.Lock()
	status, truncated = 404, true
	mu.Unlock()
	o.reconcile()
	if len(o.entries) != 1 {
		t.Fatal("retired on interrupted 404")
	}
	mu.Lock()
	truncated = false
	mu.Unlock()
	o.reconcile()
	if len(o.entries) != 0 {
		t.Fatal("did not retire after grace and confirmed absence")
	}
}
