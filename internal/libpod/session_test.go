//go:build linux

package libpod

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func closeSession(t *testing.T, c *Client) {
	t.Helper()
	s := sessionFor(c.Socket)
	s.gate <- struct{}{}
	s.close()
	<-s.gate
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatal("helper did not finish cleanup")
	}
}

func TestWriterInheritance(t *testing.T) {
	writer := os.Getenv("TC_CHECK_WRITER")
	if writer == "" {
		return
	}
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, fd := range fds {
		if target, _ := os.Readlink("/proc/self/fd/" + fd.Name()); target == writer {
			t.Fatal("inherited cleanup writer")
		}
	}
}

func TestConformance(t *testing.T) {
	var mu sync.Mutex
	state := map[string]map[string]any{"external": {"name": "external"}}
	var deletes []string
	var attempts, staleDeletes int
	socketServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !strings.HasPrefix(r.URL.Path, "/v5.4.2/libpod/") {
			t.Error(r.URL)
			http.NotFound(w, r)
			return
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v5.4.2/libpod/"), "/")
		if parts[0] == "info" {
			info(w, "5.4.2", true)
			return
		}
		key := parts[1]
		switch r.Method {
		case http.MethodPost:
			var spec map[string]any
			if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
				t.Error(err)
				return
			}
			name := spec["name"].(string)
			if state[name] != nil {
				t.Error("attempt to create preexisting", name)
				http.Error(w, "exists", http.StatusConflict)
				return
			}
			id := fmt.Sprintf("%064x", len(state)+1)
			obj := map[string]any{"Name": name, "Labels": spec["labels"], "CreatedAt": "now"}
			if parts[0] != "volumes" {
				obj["Id"] = id
			}
			if parts[0] == "containers" {
				obj["Config"] = map[string]any{"Labels": spec["labels"]}
				delete(obj, "Labels")
				state[id] = obj
			}
			if name == "late" {
				http.Error(w, "ambiguous", http.StatusInternalServerError)
				time.AfterFunc(300*time.Millisecond, func() { mu.Lock(); defer mu.Unlock(); state[name] = obj })
				return
			}
			state[name] = obj
			_ = json.NewEncoder(w).Encode(obj)
		case http.MethodGet:
			if state[key] == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(state[key])
		case http.MethodDelete:
			if parts[0] != "containers" && r.URL.Query().Has("force") || r.URL.Query().Has("depend") || r.URL.Query().Has("volumes") {
				t.Error(r.URL)
			}
			if key == "replaced" {
				staleDeletes++
				state[key]["CreatedAt"] = "different"
				http.Error(w, "ambiguous", http.StatusInternalServerError)
				return
			}
			if parts[0] == "networks" {
				attempts++
				if attempts == 1 {
					http.Error(w, "busy", http.StatusConflict)
					return
				}
			}
			deletes = append(deletes, parts[0])
			delete(state, key)
			if parts[0] == "networks" {
				_, _ = w.Write([]byte(`[{"Name":"net","Err":null}]`))
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error(r.Method)
		}
	})
	c, err := New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	create := func(k Kind, n string) Resource {
		t.Helper()
		r, e := c.Create(t.Context(), k, map[string]any{"name": n})
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	if _, err = c.Create(t.Context(), Volume, map[string]any{"name": "external"}); err == nil {
		t.Fatal("claimed existing volume")
	}
	replaced := create(Volume, "replaced")
	if err = c.Remove(t.Context(), replaced); !IsStatus(err, 500) {
		t.Fatal("missing failed delete", err)
	}
	stale := create(Volume, "stale")
	forged := stale
	forged.ID = "external"
	forged.Name = "external"
	if err = c.Remove(t.Context(), forged); err == nil {
		t.Fatal("accepted forged handle")
	}
	create(Volume, "data")
	create(Network, "net")
	app := create(Container, "app")
	if stale.Session == "" || stale.Session != app.Session || stale.Marker == app.Marker {
		t.Fatal("invalid session/resource markers")
	}
	writer, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", sessionFor(c.Socket).writer.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	probe := exec.Command("/proc/self/exe", "-test.run=^TestWriterInheritance$")
	probe.Env = append(os.Environ(), "TC_CHECK_WRITER="+writer)
	if output, err := probe.CombinedOutput(); err != nil {
		t.Fatalf("writer probe: %v: %s", err, output)
	}
	mu.Lock()
	state["stale"]["Labels"] = map[string]string{}
	mu.Unlock()
	if err = c.Remove(t.Context(), stale); err == nil {
		t.Fatal("accepted foreign labels")
	}
	if _, err = c.Create(t.Context(), Volume, map[string]any{"name": "late"}); err == nil {
		t.Fatal("accepted ambiguous create")
	}
	closeSession(t, c)
	mu.Lock()
	defer mu.Unlock()
	if staleDeletes != 1 || state["external"] == nil || state["stale"] == nil || attempts != 2 || !reflect.DeepEqual(deletes, []string{"containers", "networks", "volumes", "volumes"}) {
		t.Fatal(deletes, attempts, state)
	}
}
