//go:build linux

package testcontainers

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/libpod"
	"github.com/testcontainers/testcontainers-go/log"
)

func TestNativePodmanBuildTransaction(t *testing.T) {
	for _, mode := range []string{"success", "invalid", "mismatch", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s")
			l, err := net.Listen("unix", path)
			require.NoError(t, err)
			const prefix = "/v5.4.2/libpod/"
			repo := "localhost/test-" + strings.ToLower(rand.Text())
			name := repo + ":shared"
			id, cid := strings.Repeat("a", 64), strings.Repeat("b", 64)
			result := id
			switch mode {
			case "invalid":
				id = "short"
			case "mismatch":
				id = strings.Repeat("d", 64)
			}
			var posts, checks, creates atomic.Int32
			var ready, retagged atomic.Bool
			pulled := strings.Repeat("c", 64)
			posted, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			var app atomic.Pointer[map[string]any]
			server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				enc := json.NewEncoder(w)
				switch r.Method + " " + r.URL.Path {
				case "GET " + prefix + "info":
					w.Header().Set("Libpod-API-Version", "5.4.2")
					_, _ = io.WriteString(w, `{"version":{"Version":"5.4.2","APIVersion":"5.4.2"},"host":{"os":"linux","security":{"rootless":true}}}`)
				case "GET " + prefix + "images/" + name + "/json":
					checks.Add(1)
					if !ready.Load() {
						http.NotFound(w, r)
						return
					}
					if retagged.Load() {
						_ = enc.Encode(map[string]string{"Id": pulled})
						return
					}
					_ = enc.Encode(map[string]string{"Id": id})
				case "POST " + prefix + "images/pull":
					if !ready.Load() || r.URL.Query().Get("reference") != name {
						t.Error("pull crossed build or changed reference")
					}
					retagged.Store(true)
					_ = enc.Encode(map[string][]string{"images": {pulled}})
				case "POST " + prefix + "build":
					if posts.Add(1) != 1 || r.URL.Query().Get("t") != name {
						http.Error(w, "duplicate build", http.StatusConflict)
						return
					}
					close(posted)
					<-release
					ready.Store(true)
					_ = enc.Encode(map[string]string{"stream": result + "\n"})
				case "POST " + prefix + "containers/create":
					creates.Add(1)
					var spec struct {
						Name, Image string
						Labels      map[string]string
					}
					if err := json.NewDecoder(r.Body).Decode(&spec); err != nil || spec.Image != id {
						t.Errorf("not pinned: %q, %v", spec.Image, err)
					}
					obj := map[string]any{"Id": cid, "Name": spec.Name, "Config": map[string]any{"Labels": spec.Labels}}
					app.Store(&obj)
					_ = enc.Encode(obj)
				case "GET " + prefix + "containers/" + cid + "/json":
					_ = enc.Encode(app.Load())
				case "DELETE " + prefix + "containers/" + cid:
					w.WriteHeader(http.StatusNoContent)
				default:
					t.Error(r.Method, r.URL)
					http.NotFound(w, r)
				}
			})}
			go func() { _ = server.Serve(l) }()
			t.Cleanup(func() { resume(); _ = server.Close() })
			t.Setenv("CONTAINER_HOST", "unix://"+path)
			p, err := newPodmanProvider(t.Context(), &GenericProviderOptions{Logger: log.TestLogger(t)})
			require.NoError(t, err)
			build := func(ctx context.Context) (Container, error) {
				// Simulate a second writer publishing after verification but before setup.
				hook := func(ctx context.Context, req ContainerRequest) error {
					return p.(*podmanProvider).PullImageWithOpts(ctx, req.Image)
				}
				return p.CreateContainer(ctx, ContainerRequest{
					FromDockerfile: FromDockerfile{ContextArchive: strings.NewReader("context"), Repo: repo, Tag: "shared", KeepImage: true, BuildLogWriter: io.Discard},
					LifecycleHooks: []ContainerLifecycleHooks{{PostBuilds: []ContainerRequestHook{hook}}},
				})
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			var c Container
			go func() { var first error; c, first = build(ctx); done <- first }()
			select {
			case <-posted:
			case <-time.After(3 * time.Second):
				t.Fatal("no build")
			}
			if mode == "cancel" {
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
			}
			wait, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer stop()
			_, err = build(wait)
			assertWait := errors.Is(err, context.DeadlineExceeded) && checks.Load() == 1 && posts.Load() == 1
			if mode == "success" {
				provider := p.(*podmanProvider)
				for _, pull := range []func(context.Context) error{
					func(ctx context.Context) error { return provider.PullImage(ctx, name) },
					func(ctx context.Context) error { return provider.PullImageWithOpts(ctx, name) },
					func(ctx context.Context) error { _, err := provider.ensureImage(ctx, name, false, ""); return err },
				} {
					wait, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
					err = pull(wait)
					stop()
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
				require.EqualValues(t, 2, checks.Load())
			}
			resume()
			if !assertWait {
				t.Errorf("crossed build: %v, checks=%d posts=%d", err, checks.Load(), posts.Load())
			}
			if mode != "cancel" {
				err = <-done
				if c != nil {
					require.NoError(t, c.(*DockerContainer).native.remove(t.Context()))
				}
				if mode == "success" {
					require.NoError(t, err)
					require.True(t, retagged.Load())
					require.Equal(t, name, c.(*DockerContainer).Image)
					_, err = build(t.Context())
					require.ErrorContains(t, err, "refusing to replace")
					require.EqualValues(t, 1, posts.Load())
					return
				}
				require.Error(t, err)
			}
			require.Zero(t, creates.Load())
		})
	}
}

func TestNativePodmanVolumeTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", path)
	require.NoError(t, err)
	const prefix = "/v5.4.2/libpod/"
	id := strings.Repeat("a", 64)
	var mu sync.Mutex
	volumes := map[string]map[string]any{"external": {"Name": "external"}}
	var app map[string]any
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		enc := json.NewEncoder(w)
		switch r.Method + " " + r.URL.Path {
		case "GET " + prefix + "info":
			w.Header().Set("Libpod-API-Version", "5.4.2")
			_, _ = io.WriteString(w, `{"version":{"Version":"5.4.2","APIVersion":"5.4.2"},"host":{"os":"linux","security":{"rootless":true}}}`)
		case "GET " + prefix + "images/fixture/json":
			_, _ = io.WriteString(w, `{"Id":"`+id+`","Config":{"Volumes":{"/implicit":{}}}}`)
		case "POST " + prefix + "volumes/create":
			var v libpod.VolumeMount
			if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
				t.Error(err)
				return
			}
			if v.Name == "named" {
				if len(v.Labels) != 1 || v.Labels["custom"] != "yes" {
					t.Error("enrolled caller-owned volume")
				}
			} else if !regexp.MustCompile(`^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$`).MatchString(v.Name) || volumes[v.Name] != nil || v.Labels[libpod.ResourceLabel] == "" {
				t.Error("invalid volume", v.Name)
			}
			volumes[v.Name] = map[string]any{"Name": v.Name, "Labels": v.Labels, "CreatedAt": "now"}
			_ = enc.Encode(volumes[v.Name])
		case "POST " + prefix + "containers/create":
			var req struct {
				Name, Image string
				Raw         string `json:"raw_image_name"`
				Labels      map[string]string
				Volumes     []libpod.VolumeMount
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				return
			}
			if req.Image != id || req.Raw != "fixture" {
				t.Error("cached image not pinned", req.Image, req.Raw)
			}
			if len(req.Volumes) != 4 || len(volumes) != 4 {
				t.Error("incomplete transaction")
			}
			for _, m := range req.Volumes {
				if volumes[m.Name] == nil || m.Labels != nil || m.Dest == "/implicit" && !strings.HasPrefix(m.Name, "tc-") {
					t.Error("invalid mount", m)
				}
			}
			app = map[string]any{"Id": id, "Name": req.Name, "Config": map[string]any{"Labels": req.Labels}}
			_ = enc.Encode(app)
		case "GET " + prefix + "containers/" + id + "/json":
			_ = enc.Encode(app)
		case "DELETE " + prefix + "containers/" + id:
			app = nil
			w.WriteHeader(http.StatusNoContent)
		default:
			name, ok := strings.CutPrefix(r.URL.Path, prefix+"volumes/")
			name = strings.TrimSuffix(name, "/json")
			switch {
			case ok && r.Method == http.MethodGet:
				if volumes[name] == nil {
					http.NotFound(w, r)
					return
				}
				_ = enc.Encode(volumes[name])
			case ok && r.Method == http.MethodDelete && app == nil && name != "external" && r.URL.RawQuery == "":
				delete(volumes, name)
				w.WriteHeader(http.StatusNoContent)
			default:
				t.Error(r.Method, r.URL)
				http.NotFound(w, r)
			}
		}
	})}
	go func() { _ = server.Serve(l) }()
	t.Cleanup(func() { _ = server.Close() })
	t.Setenv("CONTAINER_HOST", "unix://"+path)
	p, err := newPodmanProvider(t.Context(), &GenericProviderOptions{Logger: log.TestLogger(t)})
	require.NoError(t, err)
	c, err := p.CreateContainer(t.Context(), ContainerRequest{Image: "fixture", Mounts: Mounts(VolumeMount("external", "/external"), VolumeMount("", "/anonymous")), HostConfigModifier: func(h *container.HostConfig) {
		h.Mounts = append(h.Mounts, mount.Mount{Type: mount.TypeVolume, Source: "named", Target: "/named", VolumeOptions: &mount.VolumeOptions{Labels: map[string]string{"custom": "yes"}}})
	}})
	require.NoError(t, err)
	require.NoError(t, c.(*DockerContainer).native.remove(t.Context()))
	mu.Lock()
	defer mu.Unlock()
	require.Nil(t, app)
	require.Len(t, volumes, 2)
	require.Contains(t, volumes, "named")
	require.Contains(t, volumes, "external")
}
