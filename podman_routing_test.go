package testcontainers

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/config"
	"github.com/testcontainers/testcontainers-go/internal/core"
)

func TestNativePodmanRouting(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux Unix sockets only")
	}
	for _, source := range []string{"env", "property"} {
		t.Run(source, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("DOCKER_HOST", "unix:///nonexistent/docker.sock")
			t.Setenv("CONTAINER_HOST", "unix:///nonexistent/native.sock")
			t.Setenv("TESTCONTAINERS_PROVIDER", "podman")
			if source == "property" {
				require.NoError(t, os.Unsetenv("TESTCONTAINERS_PROVIDER"))
				require.NoError(t, os.WriteFile(filepath.Join(home, ".testcontainers.properties"), []byte("provider=podman\n"), 0o600))
			}
			config.Reset()
			t.Cleanup(config.Reset)
			require.NotContains(t, GenericLabels(), core.LabelReap)
			_, err := ProviderDefault.GetProvider()
			require.ErrorContains(t, err, "native.sock")
			_, err = NewDockerProvider()
			require.ErrorContains(t, err, "native Podman")
			_, err = NewDockerClient()
			require.ErrorContains(t, err, "native Podman")
		})
	}
}

func TestNativePodmanSpec(t *testing.T) {
	t.Parallel()
	req := ContainerRequest{
		Image: "localhost/fixture", Env: map[string]string{"TOKEN": "${VALUE}=literal"},
		ExposedPorts: []string{"127.0.0.1::8080/tcp"},
		Networks:     []string{"first", "second"}, NetworkAliases: map[string][]string{"first": {"one"}},
		Mounts:                   Mounts(VolumeMount("data", "/data")),
		ConfigModifier:           func(c *container.Config) { c.WorkingDir = "/work" },
		HostConfigModifier:       func(h *container.HostConfig) { h.Binds = []string{"/host:/bind:ro"} },
		EndpointSettingsModifier: func(m map[string]*network.EndpointSettings) { m["second"].Aliases = []string{"two"} },
	}
	spec, volumes, err := podmanSpec(req)
	require.NoError(t, err)
	require.Equal(t, req.Env, spec["env"])
	require.Equal(t, "/work", spec["work_dir"])
	require.Equal(t, map[string]any{"first": map[string]any{"aliases": []string{"one"}}, "second": map[string]any{"aliases": []string{"two"}}}, spec["networks"])
	require.Len(t, volumes, 1)
	require.Equal(t, "data", volumes[0].Name)
	require.Equal(t, "/data", volumes[0].Dest)
	require.Len(t, spec["portmappings"], 1)
	require.Len(t, spec["mounts"], 1)
	img := podmanImage{}
	img.Config.Volumes = map[string]struct{}{"/bind": {}, "/data": {}, "/implicit": {}}
	volumes = img.imageVolumes(spec, volumes)
	require.Len(t, volumes, 2)
	require.Equal(t, "/implicit", volumes[1].Dest)
	require.Equal(t, "ignore", spec["image_volume_mode"])
}

func TestNativePodmanImages(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux Unix sockets only")
	}
	socket := filepath.Join(t.TempDir(), "p.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	var pulls, inspectedByID atomic.Int32
	const image = "example.invalid/team/image:test"
	const id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const prefix = "/v5.4.2/libpod"
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET " + prefix + "/info":
			w.Header().Set("Libpod-API-Version", "5.4.2")
			_, _ = io.WriteString(w, `{"version":{"Version":"5.4.2","APIVersion":"5.4.2"},"host":{"os":"linux","security":{"rootless":true}}}`)
		case "GET " + prefix + "/images/" + image + "/json":
			if pulls.Load() == 0 {
				http.NotFound(w, r)
				return
			}
			_, _ = io.WriteString(w, `{"Id":"`+id+`"}`)
		case "GET " + prefix + "/images/" + id + "/json":
			if inspectedByID.Add(1) > 1 {
				_, _ = io.WriteString(w, `{"Id":"abc`+id[3:]+`"}`)
				return
			}
			_, _ = io.WriteString(w, `{"Id":"`+id+`"}`)
		case "POST " + prefix + "/images/pull":
			if r.URL.Query().Get("reference") != image || r.URL.Query().Get("quiet") != "true" {
				t.Error("invalid native pull query")
			}
			switch pulls.Add(1) {
			case 2:
				_, _ = io.WriteString(w, `{"error":"registry refused"}`)
				return
			case 3:
				_, _ = io.WriteString(w, `{"images":[]}`)
				return
			case 4:
				_, _ = io.WriteString(w, `{"images":["`+id+`"],"id":"other"}`)
				return
			}
			_, _ = io.WriteString(w, `{"images":["`+id+`"],"id":"`+id+`"}`)
		case "GET " + prefix + "/images/localhost/new:test/json":
			http.NotFound(w, r)
		case "POST " + prefix + "/build":
			body, readErr := io.ReadAll(r.Body)
			if readErr != nil || string(body) != "context" || r.URL.Query().Get("t") != "localhost/new:test" {
				t.Error("invalid build input")
			}
			_, _ = io.WriteString(w, `{"stream":"building"}`+"\n"+`{"error":"build failed"}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	t.Setenv("CONTAINER_HOST", "unix://"+socket)
	provider, err := newPodmanProvider(t.Context(), &GenericProviderOptions{})
	require.NoError(t, err)
	p := provider.(*podmanProvider)
	for range 2 {
		img, err := p.ensureImage(t.Context(), image, false, "")
		require.NoError(t, err)
		require.Equal(t, id, img.ID)
	}
	require.EqualValues(t, 1, inspectedByID.Load())
	require.EqualValues(t, 1, pulls.Load())
	_, err = p.ensureImage(t.Context(), image, true, "")
	require.ErrorContains(t, err, "registry refused")
	require.ErrorContains(t, p.PullImage(t.Context(), image), "no images")
	require.ErrorContains(t, p.PullImageWithOpts(t.Context(), image), "invalid native pull image ID")
	_, err = p.ensureImage(t.Context(), image, true, "linux/amd64")
	require.ErrorContains(t, err, "image IDs differ")
	var logs bytes.Buffer
	_, err = p.build(t.Context(), &ContainerRequest{FromDockerfile: FromDockerfile{ContextArchive: bytes.NewReader([]byte("context")), Repo: "localhost/new", Tag: "test", KeepImage: true, BuildLogWriter: &logs}})
	require.ErrorContains(t, err, "build failed")
	require.Equal(t, "building", logs.String())
}

func TestNativePodmanUnsupported(t *testing.T) {
	t.Parallel()
	p := &podmanProvider{}
	_, err := p.ReuseOrCreateContainer(t.Context(), ContainerRequest{Name: "shared"})
	require.ErrorIs(t, err, ErrPodmanUnsupported)
	for _, req := range []ContainerRequest{
		{ConfigModifier: func(c *container.Config) { c.OpenStdin = true }},
		{HostConfigModifier: func(h *container.HostConfig) { h.Privileged = true }},
		{EndpointSettingsModifier: func(m map[string]*network.EndpointSettings) {
			m["test"] = &network.EndpointSettings{NetworkID: "ignored"}
		}},
	} {
		req.Image = "fixture"
		_, _, err = podmanSpec(req)
		require.ErrorIs(t, err, ErrPodmanUnsupported)
	}
}
