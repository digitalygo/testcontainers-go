//go:build linux

package testcontainers_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	livePrefix  = "/v5.4.2/libpod/"
	liveImage   = "docker.io/library/busybox:1.37.0"
	liveLabel   = "org.testcontainers.go.live"
	liveSession = "org.testcontainers.libpod.session"
	liveMarker  = "org.testcontainers.libpod.resource"
)

type livePodman struct {
	client                    http.Client
	socket                    string
	requests, rejected, pulls atomic.Int64
	created, removed, builds  atomic.Int64
}

// Observer requests bypass the recorder so they cannot satisfy SDK assertions.
func (p *livePodman) request(t *testing.T, method, route string, body io.Reader, out any) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, "http://localhost"+livePrefix+route, body)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := p.client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK || res.StatusCode == http.StatusCreated {
		if out != nil {
			require.NoError(t, json.NewDecoder(res.Body).Decode(out))
		}
	}
	return res.StatusCode
}

func liveRecorder(t *testing.T) *livePodman {
	t.Helper()
	if os.Getenv("TC_GO_LIBPOD_LIVE") != "1" {
		t.Skip("set TC_GO_LIBPOD_LIVE=1 with a running rootless Podman socket and cached BusyBox")
	}
	runtime := os.Getenv("XDG_RUNTIME_DIR")
	require.True(t, filepath.IsAbs(runtime))
	upstream := filepath.Join(runtime, "podman/podman.sock")
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", upstream)
	}}
	t.Cleanup(tr.CloseIdleConnections)
	p := &livePodman{socket: filepath.Join(t.TempDir(), "api.sock"), client: http.Client{
		Transport: tr, Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	var info struct {
		Host    struct{ Security struct{ Rootless bool } }
		Version struct{ Version string }
	}
	require.Equal(t, 200, p.request(t, "GET", "info", nil, &info))
	require.True(t, info.Host.Security.Rootless)
	require.Equal(t, "5.4.2", info.Version.Version)
	t.Log("rootless Podman", info.Version.Version)
	proxy := &httputil.ReverseProxy{Transport: tr, Rewrite: func(r *httputil.ProxyRequest) {
		r.Out.URL.Scheme, r.Out.URL.Host = "http", "localhost"
	}}
	ln, err := net.Listen("unix", p.socket)
	require.NoError(t, err)
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := r.URL.Path
		unsafeDelete := r.Method == http.MethodDelete && (strings.HasPrefix(route, livePrefix+"volumes/") || strings.HasPrefix(route, livePrefix+"networks/")) && r.URL.Query().Has("force")
		forbidden := unsafeDelete || !strings.HasPrefix(route, livePrefix) || path.Clean(route) != route || strings.ContainsAny(route, `%\`) ||
			strings.Contains(route, "prune") || strings.Contains(strings.ToLower(route+"?"+r.URL.Query().Encode()), "ryuk")
		if route == livePrefix+"containers/create" {
			body, err := io.ReadAll(r.Body)
			forbidden = forbidden || err != nil || bytes.Contains(bytes.ToLower(body), []byte("ryuk"))
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		if forbidden {
			p.rejected.Add(1)
			http.NotFound(w, r)
			return
		}
		switch {
		case route == livePrefix+"build" && r.Method == http.MethodPost:
			p.builds.Add(1)
		case route == livePrefix+"images/pull" && r.Method == http.MethodPost:
			p.pulls.Add(1)
		case route == livePrefix+"containers/create" && r.Method == http.MethodPost:
			p.created.Add(1)
		case strings.HasPrefix(route, livePrefix+"containers/") && r.Method == http.MethodDelete:
			p.removed.Add(1)
		}
		p.requests.Add(1)
		proxy.ServeHTTP(w, r)
	})}
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(func() {
		_ = server.Close()
		t.Logf("SDK Libpod requests=%d pulls=%d container creates=%d deletes=%d forbidden=%d", p.requests.Load(), p.pulls.Load(), p.created.Load(), p.removed.Load(), p.rejected.Load())
		require.Zero(t, p.rejected.Load())
	})
	return p
}

type liveObject struct {
	ID, Name, CreatedAt string
	Labels              map[string]string
	Config              struct{ Labels map[string]string }
	State               struct{ Running bool }
	Mounts              []struct{ Name, Destination string }
	NetworkSettings     struct {
		Ports    map[string][]struct{ HostIP string }
		Networks map[string]struct{}
	}
}

func (p *livePodman) inspect(t *testing.T, key string) liveObject {
	t.Helper()
	var o liveObject
	require.Equal(t, 200, p.request(t, "GET", key+"/json", nil, &o), key)
	if strings.HasPrefix(key, "containers/") {
		o.Labels = o.Config.Labels
	}
	return o
}

func (p *livePodman) absent(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		deadline := time.Now().Add(90 * time.Second)
		for p.request(t, "GET", key+"/json", nil, nil) != 404 {
			require.True(t, time.Now().Before(deadline), "still present: %s", key)
			time.Sleep(200 * time.Millisecond)
		}
		t.Log("verified 404", key)
	}
}

func (p *livePodman) externalVolume(t *testing.T) string {
	t.Helper()
	name := "tc-go-external-" + uuid.NewString()
	key := "volumes/" + name
	data, err := json.Marshal(map[string]any{"Name": name, "Labels": map[string]string{liveLabel: name}})
	require.NoError(t, err)
	var created liveObject
	require.Equal(t, 201, p.request(t, "POST", "volumes/create", bytes.NewReader(data), &created))
	require.Equal(t, name, created.Name)
	require.Equal(t, name, created.Labels[liveLabel])
	require.NotEmpty(t, created.CreatedAt)
	t.Cleanup(func() {
		current := p.inspect(t, key)
		require.Equal(t, created, current, "refuse to delete a replaced or adopted volume")
		require.Equal(t, 204, p.request(t, "DELETE", key, nil, nil))
		p.absent(t, key)
	})
	return name
}

func (p *livePodman) externalNetwork(t *testing.T, name string) liveObject {
	t.Helper()
	key := "networks/" + name
	data, err := json.Marshal(map[string]any{"name": name, "driver": "bridge", "dns_enabled": true, "labels": map[string]string{liveLabel: name}})
	require.NoError(t, err)
	var created liveObject
	require.Equal(t, 200, p.request(t, "POST", "networks/create", bytes.NewReader(data), &created))
	require.Equal(t, name, created.Name)
	require.Equal(t, name, created.Labels[liveLabel])
	require.NotEmpty(t, created.ID)
	t.Cleanup(func() {
		require.Equal(t, created, p.inspect(t, key), "refuse to delete a replaced or adopted network")
		require.Equal(t, 200, p.request(t, "DELETE", key, nil, nil))
		p.absent(t, key)
	})
	return created
}

type liveReady struct {
	OptionNetwork                             string
	VolumeName, PeerID                        string
	PID                                       int
	Name, ContainerID, NetworkID, NetworkName string
}

type liveChild struct {
	liveReady
	cmd     *exec.Cmd
	release io.WriteCloser
	output  bytes.Buffer
	reports *json.Decoder
}

// Each child is an independent SDK consumer with its own cleanup helper. The
// reporter pipe is private to the spawned process; no PID is read from disk.
func (p *livePodman) spawn(t *testing.T, external liveObject, pull string) *liveChild {
	t.Helper()
	name := "fixture"
	if pull != "" {
		name = "tc-go-live-" + uuid.NewString()
	}
	if pull == "build" {
		key := "images/localhost/" + name + ":test"
		require.Equal(t, 404, p.request(t, "GET", key+"/json", nil, nil))
		t.Cleanup(func() {
			p.absent(t, "containers/"+name, "networks/"+name+"-one", "networks/"+name+"-two")
			var img struct {
				ID       string
				RepoTags []string
				Labels   map[string]string
			}
			status := p.request(t, "GET", key+"/json", nil, &img)
			if status == 404 && t.Failed() {
				return
			}
			require.Equal(t, 200, status)
			require.Equal(t, name, img.Labels[liveLabel])
			require.Equal(t, []string{"localhost/" + name + ":test"}, img.RepoTags)
			require.Regexp(t, `^[a-f0-9]{64}$`, img.ID)
			// Never force removal, follow parent layers or delete a shared tag.
			require.Equal(t, 200, p.request(t, "DELETE", "images/remove?noprune=true&images="+img.ID, nil, nil))
			p.absent(t, key, "images/"+img.ID)
		})
	}
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "index.html"), []byte(name), 0o600))
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })
	defer writer.Close()
	cmd := exec.Command("/proc/self/exe", "-test.run=^TestPodmanNativeConsumer$", "-test.timeout=6m")
	// Normal exits contribute to the parent profile. SIGKILL bypasses the
	// test runner's flush, so rely on the identical sibling for that path.
	if dir := os.Getenv("GOCOVERDIR"); testing.CoverMode() != "" && dir != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+dir)
	}
	cmd.ExtraFiles = []*os.File{writer}
	cmd.Env = append(os.Environ(), "TESTCONTAINERS_PROVIDER=podman", "CONTAINER_HOST=unix://"+p.socket,
		"DOCKER_HOST=unix://"+p.socket, "TC_GO_LIVE_CHILD="+name, "TC_GO_LIVE_BIND="+dir,
		"TC_GO_LIVE_EXTERNAL="+external.Name, "TC_GO_LIVE_NETWORK_ID="+external.ID, "TC_GO_LIVE_PULL="+pull)
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	c := &liveChild{cmd: cmd, release: input}
	cmd.Stdout, cmd.Stderr = &c.output, &c.output
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = input.Close()
			if err := cmd.Wait(); err != nil {
				t.Errorf("consumer: %v\n%s", err, c.output.String())
			}
		}
		if t.Failed() {
			// Keep the proxy alive while the helper reconciles a failed startup.
			if c.ContainerID != "" {
				p.absent(t, "containers/"+c.ContainerID)
			}
			if c.VolumeName != "" {
				p.absent(t, "volumes/"+c.VolumeName)
			}
			if c.OptionNetwork != "" {
				p.absent(t, "networks/"+c.OptionNetwork)
			}
			if c.NetworkName != "" {
				p.absent(t, "networks/"+c.NetworkName)
			}
		}
	})
	require.NoError(t, writer.Close())
	require.NoError(t, reader.SetReadDeadline(time.Now().Add(4*time.Minute)))
	c.reports = json.NewDecoder(reader)
	if pull == "" {
		// Both children must reach the start barrier before either can allocate.
		var pid int
		require.NoError(t, c.reports.Decode(&pid))
		require.Equal(t, cmd.Process.Pid, pid)
	} else {
		c.awaitReady(t, name)
	}
	return c
}

func (c *liveChild) awaitReady(t *testing.T, name string) {
	t.Helper()
	require.NoError(t, c.reports.Decode(&c.liveReady))
	require.Equal(t, c.cmd.Process.Pid, c.PID)
	require.Equal(t, name, c.Name)
}

func (c *liveChild) finish(t *testing.T) {
	t.Helper()
	require.NoError(t, c.release.Close())
	err := c.cmd.Wait()
	require.NoError(t, err, c.output.String())
}

func (c *liveChild) keys() []string {
	return []string{"containers/" + c.ContainerID, "networks/" + c.NetworkName, "volumes/" + c.VolumeName, "networks/" + c.OptionNetwork}
}

func (p *livePodman) snapshot(t *testing.T, c *liveChild) []liveObject {
	t.Helper()
	objects := make([]liveObject, 0, len(c.keys()))
	for _, key := range c.keys() {
		o := p.inspect(t, key)
		require.NotEmpty(t, o.Labels[liveMarker])
		require.NotEmpty(t, o.Labels[liveSession])
		objects = append(objects, o)
		require.Equal(t, objects[0].Labels[liveSession], o.Labels[liveSession])
	}
	require.True(t, objects[0].State.Running)
	bindings := objects[0].NetworkSettings.Ports["8080/tcp"]
	require.Len(t, bindings, 1)
	require.Equal(t, "127.0.0.1", bindings[0].HostIP)
	require.NotEmpty(t, c.PeerID)
	p.absent(t, "containers/"+c.PeerID)
	require.Equal(t, c.ContainerID, objects[0].ID)
	require.Equal(t, c.NetworkID, objects[1].ID)
	require.Equal(t, c.Name, objects[0].Labels[liveLabel])
	require.Equal(t, c.Name, objects[1].Labels[liveLabel])
	require.Equal(t, c.NetworkName, objects[1].Name)
	require.Equal(t, c.VolumeName, objects[2].Name)
	require.Equal(t, c.OptionNetwork, objects[3].Name)
	for _, name := range []string{c.NetworkName, c.VolumeName, c.OptionNetwork} {
		require.Regexp(t, `^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$`, name)
	}
	t.Logf("verified one session: container=%s network=%s volume=%s", c.ContainerID, c.NetworkName, c.VolumeName)
	require.NotEmpty(t, objects[2].CreatedAt)
	return objects
}

func TestPodmanNativeLive(t *testing.T) {
	p := liveRecorder(t)
	require.Equal(t, 204, p.request(t, "GET", "images/"+url.PathEscape(liveImage)+"/exists", nil, nil), "cache "+liveImage+" before running")
	external := p.externalVolume(t)
	before := p.inspect(t, "volumes/"+external)
	control := p.externalNetwork(t, external)
	require.Regexp(t, `^[a-f0-9]{64}$`, control.ID)
	sibling := p.spawn(t, control, "")
	victim := p.spawn(t, control, "")
	for _, c := range []*liveChild{sibling, victim} {
		_, err := io.WriteString(c.release, "1")
		require.NoError(t, err)
	}
	// Record both networks for failure cleanup before waiting for either container.
	for _, c := range []*liveChild{sibling, victim} {
		require.NoError(t, c.reports.Decode(&c.NetworkName))
	}
	sibling.awaitReady(t, "fixture")
	victim.awaitReady(t, "fixture")
	t.Log("both consumers passed the allocation barrier and attached by control network ID with alias")
	alive := p.snapshot(t, sibling)
	owned := p.snapshot(t, victim)
	names := make(map[string]bool)
	markers := make(map[string]bool)
	for _, set := range [][]liveObject{owned, alive} {
		for _, resource := range set {
			marker := resource.Labels[liveMarker]
			require.False(t, markers[marker])
			markers[marker] = true
		}
		for _, name := range []string{external, set[1].Name, set[3].Name} {
			require.Contains(t, set[0].NetworkSettings.Networks, name)
		}
		for _, resource := range set[1:] {
			require.False(t, names[resource.Name])
			names[resource.Name] = true
		}
		fixture := set[0]
		mounts := make(map[string]string)
		for _, m := range fixture.Mounts {
			mounts[m.Destination] = m.Name
		}
		require.Equal(t, external, mounts["/external"])
		require.Equal(t, set[2].Name, mounts["/shared"])
	}
	require.NotEqual(t, owned[0].Labels[liveSession], alive[0].Labels[liveSession])
	require.Equal(t, before, p.inspect(t, "volumes/"+external))
	// The only signal in the suite targets the verified, still-unreaped child.
	require.NoError(t, victim.cmd.Process.Kill())
	var killed *exec.ExitError
	require.ErrorAs(t, victim.cmd.Wait(), &killed)
	require.Equal(t, syscall.SIGKILL, killed.Sys().(syscall.WaitStatus).Signal())
	p.absent(t, victim.keys()...)
	after := p.snapshot(t, sibling)
	require.ElementsMatch(t, alive[0].Mounts, after[0].Mounts)
	alive[0].Mounts, after[0].Mounts = nil, nil
	require.Equal(t, alive, after)
	require.Equal(t, before, p.inspect(t, "volumes/"+external))
	require.Equal(t, control, p.inspect(t, "networks/"+external))
	t.Log("SIGKILL cleanup preserved live sibling and external volume and network")
	sibling.finish(t)
	p.absent(t, sibling.keys()...)
	require.Zero(t, p.pulls.Load(), "cached image unexpectedly pulled")
	require.EqualValues(t, 4, p.created.Load())
	require.GreaterOrEqual(t, p.removed.Load(), int64(4))
}

// Supply a fresh fully qualified BusyBox version for each uncached run. Never
// delete images or infer a cache miss from the SDK's pull policy alone.
func TestPodmanNativeUncached(t *testing.T) {
	image := os.Getenv("TC_GO_LIBPOD_UNCACHED")
	if image == "" {
		t.Skip("set TC_GO_LIBPOD_UNCACHED to an uncached pinned BusyBox image")
	}
	require.Regexp(t, `^docker\.io/library/busybox:(\d+\.){2}\d+(-[a-z0-9]+)?$`, image)
	p := liveRecorder(t)
	route := "images/" + url.PathEscape(image) + "/exists"
	require.Equal(t, 404, p.request(t, "GET", route, nil, nil), "choose a different uncached tag")
	c := p.spawn(t, liveObject{}, image)
	require.Positive(t, p.pulls.Load())
	require.Equal(t, 204, p.request(t, "GET", route, nil, nil))
	c.finish(t)
	p.absent(t, "containers/"+c.ContainerID)
	require.EqualValues(t, 1, p.created.Load())
	require.Positive(t, p.removed.Load())
}

func TestPodmanNativeBuildCopyNetworks(t *testing.T) {
	p := liveRecorder(t)
	require.Equal(t, 204, p.request(t, "GET", "images/"+url.PathEscape(liveImage)+"/exists", nil, nil))
	c := p.spawn(t, liveObject{}, "build")
	c.finish(t)
	require.EqualValues(t, 1, p.builds.Load())
	require.EqualValues(t, 1, p.created.Load())
	require.Positive(t, p.removed.Load())
	t.Log("native build, two network aliases and copy round trip verified")
}

func liveBuildOptions(t *testing.T, name string) []testcontainers.ContainerCustomizer {
	t.Helper()
	dir := t.TempDir()
	file := "FROM " + liveImage + "\nLABEL " + liveLabel + "=" + name + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte(file), 0o600))
	provider, err := testcontainers.ProviderDefault.GetProvider()
	require.NoError(t, err)
	t.Cleanup(func() { provider.Close() })
	opts := make([]testcontainers.ContainerCustomizer, 0, 5)
	opts = append(opts,
		testcontainers.WithDockerfile(testcontainers.FromDockerfile{Context: dir, Repo: "localhost/" + name, Tag: "test", KeepImage: true}),
		testcontainers.WithFiles(testcontainers.ContainerFile{Reader: strings.NewReader(name), ContainerFilePath: "/tmp/token", FileMode: 0o644}),
		testcontainers.WithCmd("sleep", "300"),
	)
	for _, alias := range []string{"one", "two"} {
		req := testcontainers.NetworkRequest{Name: name + "-" + alias, Labels: map[string]string{liveLabel: name}}
		nw, err := provider.CreateNetwork(t.Context(), req)
		require.NoError(t, err)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.NoError(t, nw.Remove(ctx))
		})
		info, err := provider.GetNetwork(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, req.Name, info.Name)
		opts = append(opts, network.WithNetworkName([]string{alias}, req.Name))
	}
	return opts
}

func TestPodmanNativeConsumer(t *testing.T) {
	name := os.Getenv("TC_GO_LIVE_CHILD")
	if os.Getenv("TC_GO_LIBPOD_LIVE") != "1" || name == "" {
		t.Skip("subprocess only")
	}
	report := os.NewFile(3, "ready")
	defer report.Close()
	ready := liveReady{PID: os.Getpid(), Name: name}
	ctx := t.Context()
	labels := map[string]string{liveLabel: name}
	image := os.Getenv("TC_GO_LIVE_PULL")
	var nw *testcontainers.DockerNetwork
	opts := []testcontainers.ContainerCustomizer{testcontainers.WithLabels(labels)}
	if image != "" {
		opts = append(opts, testcontainers.WithName(name))
	}
	switch image {
	case "":
		image = liveImage
		require.NoError(t, json.NewEncoder(report).Encode(ready.PID))
		var start [1]byte
		_, err := io.ReadFull(os.Stdin, start[:])
		require.NoError(t, err)
		nw, err = network.New(ctx, network.WithLabels(labels))
		require.NoError(t, err)
		ready.NetworkID, ready.NetworkName = nw.ID, nw.Name
		require.NoError(t, json.NewEncoder(report).Encode(nw.Name))
		opts = append(opts, network.WithNetwork([]string{"fixture"}, nw), network.WithNetworkName([]string{"control"}, os.Getenv("TC_GO_LIVE_NETWORK_ID")),
			network.WithNewNetwork(ctx, []string{"extra"}),
			testcontainers.WithMounts(
				testcontainers.ContainerMount{Source: testcontainers.GenericBindMountSource{HostPath: os.Getenv("TC_GO_LIVE_BIND")}, Target: "/www", ReadOnly: true},
				testcontainers.VolumeMount("", "/shared"), testcontainers.VolumeMount(os.Getenv("TC_GO_LIVE_EXTERNAL"), "/external")),
			testcontainers.WithExposedPorts("127.0.0.1::8080/tcp"),
			testcontainers.WithCmd("sh", "-ec", "cp /www/index.html /shared/token; echo serving; exec httpd -f -p 8080 -h /www"),
			testcontainers.WithWaitStrategy(wait.ForLog("serving"), wait.ForHTTP("/").WithPort("8080/tcp")))
	case "build":
		image = ""
		opts = append(opts, liveBuildOptions(t, name)...)
	default:
		opts = append(opts, testcontainers.WithCmd("sleep", "300"))
	}
	var server *testcontainers.DockerContainer
	server, err := testcontainers.Run(ctx, image, opts...)
	require.NoError(t, err)
	ready.ContainerID = server.GetContainerID()
	info, err := server.Inspect(ctx)
	require.NoError(t, err)
	require.Equal(t, ready.ContainerID, info.ID)
	require.True(t, info.State.Running)
	if nw != nil {
		aliases, err := server.NetworkAliases(ctx)
		require.NoError(t, err)
		require.Contains(t, aliases[os.Getenv("TC_GO_LIVE_EXTERNAL")], "control")
		for networkName := range info.NetworkSettings.Networks {
			if networkName != nw.Name && networkName != os.Getenv("TC_GO_LIVE_EXTERNAL") {
				ready.OptionNetwork = networkName
			}
		}
		require.NotEmpty(t, ready.OptionNetwork)
		for _, m := range info.Mounts {
			if m.Destination == "/shared" {
				ready.VolumeName = m.Name
			}
		}
		require.NotEmpty(t, ready.VolumeName)
		ready.PeerID = checkLiveHTTP(t, server, name, nw, ready.VolumeName)
	} else if image == "" {
		aliases, err := server.NetworkAliases(ctx)
		require.NoError(t, err)
		require.Len(t, aliases, 2)
		for _, alias := range []string{"one", "two"} {
			require.Contains(t, aliases[name+"-"+alias], alias)
		}
		r, err := server.CopyFileFromContainer(ctx, "/tmp/token")
		require.NoError(t, err)
		defer r.Close()
		data, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, name, string(data))
	}
	require.NoError(t, json.NewEncoder(report).Encode(ready))
	_, err = io.Copy(io.Discard, os.Stdin)
	require.NoError(t, err)
	require.NoError(t, server.Stop(ctx, nil))
	require.NoError(t, server.Terminate(ctx))
	if nw != nil {
		require.NoError(t, nw.Remove(ctx))
	}
}

func checkLiveHTTP(t *testing.T, server testcontainers.Container, name string, nw *testcontainers.DockerNetwork, volume string) string {
	t.Helper()
	ctx := t.Context()
	port, err := server.MappedPort(ctx, "8080/tcp")
	require.NoError(t, err)
	require.Positive(t, port.Num())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port.Port()+"/", nil)
	require.NoError(t, err)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, name, string(body))
	logs, err := server.Logs(ctx)
	require.NoError(t, err)
	defer logs.Close()
	data, err := io.ReadAll(logs)
	require.NoError(t, err)
	require.Contains(t, string(data), "serving")
	code, output, err := server.Exec(ctx, []string{"sh", "-c", "cat /shared/token; exit 23"}, tcexec.Multiplexed())
	require.NoError(t, err)
	require.Equal(t, 23, code)
	data, err = io.ReadAll(output)
	require.NoError(t, err)
	require.Equal(t, name, string(data))
	peer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true, ContainerRequest: testcontainers.ContainerRequest{
			Image: liveImage, Labels: map[string]string{liveLabel: name},
			Networks: []string{nw.Name}, Mounts: testcontainers.Mounts(testcontainers.VolumeMount(volume, "/shared")),
			Cmd:        []string{"sh", "-ec", `wget -qO /tmp/token http://fixture:8080/; cmp /tmp/token /shared/token; exit 17`},
			WaitingFor: wait.ForExit().WithExitTimeout(30 * time.Second),
		},
	})
	require.NoError(t, err)
	state, err := peer.State(ctx)
	require.NoError(t, err)
	require.Equal(t, 17, state.ExitCode)
	id := peer.GetContainerID()
	require.NoError(t, peer.Terminate(ctx))
	return id
}
