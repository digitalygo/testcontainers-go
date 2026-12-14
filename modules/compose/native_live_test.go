//go:build linux

package compose

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/libpod"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Observer calls bypass the recorder and cannot satisfy its assertions. Require
// an explicitly supplied, isolated Unix socket, never the default endpoint.
func composeRecorder(t *testing.T) *libpod.Client {
	t.Helper()
	require.NotEmpty(t, os.Getenv("CONTAINER_HOST"))
	observer, err := libpod.New(t.Context())
	require.NoError(t, err)
	require.Equal(t, "5.4.2", observer.Version)
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", observer.Socket)
	}}
	t.Cleanup(tr.CloseIdleConnections)
	proxy := &httputil.ReverseProxy{Transport: tr, Rewrite: func(r *httputil.ProxyRequest) { r.Out.URL.Scheme, r.Out.URL.Host = "http", "localhost" }}
	routes := regexp.MustCompile(`^(GET (info|images/docker\.io/library/busybox:1\.37\.0/json|(containers|networks|exec)/[a-zA-Z0-9_-]+/json|containers/[a-f0-9]{64}/logs)|POST ((networks|containers)/create|containers/[a-f0-9]{64}/(start|stop|exec)|exec/[a-f0-9]{64}/start)|DELETE (containers/[a-f0-9]{64}|networks/tc-[A-Z0-9]+))$`)
	var creates, deletes, rejected atomic.Int32
	t.Cleanup(func() {
		t.Logf("Libpod container creates=%d deletes=%d rejected=%d", creates.Load(), deletes.Load(), rejected.Load())
		require.Zero(t, rejected.Load())
		require.Equal(t, int32(6), creates.Load())
		require.Equal(t, creates.Load(), deletes.Load())
	})
	serveNative(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route, ok := strings.CutPrefix(r.URL.Path, libpodPrefix)
		if !ok || !routes.MatchString(r.Method+" "+route) || r.Method == http.MethodDelete && (r.URL.Query().Has("volumes") || strings.HasPrefix(route, "networks/") && r.URL.Query().Has("force")) {
			rejected.Add(1)
			t.Errorf("unexpected Libpod request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodPost && route == "containers/create" {
			creates.Add(1)
		}
		if r.Method == http.MethodDelete && strings.HasPrefix(route, "containers/") {
			deletes.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	return observer
}

type liveStack struct {
	Web, Client, Bridge, Name, Port string
}

type liveIdentity struct {
	ID, Name        string
	Labels          map[string]string
	Config          struct{ Labels map[string]string }
	State           struct{ Running bool }
	NetworkSettings struct{ Networks map[string]any }
}

func inspectNative(t *testing.T, c *libpod.Client, path string) liveIdentity {
	t.Helper()
	var obj liveIdentity
	require.NoError(t, c.JSON(t.Context(), http.MethodGet, path+"/json", nil, nil, &obj))
	return obj
}

func (s liveStack) verify(t *testing.T, c *libpod.Client, external string) []liveIdentity {
	t.Helper()
	nw := inspectNative(t, c, "/networks/"+s.Bridge)
	require.Equal(t, s.Bridge, nw.ID)
	require.Equal(t, s.Name, nw.Name)
	require.NotEmpty(t, nw.Labels[libpod.ResourceLabel])
	require.NotEmpty(t, nw.Labels[libpod.SessionLabel])
	objects := make([]liveIdentity, 1, 3)
	objects[0] = nw
	for _, id := range []string{s.Client, s.Web} {
		obj := inspectNative(t, c, "/containers/"+id)
		require.Equal(t, id, obj.ID)
		require.True(t, obj.State.Running)
		require.Equal(t, nw.Labels[libpod.SessionLabel], obj.Config.Labels[libpod.SessionLabel])
		require.NotEmpty(t, obj.Config.Labels[libpod.ResourceLabel])
		require.Contains(t, obj.NetworkSettings.Networks, nw.Name)
		if id == s.Web {
			require.Contains(t, obj.NetworkSettings.Networks, external)
		} else {
			require.NotContains(t, obj.NetworkSettings.Networks, external)
		}
		objects = append(objects, obj)
	}
	return objects
}

func (s liveStack) absent(t *testing.T, c *libpod.Client) {
	t.Helper()
	for _, key := range []string{"/containers/" + s.Web, "/containers/" + s.Client, "/networks/" + s.Bridge, "/networks/" + s.Name} {
		require.Eventually(t, func() bool {
			return libpod.IsStatus(c.JSON(t.Context(), http.MethodGet, key+"/json", nil, nil, nil), http.StatusNotFound)
		}, 90*time.Second, 200*time.Millisecond, key)
		t.Log("verified 404", key)
	}
}

func startLiveStack(t *testing.T, external string) (*DockerCompose, liveStack) {
	t.Helper()
	token := uuid.NewString()
	source := strings.Replace(nativeFixture, "echo ready; exec httpd -f -p 8080", "mkdir /site; echo "+token+" >/site/index.html; echo ready; exec httpd -f -p 8080 -h /site", 1)
	d := fixture(t, source)
	t.Cleanup(func() { require.NoError(t, d.Down(context.Background())) })
	d.WithEnv(map[string]string{"BRIDGE": external})
	d.WaitForService("web", wait.ForAll(wait.ForLog("ready"), wait.ForHTTP("/").WithPort("8080/tcp").WithResponseMatcher(func(r io.Reader) bool {
		data, err := io.ReadAll(io.LimitReader(r, 128))
		return err == nil && strings.TrimSpace(string(data)) == token
	})))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	require.NoError(t, d.Up(ctx))
	web, err := d.ServiceContainer(ctx, "web")
	require.NoError(t, err)
	client, err := d.ServiceContainer(ctx, "client")
	require.NoError(t, err)
	port, err := web.MappedPort(ctx, "8080/tcp")
	require.NoError(t, err)
	require.Positive(t, port.Num())
	for _, name := range []string{"web", "server"} {
		code, _, err := client.Exec(ctx, []string{"sh", "-ec", `test "$(wget -qO- http://` + name + `:8080/)" = ` + token})
		require.NoError(t, err)
		require.Zero(t, code)
	}
	bridge := d.native.bridges[0]
	return d, liveStack{web.GetContainerID(), client.GetContainerID(), bridge.ID, bridge.Name, port.Port()}
}

func killedStack(t *testing.T, external string) (liveStack, func()) {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestNativeComposeLive$")
	cmd.ExtraFiles = []*os.File{w}
	cmd.Env = append(os.Environ(), "TC_COMPOSE_CHILD=1", "TC_COMPOSE_EXTERNAL="+external)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	err = cmd.Start()
	_ = w.Close()
	require.NoError(t, err)
	kill := func() {
		if cmd.ProcessState == nil {
			require.NoError(t, cmd.Process.Kill())
			require.Error(t, cmd.Wait())
			require.Equal(t, syscall.SIGKILL, cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())
		}
	}
	t.Cleanup(kill)
	var s liveStack
	require.NoError(t, r.SetReadDeadline(time.Now().Add(110*time.Second)))
	require.NoError(t, json.NewDecoder(r).Decode(&s))
	return s, kill
}

func TestNativeComposeLive(t *testing.T) {
	if os.Getenv("TC_GO_COMPOSE_LIVE") != "1" {
		t.Skip("requires an isolated rootless Podman 5.4.2 socket with cached BusyBox")
	}
	if os.Getenv("TC_COMPOSE_CHILD") == "1" {
		pipe := os.NewFile(3, "stack")
		require.NotNil(t, pipe)
		_, stack := startLiveStack(t, os.Getenv("TC_COMPOSE_EXTERNAL"))
		require.NoError(t, json.NewEncoder(pipe).Encode(stack))
		require.NoError(t, pipe.Close())
		time.Sleep(3 * time.Minute)
		t.Fatal("parent did not interrupt worker")
	}
	observer := composeRecorder(t)
	// The caller owns this bridge outside both Compose stacks.
	external := "control-" + uuid.NewString()
	var receipt liveIdentity
	body := map[string]any{"name": external, "driver": "bridge", "dns_enabled": true, "labels": map[string]string{"fixture": external}}
	require.NoError(t, observer.JSON(t.Context(), http.MethodPost, "/networks/create", nil, body, &receipt))
	require.Len(t, receipt.ID, 64)
	path := "/networks/" + external
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		var obj liveIdentity
		require.NoError(t, observer.JSON(ctx, http.MethodGet, path+"/json", nil, nil, &obj))
		require.Equal(t, receipt.ID, obj.ID)
		require.Equal(t, external, obj.Labels["fixture"])
		require.NoError(t, observer.JSON(ctx, http.MethodDelete, path, nil, nil, nil))
		require.True(t, libpod.IsStatus(observer.JSON(ctx, http.MethodGet, path+"/json", nil, nil, nil), http.StatusNotFound))
	})
	before := inspectNative(t, observer, path)
	d, sibling := startLiveStack(t, external)
	stable := sibling.verify(t, observer, external)
	victim, kill := killedStack(t, external)
	victim.verify(t, observer, external)
	require.NotEqual(t, sibling.Port, victim.Port)
	require.NotEqual(t, sibling.Bridge, victim.Bridge)
	kill()
	victim.absent(t, observer)
	require.Equal(t, stable, sibling.verify(t, observer, external))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failed := fixture(t, nativeFixture)
	t.Cleanup(func() { require.NoError(t, failed.Down(context.Background())) })
	failed.WithEnv(map[string]string{"BRIDGE": external})
	var interrupted liveStack
	interrupt := cancelWait{func() {
		bridge := failed.native.bridges[0]
		interrupted = liveStack{Web: failed.containers["web"].GetContainerID(), Client: failed.containers["client"].GetContainerID(), Bridge: bridge.ID, Name: bridge.Name}
		cancel()
	}}
	require.ErrorIs(t, failed.WaitForService("web", interrupt).Up(ctx), context.Canceled)
	require.NotEmpty(t, interrupted.Web)
	interrupted.absent(t, observer)
	require.NoError(t, failed.Down(ctx))
	require.Equal(t, stable, sibling.verify(t, observer, external))
	require.NoError(t, d.Down(ctx))
	require.NoError(t, d.Down(ctx))
	sibling.absent(t, observer)
	require.Equal(t, before, inspectNative(t, observer, path))
}
