//go:build linux

package compose

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const libpodPrefix = "/v5.4.2/libpod/"

func serveNative(t *testing.T, handler http.Handler) {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "api.sock")
	ln, err := net.Listen("unix", socket)
	require.NoError(t, err)
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close() })
	nativeEnv(t, socket)
}

type nativePeer struct {
	mu                    sync.Mutex
	t                     *testing.T
	objects               map[string]map[string]any
	created               []map[string]any
	deleted               []string
	imageVolume, overflow bool
	lostReceipt           int
	bridgeBusy            bool
	failStart, failDelete int
	hostPort              string
}

func peer(t *testing.T) *nativePeer {
	t.Helper()
	p := newNativePeer(t)
	serveNative(t, p)
	return p
}

func newNativePeer(t *testing.T) *nativePeer {
	t.Helper()
	p := &nativePeer{t: t, objects: make(map[string]map[string]any), hostPort: "33001"}
	control := map[string]any{"Id": objectID(99), "Name": "control", "driver": "bridge", "dns_enabled": true}
	p.objects[objectID(99)], p.objects["control"] = control, control
	return p
}

func objectID(i int) string { return fmt.Sprintf("%064x", i) }

func (p *nativePeer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	path, ok := strings.CutPrefix(r.URL.Path, libpodPrefix)
	if !ok {
		p.t.Errorf("non-native route %s", r.URL)
		http.NotFound(w, r)
		return
	}
	write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	parts := strings.Split(path, "/")
	switch {
	case path == "info":
		w.Header().Set("Libpod-API-Version", "5.4.2")
		_, _ = w.Write([]byte(`{"Version":{"Version":"5.4.2","APIVersion":"5.4.2"},"Host":{"OS":"linux","Security":{"Rootless":true}}}`))
	case path == "images/"+fixtureImage+"/json":
		cfg := map[string]any{"ExposedPorts": map[string]any{"9000/tcp": struct{}{}}}
		if p.imageVolume {
			cfg["Volumes"] = map[string]any{"/data": struct{}{}}
		}
		write(map[string]any{"Id": objectID(100), "Config": cfg})
	case path == "containers/create" || path == "networks/create":
		var spec map[string]any
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
			p.t.Error(err)
			http.Error(w, "bad spec", http.StatusBadRequest)
			return
		}
		p.created = append(p.created, spec)
		id := objectID(len(p.created))
		name := spec["name"].(string)
		obj := map[string]any{"Id": id, "Name": name, "Labels": spec["labels"], "Config": map[string]any{"Labels": spec["labels"]}, "State": map[string]any{"Running": true, "Status": "running"}, "NetworkSettings": map[string]any{"Ports": map[string]any{"8080/tcp": []any{map[string]any{"HostIp": "127.0.0.1", "HostPort": p.hostPort}}}}}
		p.objects[id], p.objects[name] = obj, obj
		if id == objectID(p.lostReceipt) && path == "containers/create" {
			http.Error(w, "lost receipt", http.StatusInternalServerError)
			return
		}
		write(obj)
	case len(parts) == 3 && parts[2] == "json":
		if obj := p.objects[parts[1]]; obj != nil {
			// Delay visibility of the committed second service until rollback
			// encounters the daemon's in-use bridge protection.
			if p.lostReceipt == 3 && obj["Id"] == objectID(3) && !p.bridgeBusy {
				http.NotFound(w, r)
				return
			}
			write(obj)
		} else {
			http.NotFound(w, r)
		}
	case len(parts) == 3 && parts[2] == "start":
		if parts[1] == objectID(p.failStart) {
			http.Error(w, "start failure", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 3 && parts[2] == "stop":
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 3 && parts[2] == "logs":
		data := "ready"
		if p.overflow {
			data += strings.Repeat("x", 1<<20)
		}
		header := []byte{1, 0, 0, 0, 0, 0, 0, 0}
		binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
		_, _ = w.Write(append(header, data...))
	case len(parts) == 2 && r.Method == http.MethodDelete:
		obj := p.objects[parts[1]]
		if obj == nil {
			p.t.Errorf("foreign or repeated delete %s", r.URL)
			http.NotFound(w, r)
			return
		}
		id, name := obj["Id"].(string), obj["Name"].(string)
		if parts[0] == "networks" {
			if r.URL.Query().Has("force") || parts[1] != name {
				p.t.Errorf("unsafe bridge removal %s", r.URL)
			}
			if p.lostReceipt == 3 && id == objectID(1) && p.objects[objectID(3)] != nil {
				p.bridgeBusy = true
				http.Error(w, "network in use", http.StatusConflict)
				return
			}
		}
		p.deleted = append(p.deleted, id)
		if id == objectID(p.failDelete) {
			p.failDelete = 0
			http.Error(w, "busy", http.StatusConflict)
			return
		}
		delete(p.objects, id)
		delete(p.objects, name)
		if parts[0] == "networks" {
			write([]any{map[string]any{"Err": nil}})
		} else {
			if parts[1] != id || r.URL.Query().Has("volumes") {
				p.t.Errorf("unsafe container removal %s", r.URL)
			}
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		p.t.Errorf("unexpected %s %s", r.Method, r.URL)
		http.NotFound(w, r)
	}
}

func (p *nativePeer) check(t *testing.T, count int, deleted ...int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.created, count)
	ids := make([]string, 0, len(deleted))
	for _, key := range deleted {
		ids = append(ids, objectID(key))
	}
	require.Equal(t, ids, append([]string{}, p.deleted...))
}

func TestConformanceNativeSelection(t *testing.T) {
	p := newNativePeer(t)
	var calls, missingBridge, missingImage atomic.Int32
	serveNative(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case libpodPrefix + "networks/missing/json":
			missingBridge.Add(1)
		case libpodPrefix + "images/missing/json":
			missingImage.Add(1)
		}
		p.ServeHTTP(w, r)
	}))
	ctx := t.Context()
	input := strings.Replace(nativeFixture, "control", "missing", 1)
	for _, invalid := range []string{
		strings.Replace(input, "[server]", "[bad_alias!]", 1),
		input + "  unused: {external: true, name: default}\n",
	} {
		require.ErrorIs(t, fixture(t, invalid).Up(ctx, RunServices("client")), testcontainers.ErrPodmanUnsupported)
		require.Zero(t, calls.Load())
	}
	d := fixture(t, strings.Replace(input, "${IMAGE:?missing}", "missing", 1))
	require.NoError(t, d.Up(ctx, RunServices("client")))
	require.NoError(t, d.Down(ctx))
	require.Zero(t, missingImage.Load())
	require.Zero(t, missingBridge.Load())
	p.check(t, 2, 2, 1)

	err := fixture(t, input).Up(ctx, RunServices("web"))
	require.ErrorContains(t, err, `inspect external network "missing"`)
	require.EqualValues(t, 1, missingBridge.Load())
	p.check(t, 2, 2, 1)
}

func TestConformanceNativePreflight(t *testing.T) {
	var calls atomic.Int32
	serveNative(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	const document = "---\nservices: {web: {image: busybox}}\n"
	const directive = "%TAG !s! tag:yaml.org,2002:\n"
	for _, header := range []string{
		directive, "\ufeff" + directive, "%YAML 1.1\n",
		"# comment\r" + directive, "# comment\n" + directive, "# comment\r\n" + directive,
		"# comment\u0085" + directive, "# comment\u2028" + directive, "# comment\u2029" + directive,
		document + "...\n" + directive, document + "...\n\ufeff" + directive,
	} {
		err := fixture(t, header+document).Up(t.Context())
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported, header)
		require.ErrorContains(t, err, "YAML directives")
		require.Zero(t, calls.Load())
	}
	for _, input := range []string{"\xff\xfe%\x00", "\xfe\xff\x00%", "#\x00\n" + document} {
		err := fixture(t, input).Up(t.Context())
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
		require.ErrorContains(t, err, "UTF-8")
		require.Zero(t, calls.Load())
	}
	for _, field := range []string{
		"env_file: [{path: 42}]", "ports: [{target: [8080]}]", "ports: ['8080-8081']",
		"ports: ['${PORTS}']", "ports: ['127.0.0.1:0:${PORTS}']", "ports: !override [8080]",
		"ports: [{target: 8080, mode: '${MODE:-host}'}, {target: 8080, mode: ingress}]",
		"ports: [{target: 8080, host_ip: '0.0.0.0'}, {target: 8080}]",
		"ports: ['${IP:-0.0.0.0}:0:8080', '0:8080']",
		"ports: ['0.0.0.0::8080', 8080]",
		"ports: ['0.0.0.0:0:8080', {target: 8080, published: '0'}]",
		"ports: [{target: 8080, published: '0', host_ip: '0.0.0.0'}, '0:8080']",
		"ports: [{target: 8080, published: 8080}]", "ports: [{target: 8080, protocol: udp}]",
		"ports: [0]", "ports: [{target: 0}]",
		"ports: !reset []", "networks: [2026-01-01]", "ports: ['8000-8001:8080-8081']",
		"<<: {command: [sleep, '1']}", "command: &cmd [echo]\n    environment: *cmd",
		"command: [echo]\n---\nservices: {}",
	} {
		d := fixture(t, "services:\n  web: {image: busybox}\n  other:\n    image: busybox\n    "+field+"\n")
		d.WithEnv(map[string]string{"PORTS": "8080-8081"})
		require.ErrorIs(t, d.Up(t.Context(), RunServices("web")), testcontainers.ErrPodmanUnsupported, field)
		require.Zero(t, calls.Load(), field)
	}
	project, err := fixture(t, `services:
  web: {image: busybox, ports: [{target: 8080, mode: '${MODE:-ingress}'}, {target: 8080}]}`).nativeProject(t.Context())
	require.NoError(t, err)
	require.Len(t, project.Services["web"].Ports, 1)
	require.Equal(t, "ingress", project.Services["web"].Ports[0].Mode)
	project, err = fixture(t, `services:
  web:
    image: busybox
    ports: [8080, '8080/tcp', {target: '8081', published: 0}, '127.0.0.1:0:8082']`).nativeProject(t.Context())
	require.NoError(t, err)
	req, err := nativeRequest(project.Services["web"])
	require.NoError(t, err)
	require.Equal(t, []string{":0:8080/tcp", ":0:8081/tcp", "127.0.0.1:0:8082/tcp"}, req.ExposedPorts)
	require.Zero(t, calls.Load())
	// Path prefixes repeat for every descendant, including alias list items.
	long := strings.Repeat("a", maxNativeKeyBytes+1)
	dotted := "n" + strings.Repeat(".", maxNativeKeyBytes)
	for _, other := range []string{
		long + ": {image: busybox, command: [one, two]}",
		"other: {image: busybox, networks: {" + dotted + ": {aliases: [one, two]}}}",
	} {
		d := fixture(t, "services:\n  web: {image: busybox}\n  "+other+"\n")
		err := d.Up(t.Context(), RunServices("web"))
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
		require.ErrorContains(t, err, "YAML mapping key exceeds")
		require.Zero(t, calls.Load())
	}
	// Each command fits the scan budget alone. The unselected service
	// pushes the combined cost over the limit without any large lookups.
	arg := strings.Repeat("${A:-x}", maxNativeBraces) + strings.Repeat("x", maxNativeScanBytes/(2*maxNativeBraces))
	d := fixture(t, `services:
  web: {image: busybox, command: ['`+arg+`']}
  other: {image: busybox, command: ['`+arg+`']}`)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.Up(canceled, RunServices("web")), context.Canceled)
	require.Zero(t, calls.Load())
	err = d.Up(t.Context(), RunServices("web"))
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.ErrorContains(t, err, "interpolation scan budget")
	require.Zero(t, calls.Load())

	nested := strings.Repeat("${A:-", maxNativeBraces+1) + "x" + strings.Repeat("}", maxNativeBraces+1)
	d = fixture(t, `services:
  web: {image: busybox}
  other: {image: busybox, command: ['`+nested+`']}`)
	err = d.Up(t.Context(), RunServices("web"))
	require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
	require.ErrorContains(t, err, "braced interpolation openers")
	require.Zero(t, calls.Load())

	// Each individual lookup fits. The two together leave no room for
	// the input itself, even when only the other service uses them.
	value := strings.Repeat("x", maxNativeBytes/2)
	for _, fields := range []string{
		"command: ['$DATA']\n    environment: {COPY: '${DATA}'}",
		"command: ['${DATA}-$DATA']",
		"command: ['${DATA:+${MISSING:-${DATA}}}']",
		"command: ['${MISSING:?${DATA}${DATA}}']",
	} {
		d := fixture(t, "services:\n  web: {image: busybox}\n  other:\n    image: busybox\n    "+fields+"\n")
		d.WithEnv(map[string]string{"DATA": value})
		err := d.Up(t.Context(), RunServices("web"))
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported, fields)
		require.ErrorContains(t, err, "interpolation exceeds")
		require.Zero(t, calls.Load(), fields)
	}
	// Three uses fit separately or in pairs, but not together with the input.
	for _, entries := range []string{"[DATA]", "{DATA: null}"} {
		d := fixture(t, `services:
  web: {image: busybox, environment: [DATA, 'COPY=${DATA}']}
  other: {image: busybox, environment: `+entries+`}`)
		d.WithEnv(map[string]string{"DATA": strings.Repeat("x", maxNativeBytes/3)})
		err := d.Up(t.Context(), RunServices("web"))
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported)
		require.ErrorContains(t, err, "interpolation exceeds")
		require.Zero(t, calls.Load())
	}
	for field, want := range map[string]string{
		"'image': alpine":                                        "duplicate YAML mapping key",
		"environment: {MODE: one, 'MODE': two}":                  "duplicate YAML mapping key",
		"environment: [MISSING]":                                 "unresolved environment key",
		"environment: {MISSING: null}":                           "unresolved environment key",
		"networks: {default: {aliases: [['${MISSING:?late}']]}}": "YAML nesting exceeds",
		"build: {context: '${MISSING:?late}'}":                   "services.other.build",
	} {
		d := fixture(t, "services:\n  web: {image: busybox}\n  other:\n    image: busybox\n    "+field+"\n")
		err := d.Up(t.Context(), RunServices("web"))
		require.ErrorIs(t, err, testcontainers.ErrPodmanUnsupported, field)
		require.ErrorContains(t, err, want)
		require.Zero(t, calls.Load())
	}
	d = fixture(t, "services: {web: {image: busybox}, other: {image: busybox, networks: [42]}}")
	require.ErrorContains(t, d.Up(t.Context(), RunServices("web")), "validate native Compose input")
	require.Zero(t, calls.Load())
}

func TestConformanceNativeHTTP(t *testing.T) {
	var otherCalls atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		otherCalls.Add(1)
	}))
	defer other.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/ready", http.StatusFound)
		case "/other":
			http.Redirect(w, r, other.URL, http.StatusFound)
		case "/scheme":
			http.Redirect(w, r, "https://"+r.Host, http.StatusFound)
		case "/host":
			_, port, _ := net.SplitHostPort(r.Host)
			http.Redirect(w, r, "http://localhost:"+port, http.StatusFound)
		case "/ready":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer origin.Close()
	_, port, err := net.SplitHostPort(origin.Listener.Addr().String())
	require.NoError(t, err)
	for _, path := range []string{"/same", "/other", "/scheme", "/host"} {
		t.Run(path, func(t *testing.T) {
			p := peer(t)
			p.mu.Lock()
			p.hostPort = port
			p.mu.Unlock()
			d := fixture(t, nativeFixture)
			strategy := wait.ForHTTP(path).WithPort("8080/tcp").WithStartupTimeout(3 * time.Second)
			err := d.WaitForService("web", wait.ForAll(strategy)).Up(t.Context(), RunServices("web"))
			if path == "/same" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "cross-origin redirect rejected")
			}
			require.NoError(t, d.Down(t.Context()))
			p.check(t, 2, 2, 1)
			require.Zero(t, otherCalls.Load())
		})
	}
}

func TestConformanceNativeCompose(t *testing.T) {
	p := peer(t)
	d, sibling := fixture(t, nativeFixture), fixture(t, nativeFixture)
	ctx := t.Context()
	require.Empty(t, d.Services())
	require.NoError(t, d.WaitForService("web", wait.ForLog("ready").WithStartupTimeout(3*time.Second)).Up(ctx))
	require.Equal(t, []string{"client", "web"}, d.Services())
	web, err := d.ServiceContainer(ctx, "web")
	require.NoError(t, err)
	require.Equal(t, objectID(3), web.GetContainerID())
	port, err := web.MappedPort(ctx, "8080/tcp")
	require.NoError(t, err)
	require.Equal(t, "33001", port.Port())
	_, err = d.ServiceContainer(ctx, "server")
	require.Error(t, err)
	require.Error(t, d.Up(ctx))
	require.ErrorIs(t, d.Down(ctx, RemoveVolumes(true)), testcontainers.ErrPodmanUnsupported)
	p.check(t, 3)
	p.mu.Lock()
	clientSpec, webSpec := p.created[1], p.created[2]
	p.mu.Unlock()
	require.NotContains(t, clientSpec, "publish_image_ports")
	require.NotContains(t, clientSpec, "portmappings")
	require.Equal(t, objectID(100), webSpec["image"])
	require.Equal(t, []any{map[string]any{"host_ip": "127.0.0.1", "host_port": float64(0), "container_port": float64(8080), "range": float64(1), "protocol": "tcp"}}, webSpec["portmappings"])
	require.Equal(t, map[string]any{objectID(1): map[string]any{"aliases": []any{"web", "server"}}, objectID(99): map[string]any{"aliases": []any{"web", "public-web"}}}, webSpec["networks"])
	require.NoError(t, sibling.Up(ctx, RunServices("client")))
	require.Equal(t, []string{"client"}, sibling.Services())
	web.ID = objectID(5) // mutable public field cannot redirect removal
	require.Equal(t, objectID(3), web.GetContainerID())
	web.ID = "" // even the logging hook must still see the full immutable ID
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, d.Down(canceled))
	require.NoError(t, d.Down(ctx))
	p.check(t, 5, 3, 2, 1)
	_, err = d.ServiceContainer(ctx, "web")
	require.Error(t, err)
	require.Empty(t, d.Services())
	require.NoError(t, sibling.Down(ctx))
	p.check(t, 5, 3, 2, 1, 5, 4)
}

type cancelWait struct{ cancel context.CancelFunc }

func (w cancelWait) WaitUntilReady(ctx context.Context, _ wait.StrategyTarget) error {
	w.cancel()
	return ctx.Err()
}

func TestConformanceNativeRollback(t *testing.T) {
	t.Run("partial start and retry", func(t *testing.T) {
		p := peer(t)
		p.mu.Lock()
		p.failStart, p.failDelete = 3, 3
		p.mu.Unlock()
		d := fixture(t, nativeFixture)
		err := d.Up(t.Context())
		require.ErrorContains(t, err, "start service")
		require.ErrorContains(t, err, "terminate service")
		p.check(t, 3, 3, 2)
		require.Error(t, d.Up(t.Context()))
		require.NoError(t, d.Down(t.Context()))
		p.check(t, 3, 3, 2, 3, 1)
		require.NoError(t, d.Up(t.Context()))
		require.NoError(t, d.Down(t.Context()))
		p.check(t, 6, 3, 2, 3, 1, 6, 5, 4)
	})
	t.Run("cancel and retry bridge", func(t *testing.T) {
		p := peer(t)
		p.mu.Lock()
		p.failDelete = 1
		p.mu.Unlock()
		d := fixture(t, nativeFixture)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := d.WaitForService("web", cancelWait{cancel}).Up(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "remove bridge")
		require.Error(t, d.Up(t.Context()))
		require.NoError(t, d.Down(ctx))
		p.check(t, 3, 3, 2, 1, 1)
	})
	t.Run("log ceiling", func(t *testing.T) {
		p := peer(t)
		p.mu.Lock()
		p.overflow = true
		p.mu.Unlock()
		d := fixture(t, nativeFixture)
		err := d.WaitForService("web", wait.ForLog("ready").WithStartupTimeout(3*time.Second)).Up(t.Context())
		require.ErrorContains(t, err, "native Podman logs exceed 1048576 bytes")
		p.check(t, 3, 3, 2, 1)
	})
	t.Run("unconfirmed receipt", func(t *testing.T) {
		p := newNativePeer(t)
		p.lostReceipt = 1
		foreign := map[string]any{"Id": objectID(98), "Name": "unrelated"}
		p.objects[objectID(98)], p.objects["unrelated"] = foreign, foreign
		control := p.objects["control"]
		var images atomic.Int32
		removed := make(chan struct{})
		serveNative(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := strings.TrimPrefix(r.URL.Path, libpodPrefix)
			switch {
			case path == "images/"+fixtureImage+"/json" && images.Add(1) == 2:
				// The next Up reached preflight. Let the helper settle before
				// requesting the same network bind, not after its grace timer.
				select {
				case <-removed:
				case <-time.After(5 * time.Second):
					http.Error(w, "helper did not reconcile", http.StatusGatewayTimeout)
					return
				}
			case strings.HasPrefix(path, "containers/") && strings.HasSuffix(path, "/json") && images.Load() < 2:
				http.NotFound(w, r)
				return
			case r.Method == http.MethodDelete && path == "containers/"+objectID(1):
				defer close(removed)
			}
			p.ServeHTTP(w, r)
		}))
		d := fixture(t, "services: {app: {image: "+fixtureImage+", networks: [control]}}\nnetworks: {control: {external: true}}")
		ctx := t.Context()
		require.ErrorContains(t, d.Up(ctx), "start service")
		require.NoError(t, d.Down(ctx))
		require.Empty(t, d.Services())
		p.check(t, 1)
		require.NoError(t, d.Up(ctx))
		app, err := d.ServiceContainer(ctx, "app")
		require.NoError(t, err)
		require.Equal(t, objectID(2), app.GetContainerID())
		require.ErrorContains(t, d.Up(ctx), "already allocated")
		p.check(t, 2, 1)
		require.NoError(t, d.Down(ctx))
		p.check(t, 2, 1, 2)
		p.mu.Lock()
		defer p.mu.Unlock()
		require.NotEqual(t, p.created[0]["name"], p.created[1]["name"])
		require.Equal(t, map[string]map[string]any{
			objectID(98): foreign, "unrelated": foreign,
			objectID(99): control, "control": control,
		}, p.objects)
	})
	t.Run("lost second receipt on owned bridge", func(t *testing.T) {
		p := peer(t)
		foreign := map[string]any{"Id": objectID(98), "Name": "unrelated"}
		p.mu.Lock()
		p.objects[objectID(98)], p.objects["unrelated"] = foreign, foreign
		p.lostReceipt = 3
		p.mu.Unlock()
		d := fixture(t, nativeFixture)
		ctx := t.Context()
		err := d.Up(ctx)
		require.ErrorContains(t, err, `start service "web"`)
		require.ErrorContains(t, err, "remove bridge")
		require.Error(t, d.Up(ctx))
		require.Eventually(t, func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return p.objects[objectID(3)] == nil
		}, 5*time.Second, 10*time.Millisecond)
		p.check(t, 3, 2, 3)
		p.mu.Lock()
		busy, bridge := p.bridgeBusy, p.objects[objectID(1)]
		client, web := p.created[1], p.created[2]
		p.mu.Unlock()
		require.True(t, busy)
		require.NotNil(t, bridge)
		require.Contains(t, client["networks"], objectID(1))
		require.Contains(t, web["networks"], objectID(1))
		require.Contains(t, web["networks"], objectID(99))
		require.NoError(t, d.Down(ctx))
		require.NoError(t, d.Down(ctx))
		p.check(t, 3, 2, 3, 1)
		p.mu.Lock()
		defer p.mu.Unlock()
		control := map[string]any{"Id": objectID(99), "Name": "control", "driver": "bridge", "dns_enabled": true}
		require.Equal(t, map[string]map[string]any{
			objectID(98): foreign, "unrelated": foreign,
			objectID(99): control, "control": control,
		}, p.objects)
	})
	t.Run("preflight", func(t *testing.T) {
		p := peer(t)
		p.mu.Lock()
		p.imageVolume = true
		p.mu.Unlock()
		d := fixture(t, nativeFixture)
		require.ErrorIs(t, d.Up(t.Context()), testcontainers.ErrPodmanUnsupported)
		p.mu.Lock()
		p.imageVolume = false
		p.objects["control"]["dns_enabled"] = false
		p.mu.Unlock()
		require.ErrorIs(t, d.Up(t.Context()), testcontainers.ErrPodmanUnsupported)
		p.check(t, 0)
	})
}
