package wait_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/waitpolicy"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestHTTPStrategyNativeComposeProxy(t *testing.T) {
	// ProxyFromEnvironment caches its first lookup for the process. Start a
	// fresh test binary so neither the caller nor other tests set the policy.
	if os.Getenv("TC_HTTP_PROXY_CHILD") == "" {
		var calls atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !r.URL.IsAbs() || r.URL.Hostname() != "0.0.0.0" || r.URL.Path != "/standard" {
				t.Errorf("unexpected proxy request: %s", r.URL)
			}
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer proxy.Close()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHTTPStrategyNativeComposeProxy$")
		cmd.Env = append(os.Environ(), "TC_HTTP_PROXY_CHILD=1", "HTTP_PROXY="+proxy.URL,
			"http_proxy=", "NO_PROXY=", "no_proxy=", "REQUEST_METHOD=")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Equal(t, int32(1), calls.Load())
		return
	}

	var direct atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/native" {
			t.Errorf("unexpected direct request: %s", r.URL)
		}
		direct.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer origin.Close()
	_, port, err := net.SplitHostPort(origin.Listener.Addr().String())
	require.NoError(t, err)
	// Linux routes a dial to 0.0.0.0 locally. Unlike 127.0.0.1 it does not
	// trigger Go's proxy exemption, and the listener stays loopback-only.
	target := &wait.MockStrategyTarget{
		HostImpl: func(context.Context) (string, error) { return "0.0.0.0", nil },
		MappedPortImpl: func(context.Context, string) (network.Port, error) {
			return network.MustParsePort(port + "/tcp"), nil
		},
		StateImpl: func(context.Context) (*container.State, error) {
			return &container.State{Running: true}, nil
		},
	}
	probe := func(ctx context.Context, path string) {
		t.Helper()
		strategy := wait.ForHTTP(path).WithPort("8080/tcp").WithStartupTimeout(3 * time.Second)
		require.NoError(t, strategy.WaitUntilReady(ctx, target))
	}
	probe(t.Context(), "/standard")
	require.Zero(t, direct.Load())
	probe(waitpolicy.NativeCompose(t.Context()), "/native")
	require.Equal(t, int32(1), direct.Load())
}
