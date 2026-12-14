package compose

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go"
)

func TestNativeComposeProjectFileKind(t *testing.T) {
	var calls atomic.Int32
	serveNative(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	dir := t.TempDir()
	path := filepath.Join(dir, "compose.yaml")
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink(path, link))
	d, err := NewDockerComposeWith(WithStackFiles(link))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.Up(ctx), context.Canceled, "cancel before resolving the dangling link")

	require.NoError(t, os.WriteFile(path, []byte("services: {app: {image: busybox}}"), 0o600))
	_, err = d.nativeProject(t.Context())
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	require.ErrorIs(t, d.Up(t.Context()), testcontainers.ErrPodmanUnsupported)
	require.Zero(t, calls.Load())
}
