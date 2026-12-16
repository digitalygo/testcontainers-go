//go:build linux

package testcontainers

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/testcontainers/testcontainers-go/internal/libpod"
	"github.com/testcontainers/testcontainers-go/internal/logsnapshot"
	"github.com/testcontainers/testcontainers-go/wait"
)

func nativeLogPeer(t *testing.T, logs http.HandlerFunc) (*DockerContainer, *bytes.Buffer) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", path)
	require.NoError(t, err)
	mux := http.NewServeMux()
	const prefix = "GET /v5.4.2/libpod/"
	mux.HandleFunc(prefix+"info", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Libpod-API-Version", "5.4.2")
		_, _ = io.WriteString(w, `{"version":{"Version":"5.4.2","APIVersion":"5.4.2"},"host":{"os":"linux","security":{"rootless":true}}}`)
	})
	mux.HandleFunc(prefix+"containers/sample/json", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"Id":"sample","State":{"Running":true},"Config":{},"NetworkSettings":{}}`)
	})
	mux.HandleFunc(prefix+"containers/sample/logs", logs)
	server := http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(l) }()
	t.Cleanup(func() { _ = server.Close() })
	t.Setenv("CONTAINER_HOST", "unix://"+path)
	client, err := libpod.New(t.Context())
	require.NoError(t, err)
	var output bytes.Buffer
	return &DockerContainer{native: &podmanResource{client: client, resource: libpod.Resource{ID: "sample"}}, logger: log.New(&output, "", 0)}, &output
}

func logFrames(parts ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		for i, part := range parts {
			header := [8]byte{byte(1 + i%2)}
			binary.BigEndian.PutUint32(header[4:], uint32(len(part)))
			_, _ = w.Write(header[:])
			_, _ = io.WriteString(w, part)
		}
	}
}

func TestNativePodmanFollowOutput(t *testing.T) {
	stdout := strings.Repeat("o", logsnapshot.Readiness+1)
	stderr := strings.Repeat("e", logsnapshot.Readiness+1)
	closed := make(chan struct{})
	c, _ := nativeLogPeer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("follow") != "true" {
			t.Error("expected a follow request")
			return
		}
		logFrames(stdout, stderr, "echo "+lastMessage+"\n")(w, r)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		close(closed)
	})
	consumer := &TestLogTypeConsumer{LogTypes: make(map[string]string), Ack: make(chan bool, 1)}
	c.FollowOutput(consumer)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Keep the request alive past StopLogProducer's drain period.
	require.NoError(t, c.StartLogProducer(ctx, WithLogProductionTimeout(30*time.Second)))
	select {
	case <-consumer.Ack:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not receive the final frame")
	}
	require.NoError(t, c.StopLogProducer())
	require.ErrorIs(t, context.Cause(c.logProductionCtx), errLogProductionStop)
	select {
	case <-c.logProductionDone:
	default:
		t.Fatal("stop returned before the log producer exited")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("stop left the follow request open")
	}
	require.Equal(t, map[string]string{StdoutLog: stdout, StderrLog: stderr}, consumer.LogTypes)
}

func TestNativePodmanLogSnapshot(t *testing.T) {
	const limit = 1 << 20
	t.Run("complete frames", func(t *testing.T) {
		c, _ := nativeLogPeer(t, logFrames("rea", "dy1\nready", "2"))
		require.NoError(t, wait.ForLog("ready").WithOccurrence(2).WaitUntilReady(t.Context(), c))
		require.NoError(t, wait.ForLog(`(?m)^ready\d$`).AsRegexp().WithOccurrence(2).WaitUntilReady(t.Context(), c))
		var captures [][][]byte
		strategy := wait.ForLog(`ready(\d)`).Submatch(func(_ string, matches [][][]byte) error {
			captures = matches
			return nil
		})
		require.NoError(t, strategy.WaitUntilReady(t.Context(), c))
		require.Equal(t, [][][]byte{{[]byte("ready1"), []byte("1")}, {[]byte("ready2"), []byte("2")}}, captures)
	})
	t.Run("exact boundary", func(t *testing.T) {
		c, _ := nativeLogPeer(t, logFrames(strings.Repeat(".", limit-5), "ready"))
		require.NoError(t, wait.ForLog(`ready$`).AsRegexp().WaitUntilReady(t.Context(), c))
	})
	t.Run("overflow", func(t *testing.T) {
		text := "ready" + strings.Repeat(".", limit-5) + "!"
		c, _ := nativeLogPeer(t, logFrames(text))
		called := false
		for _, strategy := range []*wait.LogStrategy{wait.ForLog("ready"), wait.ForLog(`ready`).AsRegexp(), wait.ForLog(`ready`).Submatch(func(string, [][][]byte) error {
			called = true
			return nil
		})} {
			err := strategy.WithStartupTimeout(3*time.Second).WaitUntilReady(t.Context(), c)
			require.ErrorContains(t, err, "native Podman logs exceed 1048576 bytes")
		}
		require.False(t, called)
		r, err := c.Logs(t.Context())
		require.NoError(t, err)
		defer r.Close()
		b, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, text, string(b))
	})
	t.Run("complete diagnostic", func(t *testing.T) {
		text := strings.Repeat(".", 64<<10)
		c, output := nativeLogPeer(t, logFrames(text))
		c.printLogs(t.Context(), errors.New("failed"))
		require.Equal(t, "container logs (failed):\n"+text+"\n", output.String())
	})
	t.Run("diagnostic", func(t *testing.T) {
		prefix := strings.Repeat(".", 64<<10)
		done := make(chan struct{})
		c, output := nativeLogPeer(t, func(w http.ResponseWriter, r *http.Request) {
			logFrames(prefix, "tail")(w, r)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
			close(done)
		})
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		c.printLogs(ctx, errors.New("failed"))
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("diagnostic did not close the stream on overflow")
		}
		require.NoError(t, ctx.Err())
		require.Contains(t, output.String(), "truncated")
		require.Contains(t, output.String(), prefix)
		require.NotContains(t, output.String(), "tail")
	})
	t.Run("invalid frame", func(t *testing.T) {
		c, output := nativeLogPeer(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(make([]byte, 8))
		})
		err := wait.ForLog("ready").WithStartupTimeout(time.Second).WaitUntilReady(t.Context(), c)
		require.ErrorContains(t, err, "invalid native log frame")
		c.printLogs(t.Context(), errors.New("failed"))
		require.Contains(t, output.String(), "failed reading container logs: invalid native log frame")
	})
	t.Run("incomplete frame", func(t *testing.T) {
		c, _ := nativeLogPeer(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "\x01\x00\x00\x00\x00\x00\x00\x06ready")
		})
		err := wait.ForLog("ready").WithStartupTimeout(time.Second).WaitUntilReady(t.Context(), c)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
	t.Run("cancel between polls", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c, _ := nativeLogPeer(t, logFrames("starting"))
		strategy := wait.ForLog("ready").WithPollInterval(2 * time.Second).Submatch(func(string, [][][]byte) error {
			time.AfterFunc(50*time.Millisecond, cancel)
			return errors.New("not ready")
		})
		start := time.Now()
		err := strategy.WaitUntilReady(ctx, c)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "not ready")
		require.Less(t, time.Since(start), time.Second)
	})
	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		c, _ := nativeLogPeer(t, func(w http.ResponseWriter, r *http.Request) {
			logFrames("ready")(w, r)
			_ = http.NewResponseController(w).Flush()
			cancel()
			<-r.Context().Done()
			close(done)
		})
		err := wait.ForLog("ready").WaitUntilReady(ctx, c)
		require.ErrorIs(t, err, context.Canceled)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("log request remained open")
		}
	})
}
