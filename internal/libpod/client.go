// Package libpod speaks only the native rootless Podman API over a local Unix socket.
package libpod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const prefix = "/v5.4.2/libpod"

// Socket resolves an explicit endpoint without consulting Docker settings.
func Socket() (string, error) {
	if runtime.GOOS != "linux" {
		return "", errors.New("native rootless Podman requires Linux")
	}
	if host, ok := os.LookupEnv("CONTAINER_HOST"); ok {
		path, ok := strings.CutPrefix(host, "unix://")
		if !ok || !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" || strings.ContainsAny(path, "?#%\\") || strings.ContainsFunc(path, func(r rune) bool { return r <= ' ' || r == 127 }) {
			return "", errors.New("CONTAINER_HOST must be unix:///absolute/socket/path")
		}
		return path, nil
	}
	dir := os.Getenv("XDG_RUNTIME_DIR")
	if dir == "" {
		dir = fmt.Sprintf("/run/user/%d", os.Geteuid())
	}
	if !filepath.IsAbs(dir) {
		return "", errors.New("XDG_RUNTIME_DIR must be absolute")
	}
	return filepath.Join(dir, "podman", "podman.sock"), nil
}

type Client struct {
	Socket    string
	Version   string
	transport *http.Transport
}

// New validates the server before exposing any operational endpoint.
func New(ctx context.Context) (*Client, error) {
	socket, err := Socket()
	if err != nil {
		return nil, err
	}
	return connect(ctx, socket)
}

func connect(ctx context.Context, socket string) (*Client, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	dialer := net.Dialer{Timeout: 5 * time.Second}
	c := &Client{Socket: socket, transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		},
		DisableCompression: true, IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: 1 << 20,
	}}
	resp, err := c.Do(ctx, http.MethodGet, "/info", nil, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("native Podman info on %s: %w", socket, err)
	}
	var info struct {
		Version struct{ Version, APIVersion string }
		Host    struct {
			OS       string
			Security struct{ Rootless bool }
		}
	}
	if err = decode(resp, &info); err != nil {
		return nil, fmt.Errorf("native Podman info: %w", err)
	}
	v := info.Version
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Libpod-API-Version") != v.APIVersion || !supported(v.APIVersion) || !supported(v.Version) {
		return nil, fmt.Errorf("expected native Podman >= 5.4.2, got server %q API %q", v.Version, v.APIVersion)
	}
	if !info.Host.Security.Rootless || info.Host.OS != "linux" {
		return nil, errors.New("native Podman requires a rootless Linux server")
	}
	c.Version = v.Version
	return c, nil
}

func supported(s string) bool {
	parts := strings.Split(s, ".")
	var v [3]int
	if len(parts) != len(v) {
		return false
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 || strconv.Itoa(n) != p {
			return false
		}
		v[i] = n
	}
	return v[0] > 5 || v[0] == 5 && (v[1] > 4 || v[1] == 4 && v[2] >= 2)
}

type StatusError struct {
	StatusCode int
	Message    string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("Libpod HTTP %d: %s", e.StatusCode, e.Message)
}

func IsStatus(err error, code int) bool {
	var e *StatusError
	return errors.As(err, &e) && e.StatusCode == code
}

// Do never follows redirects or resolves proxies. A caller
// owns the response body, including upgraded bidirectional exec connections.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, body io.Reader, headers http.Header) (*http.Response, error) {
	decoded, err := url.PathUnescape(path)
	if err != nil || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#") || strings.ContainsAny(decoded, "%\\\x00\r\n") || strings.Contains(decoded, "//") || strings.Contains(decoded+"/", "/../") || strings.Contains(decoded+"/", "/./") {
		return nil, errors.New("invalid native Libpod path")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+prefix+path, body)
	if err != nil {
		cancel()
		return nil, err
	}
	req.URL.RawQuery = query.Encode()
	if headers != nil {
		req.Header = headers.Clone()
	}
	// Do not let Transport replay a mutation on a stale pooled connection.
	if method != http.MethodGet && method != http.MethodHead {
		req.Close = req.Header.Get("Upgrade") == ""
		req.Header.Del("Idempotency-Key")
		req.Header.Del("X-Idempotency-Key")
	}
	resp, err := c.transport.RoundTrip(req)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		if rw, ok := resp.Body.(io.ReadWriteCloser); ok {
			// A protocol switch detaches the connection from net/http's cancellation.
			stop := context.AfterFunc(ctx, func() { _ = rw.Close() })
			resp.Body = &upgrade{rw, func() { stop(); cancel() }}
			return resp, nil
		}
	}
	resp.Body = &stream{resp.Body, cancel}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		// Ownership decisions depend on a complete receipt, including 404s.
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
		if err != nil {
			return nil, fmt.Errorf("read native error response: %w", err)
		}
		if len(data) > 4096 {
			return nil, errors.New("native error response exceeds 4 KiB")
		}
		return nil, &StatusError{resp.StatusCode, strings.TrimSpace(string(data))}
	}
	return resp, nil
}

type stream struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (s *stream) Close() error { defer s.cancel(); return s.ReadCloser.Close() }

type upgrade struct {
	io.ReadWriteCloser
	cancel context.CancelFunc
}

func (s *upgrade) Close() error { defer s.cancel(); return s.ReadWriteCloser.Close() }

// JSON sends an optional JSON body and decodes a bounded response. Use Do for streams.
func (c *Client) JSON(ctx context.Context, method, path string, query url.Values, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	resp, err := c.Do(ctx, method, path, query, body, http.Header{"Content-Type": {"application/json"}})
	if err != nil {
		return err
	}
	return decode(resp, out)
}

func decode(resp *http.Response, out any) error {
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("native Libpod JSON exceeds 16 MiB")
	}
	return json.Unmarshal(data, out)
}
