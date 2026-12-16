package testcontainers

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/internal/libpod"
	"github.com/testcontainers/testcontainers-go/internal/logsnapshot"
)

func (p *podmanResource) endpoint(action string) string {
	return "/containers/" + url.PathEscape(p.resource.ID) + "/" + action
}

func (p *podmanResource) start(ctx context.Context) error {
	err := p.client.JSON(ctx, http.MethodPost, p.endpoint("start"), nil, nil, nil)
	if libpod.IsStatus(err, http.StatusNotModified) {
		return nil
	}
	return err
}

func (p *podmanResource) stop(ctx context.Context, timeout *time.Duration) error {
	q := url.Values{}
	if timeout != nil {
		if *timeout < 0 {
			return fmt.Errorf("unbounded stop: %w", ErrPodmanUnsupported)
		}
		q.Set("timeout", strconv.Itoa(int(timeout.Seconds())))
	}
	err := p.client.JSON(ctx, http.MethodPost, p.endpoint("stop"), q, nil, nil)
	if libpod.IsStatus(err, http.StatusNotModified) {
		return nil
	}
	return err
}

func (c *DockerContainer) terminatePodman(ctx context.Context, options *TerminateOptions) error {
	if len(options.volumes) != 0 {
		return fmt.Errorf("remove arbitrary volumes by name: %w", ErrPodmanUnsupported)
	}
	p := c.native
	if err := c.Stop(options.Context(), options.StopTimeout()); err != nil && !libpod.IsStatus(err, http.StatusNotFound) {
		return err
	}
	before := c.terminatingHook(ctx)
	if err := p.remove(ctx); err != nil {
		return errors.Join(before, err)
	}
	c.isRunning.Store(false)
	return errors.Join(before, c.terminatedHook(ctx))
}

func (p *podmanResource) inspect(ctx context.Context) (*client.ContainerInspectResult, error) {
	// Native HostConfig contains incompatible security/resource types. Decode
	// only the fields needed by the public wait and endpoint contracts.
	var data struct {
		container.InspectResponse
		HostConfig struct{ NetworkMode container.NetworkMode }
	}
	if err := p.client.JSON(ctx, http.MethodGet, p.endpoint("json"), nil, nil, &data); err != nil {
		return nil, err
	}
	out := data.InspectResponse
	if out.ID != p.resource.ID || out.State == nil || out.NetworkSettings == nil || out.Config == nil {
		return nil, errors.New("invalid native Podman container inspection")
	}
	out.HostConfig = &container.HostConfig{NetworkMode: data.HostConfig.NetworkMode}
	switch out.State.Status {
	case "configured":
		out.State.Status = "created"
	case "stopped":
		out.State.Status = "exited"
	}
	return &client.ContainerInspectResult{Container: out}, nil
}

func (p *podmanResource) logStream(ctx context.Context, follow bool, since string) (io.ReadCloser, error) {
	q := url.Values{"stdout": {"true"}, "stderr": {"true"}, "follow": {strconv.FormatBool(follow)}}
	if since != "" {
		q.Set("since", since)
	}
	resp, err := p.client.Do(ctx, http.MethodGet, p.endpoint("logs"), q, nil, nil)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func (p *podmanResource) logs(ctx context.Context) (io.ReadCloser, error) {
	logsnapshot.MarkNative(ctx)
	rc, err := p.logStream(ctx, false, "")
	if err != nil {
		return nil, err
	}
	return &podmanLogReader{ReadCloser: rc}, nil
}

// Native logs always have eight-byte stream headers, even for a TTY.
// Decode incrementally so closing a partially read log also closes the socket.
type podmanLogReader struct {
	io.ReadCloser
	remaining uint32
}

func (r *podmanLogReader) Read(buf []byte) (int, error) {
	for r.remaining == 0 {
		var header [8]byte
		if _, err := io.ReadFull(r.ReadCloser, header[:]); err != nil {
			return 0, err
		}
		if header[0] != 1 && header[0] != 2 {
			return 0, errors.New("invalid native log frame")
		}
		r.remaining = binary.BigEndian.Uint32(header[4:])
	}
	n, err := r.ReadCloser.Read(buf[:min(int64(len(buf)), int64(r.remaining))])
	r.remaining -= uint32(n)
	if errors.Is(err, io.EOF) && r.remaining != 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (p *podmanResource) exec(ctx context.Context, cmd []string, opts []tcexec.ProcessOption) (int, io.Reader, error) {
	proc := tcexec.NewProcessOptions(cmd)
	for _, opt := range opts {
		opt.Apply(proc)
	}
	if err := podmanFields(proc.ExecConfig, "Cmd", "Env", "User", "WorkingDir", "AttachStdout", "AttachStderr"); err != nil {
		return 0, nil, err
	}
	var created struct{ ID string }
	cfg := proc.ExecConfig
	request := map[string]any{"Cmd": cfg.Cmd, "Env": cfg.Env, "User": cfg.User, "WorkingDir": cfg.WorkingDir, "AttachStdout": cfg.AttachStdout, "AttachStderr": cfg.AttachStderr}
	if err := p.client.JSON(ctx, http.MethodPost, p.endpoint("exec"), nil, request, &created); err != nil {
		return 0, nil, err
	}
	root := "/exec/" + url.PathEscape(created.ID)
	headers := http.Header{"Connection": {"Upgrade"}, "Upgrade": {"tcp"}, "Content-Type": {"application/json"}}
	resp, err := p.client.Do(ctx, http.MethodPost, root+"/start", nil, bytes.NewBufferString(`{"Detach":false,"Tty":false}`), headers)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return 0, nil, fmt.Errorf("native exec upgrade: %s", resp.Status)
	}
	const limit = 64 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return 0, nil, err
	}
	if len(data) > limit {
		return 0, nil, errors.New("native exec output exceeded 64 MiB")
	}
	proc.Reader = bytes.NewReader(data)
	for _, opt := range opts {
		opt.Apply(proc)
	}
	// Podman can close the stream before publishing the final exit code.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		var result struct {
			Running  bool
			ExitCode *int
		}
		if err = p.client.JSON(ctx, http.MethodGet, root+"/json", nil, nil, &result); err != nil {
			return 0, nil, err
		}
		if !result.Running && result.ExitCode != nil && *result.ExitCode >= 0 {
			return *result.ExitCode, proc.Reader, nil
		}
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (p *podmanResource) copyTo(ctx context.Context, dest string, archive io.Reader) error {
	body, err := gzip.NewReader(archive)
	if err != nil {
		return err
	}
	defer body.Close()
	resp, err := p.client.Do(ctx, http.MethodPut, p.endpoint("archive"), url.Values{"path": {dest}}, body, http.Header{"Content-Type": {"application/x-tar"}})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (p *podmanResource) copyFrom(ctx context.Context, src string) (io.ReadCloser, error) {
	resp, err := p.client.Do(ctx, http.MethodGet, p.endpoint("archive"), url.Values{"path": {src}}, nil, nil)
	if err != nil {
		return nil, err
	}
	reader := tar.NewReader(resp.Body)
	if _, err = reader.Next(); err != nil {
		resp.Body.Close()
		return nil, err
	}
	return &FileFromContainer{underlying: &resp.Body, tarreader: reader}, nil
}
