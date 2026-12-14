// Package logsnapshot bounds internal reads of decoded native Podman logs.
package logsnapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
)

// Readiness needs a complete snapshot for arbitrary regexps and callbacks
// receiving all captures. Keep one consistent ceiling for every matcher.
// Diagnostics need only a short prefix to explain a failed startup.
const (
	Readiness  = 1 << 20
	Diagnostic = 64 << 10
)

type pollKey struct{}

// Open identifies native polls even when opening the stream fails, without
// extending StrategyTarget or changing the public log stream or its errors.
func Open(ctx context.Context, logs func(context.Context) (io.ReadCloser, error)) (io.ReadCloser, bool, error) {
	var native atomic.Bool
	r, err := logs(context.WithValue(ctx, pollKey{}, &native))
	return r, native.Load(), err
}

func MarkNative(ctx context.Context) {
	if native, ok := ctx.Value(pollKey{}).(*atomic.Bool); ok {
		native.Store(true)
	}
}

// Read closes a native stream before matching, logging or retrying. The
// underlying HTTP request carries ctx, so cancellation interrupts blocked reads.
func Read(ctx context.Context, r io.ReadCloser, limit int64) ([]byte, error) {
	defer r.Close()
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(b)) > limit {
		return b[:limit], errors.Join(fmt.Errorf("native Podman logs exceed %d bytes (truncated)", limit), err, ctx.Err())
	}
	return b, errors.Join(err, ctx.Err())
}
