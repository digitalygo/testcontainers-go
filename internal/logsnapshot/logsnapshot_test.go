package logsnapshot

import (
	"context"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

type trackedReader struct {
	io.Reader
	closed int
}

func (r *trackedReader) Close() error {
	r.closed++
	return nil
}

func TestReadClosesNativeLogs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader io.Reader
		want   string
		err    error
	}{
		{"complete", strings.NewReader("abcd"), "abcd", nil},
		{"overflow", strings.NewReader("abcdef"), "abcd", nil},
		{"partial", io.MultiReader(strings.NewReader("a"), iotest.ErrReader(io.ErrUnexpectedEOF)), "a", io.ErrUnexpectedEOF},
		{"cancel", iotest.ErrReader(context.Canceled), "", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &trackedReader{Reader: tc.reader}
			b, err := Read(t.Context(), r, 4)
			require.Equal(t, 1, r.closed)
			require.Equal(t, tc.want, string(b))
			if tc.name == "overflow" {
				require.ErrorContains(t, err, "truncated")
				require.Equal(t, 1, tc.reader.(*strings.Reader).Len())
			} else {
				require.ErrorIs(t, err, tc.err)
			}
		})
	}
}
