//go:build !linux

package libpod

import "errors"

func (*session) start(string) error { return errors.New("native Libpod cleanup requires Linux") }
