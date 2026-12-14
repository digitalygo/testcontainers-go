//go:build unix

package compose

import "syscall"

const nativeNonblock = syscall.O_NONBLOCK
