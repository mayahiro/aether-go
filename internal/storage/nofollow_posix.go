//go:build (darwin && !ios) || (linux && !android) || openbsd

package storage

import "syscall"

const noFollowErrno = syscall.ELOOP
