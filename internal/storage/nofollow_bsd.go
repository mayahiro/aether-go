//go:build dragonfly || freebsd

package storage

import "syscall"

const noFollowErrno = syscall.EMLINK
