//go:build !darwin && !linux && !dragonfly && !freebsd && !netbsd && !openbsd && !windows

package storage

import "os"

func lockFile(*os.File) error { return nil }

func matchesHandle(*os.File, string) (bool, error) { return true, nil }
