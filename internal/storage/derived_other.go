//go:build !darwin && !linux && !dragonfly && !freebsd && !netbsd && !openbsd && !windows

package storage

import "os"

func openDerived(string, bool) (*os.File, error) { return nil, ErrCompactUnsupported }
