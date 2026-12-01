//go:build !unix && !windows

package storage

import "os"

func identity(string, os.FileInfo) (fileID, error) { return fileID{}, ErrCompactUnsupported }
func linkCount(*os.File) (uint64, error)           { return 0, ErrCompactUnsupported }
