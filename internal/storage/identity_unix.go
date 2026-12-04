//go:build unix && !android && !ios && !aix && !solaris && !hurd

package storage

import (
	"os"
	"syscall"
)

func identity(_ string, st os.FileInfo) (fileID, error) {
	s := st.Sys().(*syscall.Stat_t)
	return fileID{uint64(s.Dev), uint64(s.Ino)}, nil
}
func linkCount(f *os.File) (uint64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return uint64(st.Sys().(*syscall.Stat_t).Nlink), nil
}
