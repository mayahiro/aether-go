//go:build unix && !android && !ios && !aix && !solaris && !hurd && !aether_buffered

package storage

import (
	"syscall"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type mappedFile []byte

func (m mappedFile) Bytes() []byte { return m }
func (m mappedFile) Close() error  { return syscall.Munmap(m) }
func (m mappedFile) liveAppend()   {}
func (f *osFile) MapReadOnly(n int64) (Mapping, error) {
	if n <= 0 || int64(int(n)) != n {
		return nil, chunk.ErrCorrupt
	}
	p, err := syscall.Mmap(int(f.Fd()), 0, int(n), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	return mappedFile(p), nil
}
