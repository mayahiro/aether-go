//go:build !aether_buffered

package storage

import (
	"os"
	"runtime/debug"
	"syscall"
	"unsafe"
)

// The writer has a separate mapping. Readers only borrow immutable committed log bytes.
type writeMapping struct {
	data                 []byte
	dirtyStart, dirtyEnd int
}

func (m *writeMapping) closeMapped() error {
	if m.data == nil {
		return nil
	}
	err := syscall.Munmap(m.data)
	if err == nil {
		*m = writeMapping{}
	}
	return err
}

func (f *osFile) Truncate(n int64) error {
	if err := f.closeMapped(); err != nil {
		return err
	}
	return f.File.Truncate(n)
}

func (f *osFile) WriteAt(p []byte, offset int64) (int, error) {
	if len(p) == 0 || len(p) > 65536 || offset < 0 {
		return f.File.WriteAt(p, offset)
	}
	end := offset + int64(len(p))
	if end < offset {
		return 0, syscall.EINVAL
	}
	if f.data == nil {
		size, err := f.Size()
		if err != nil {
			return 0, err
		}
		if end > size || int64(int(size)) != size {
			return f.File.WriteAt(p, offset)
		}
		f.data, err = syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		if err != nil {
			return 0, err
		}
	}
	if end > int64(len(f.data)) {
		return f.File.WriteAt(p, offset)
	}
	if f.dirtyEnd == 0 || int(offset) < f.dirtyStart {
		f.dirtyStart = int(offset)
	}
	f.dirtyEnd = max(f.dirtyEnd, int(end))
	return mappedCopy(f.data[offset:end], p)
}

func mappedCopy(dst, src []byte) (n int, err error) {
	previous := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(previous)
	defer func() {
		if fault := recover(); fault != nil {
			if _, ok := fault.(interface{ Addr() uintptr }); !ok {
				panic(fault)
			}
			err = syscall.EIO
		}
	}()
	return copy(dst, src), nil
}

func (m *writeMapping) flushMapped() error {
	if m.dirtyEnd == 0 {
		return nil
	}
	start := m.dirtyStart &^ (os.Getpagesize() - 1)
	for {
		_, _, err := syscall.Syscall(syscall.SYS_MSYNC, uintptr(unsafe.Pointer(&m.data[start])), uintptr(m.dirtyEnd-start), syscall.MS_SYNC)
		if err == syscall.EINTR {
			continue
		}
		if err != 0 {
			return os.NewSyscallError("msync", err)
		}
		break
	}
	m.dirtyStart, m.dirtyEnd = 0, 0
	return nil
}
