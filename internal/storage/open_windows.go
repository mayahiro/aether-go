package storage

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

var moveFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("MoveFileExW")

func openFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if !errors.Is(err, os.ErrNotExist) {
		return f, err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".aether-create-*")
	if err != nil {
		return nil, err
	}
	name := temp.Name()
	defer os.Remove(name)
	if err = temp.Close(); err != nil {
		return nil, err
	}
	src, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	dest, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	const moveWriteThrough = 8
	ok, _, moveErr := moveFileEx.Call(uintptr(unsafe.Pointer(src)), uintptr(unsafe.Pointer(dest)), moveWriteThrough)
	if ok == 0 && !errors.Is(moveErr, os.ErrExist) {
		return nil, os.NewSyscallError("MoveFileExW", moveErr)
	}
	return os.OpenFile(path, os.O_RDWR, 0)
}

// Creation publishes the name with MOVEFILE_WRITE_THROUGH.
func syncDirectory(string) error { return nil }
