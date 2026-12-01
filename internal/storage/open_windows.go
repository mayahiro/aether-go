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
	f, err := sharedOpen(path, syscall.OPEN_EXISTING)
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
	return sharedOpen(path, syscall.OPEN_EXISTING)
}

// Creation publishes the name with MOVEFILE_WRITE_THROUGH.
func syncDirectory(string) error { return nil }

func sharedOpen(path string, disposition uint32) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE, nil, disposition, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), path), nil
}
func createCandidate(path string) (*os.File, error) { return sharedOpen(path, syscall.CREATE_NEW) }
func replaceFile(from, to string) error {
	src, err := syscall.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	dst, err := syscall.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	const replaceExistingWriteThrough = 1 | 8
	ok, _, err := moveFileEx.Call(uintptr(unsafe.Pointer(src)), uintptr(unsafe.Pointer(dst)), replaceExistingWriteThrough)
	if ok == 0 {
		return os.NewSyscallError("MoveFileExW", err)
	}
	return nil
}
func identity(path string, _ os.FileInfo) (fileID, error) {
	f, err := os.Open(path)
	if err != nil {
		return fileID{}, err
	}
	defer f.Close()
	var info syscall.ByHandleFileInformation
	err = syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info)
	return fileID{uint64(info.VolumeSerialNumber), uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)}, err
}
func linkCount(f *os.File) (uint64, error) {
	var info syscall.ByHandleFileInformation
	err := syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info)
	return uint64(info.NumberOfLinks), err
}
