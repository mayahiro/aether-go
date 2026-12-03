// Package storage manages ownership, append-only records and recovery.
package storage

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var ErrAlreadyOpen = errors.New("aether: file already open")
var ErrChunkNotFound = errors.New("aether: chunk not found")

// FS acquires exclusive process ownership before inspecting or changing a file.
type FS interface {
	// OpenOwned opens or creates path without truncation. Aliases share ownership.
	OpenOwned(path string) (File, error)
}

// File keeps its ownership until Close. Successful Sync makes data and length durable.
type File interface {
	io.ReaderAt
	io.WriterAt
	// Size returns the current file length in bytes.
	Size() (int64, error)
	// Truncate sets the file length, zero-filling newly exposed bytes.
	Truncate(size int64) error
	// Sync persists writes, length and any pending creation of the directory entry.
	Sync() error
	// MapReadOnly maps length bytes. Previously committed log bytes stay valid until Close.
	MapReadOnly(length int64) (Mapping, error)
	// Close releases the file and its ownership.
	Close() error
}

// Mapping owns a read-only view of a file prefix.
type Mapping interface {
	// Bytes returns the mapped bytes, valid until Close.
	Bytes() []byte
	// Close releases this mapping.
	Close() error
}

type OSFS struct{}

var owners struct {
	sync.Mutex
	files []*osFile
}

type osFile struct {
	derived bool
	*os.File
	info      os.FileInfo
	directory string
	path      string
}

func (OSFS) OpenOwned(path string) (File, error) {
	return openOwned(path, openFile)
}

func (OSFS) OpenExistingDatabase(path string) (File, error) {
	return openOwned(path, openExistingFile)
}

func openOwned(path string, open func(string) (*os.File, error)) (File, error) {
	owners.Lock()
	defer owners.Unlock()
	for attempt := 0; attempt < 8; attempt++ {
		f, err := open(path)
		if err != nil {
			return nil, err
		}
		if err = lockFile(f); err != nil {
			f.Close()
			return nil, err
		}
		same, err := matchesHandle(f, path)
		if err == nil && same {
			return registerFile(path, f)
		}
		f.Close()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return nil, ErrAlreadyOpen
}

func registerFile(path string, f *os.File) (File, error) {
	canonical, err := filepath.EvalSymlinks(path)
	if err == nil {
		canonical, err = filepath.Abs(canonical)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	for _, o := range owners.files {
		if o.path == canonical || os.SameFile(o.info, st) {
			f.Close()
			return nil, ErrAlreadyOpen
		}
	}
	o := &osFile{File: f, info: st, directory: filepath.Dir(canonical), path: canonical}
	owners.files = append(owners.files, o)
	return o, nil
}

func (f *osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (f *osFile) Sync() error {
	if err := f.File.Sync(); err != nil {
		return err
	}
	if f.directory != "" {
		if err := syncDirectory(f.directory); err != nil {
			return err
		}
		f.directory = ""
	}
	return nil
}

func (f *osFile) Close() error {
	owners.Lock()
	defer owners.Unlock()
	for i, o := range owners.files {
		if f == o {
			n := len(owners.files) - 1
			owners.files[i] = owners.files[n]
			owners.files[n] = nil
			owners.files = owners.files[:n]
			break
		}
	}
	return f.File.Close()
}

func WriteAt(f File, p []byte, off int64) error {
	n, err := f.WriteAt(p, off)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}
