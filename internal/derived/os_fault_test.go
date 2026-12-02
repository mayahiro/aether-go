package derived

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mayahiro/aether-go/internal/storage"
)

type faultFile struct {
	storage.File
	failAt, step int
}

func (f *faultFile) fault() bool { f.step++; return f.step == f.failAt }
func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if f.fault() {
		n, e := f.File.WriteAt(p[:len(p)/2], off)
		if e != nil {
			return n, e
		}
		return n, errors.New("interrupted write")
	}
	return f.File.WriteAt(p, off)
}
func (f *faultFile) Sync() error {
	if f.fault() {
		return errors.New("interrupted sync")
	}
	return f.File.Sync()
}

type faultFS struct {
	storage.OSFS
	handle *faultFile
}

func (fs *faultFS) CreateExclusive(path string) (storage.File, error) {
	f, e := fs.OSFS.CreateExclusive(path)
	if e != nil {
		return nil, e
	}
	fs.handle = &faultFile{File: f}
	return fs.handle, nil
}
func (fs *faultFS) InspectOwned(f storage.File) (storage.DerivedIdentity, error) {
	if h, ok := f.(*faultFile); ok {
		f = h.File
	}
	return fs.OSFS.InspectOwned(f)
}
func TestOwnedOSWriteInterruptions(t *testing.T) {
	for step := 1; step <= 6; step++ {
		path := filepath.Join(t.TempDir(), "main")
		fs := new(faultFS)
		f, e := fs.OpenOwned(path)
		if e != nil {
			t.Fatal(e)
		}
		s := Open(fs, path, f)
		k := Key{1}
		s.Put(k, Key{2}, []byte("old"))
		fs.handle.step = 0
		fs.handle.failAt = step
		s.Put(k, Key{2}, []byte("replacement"))
		s.Close()
		s = Open(storage.OSFS{}, path, f)
		if s == nil {
			t.Fatal(step)
		}
		raw := s.Get(k)
		if !bytes.Equal(raw, []byte("old")) && !bytes.Equal(raw, []byte("replacement")) {
			t.Fatal(step, raw)
		}
		s.Close()
		f.Close()
	}
}
