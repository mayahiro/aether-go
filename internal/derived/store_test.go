package derived

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestOwnershipAndRecovery(t *testing.T) {
	fs := storage.OSFS{}
	root := t.TempDir()
	path := filepath.Join(root, "data")
	main, e := fs.OpenOwned(path)
	if e != nil {
		t.Fatal(e)
	}
	defer main.Close()
	s := Open(fs, path, main)
	if s == nil {
		t.Fatal("create")
	}
	k := Key{1}
	s.Put(k, Key{9}, []byte("first"))
	s.Put(k, Key{9}, []byte("second"))
	newest := int(s.h.generation % 2)
	s.Close()
	side := path + ".derived"
	valid, e := os.ReadFile(side)
	if e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"empty", "other", "future", "both", "foreign", "locked", "symlink", "hardlink", "one", "torn block"} {
		t.Run(name, func(t *testing.T) {
			raw := bytes.Clone(valid)
			check := side
			switch name {
			case "empty":
				raw = nil
			case "other":
				raw = []byte("owned by another application")
			case "future":
				le.PutUint32(raw[8:], 2)
			case "both":
				raw[0] ^= 1
				raw[block] ^= 1
			case "foreign":
				for i := range 2 {
					h, _ := decode(raw[i*block:(i+1)*block], int64(len(raw)))
					h.owner.File.Number++
					h.owner.Name = "different"
					copy(raw[i*block:], encode(h))
				}
			case "one":
				raw[newest*block] ^= 1
			case "torn block":
				h, _ := decode(raw[newest*block:(newest+1)*block], int64(len(raw)))
				raw[h.root] ^= 42
			}
			if e := os.WriteFile(side, raw, 0600); e != nil {
				t.Fatal(e)
			}
			switch name {
			case "locked":
				f, e := fs.OpenExistingOwned(side)
				if e != nil {
					t.Fatal(e)
				}
				defer f.Close()
			case "symlink", "hardlink":
				other := filepath.Join(root, name)
				if e := os.Rename(side, other); e != nil {
					t.Fatal(e)
				}
				link := os.Link
				if name == "symlink" {
					link = os.Symlink
				}
				if e := link(other, side); e != nil {
					t.Fatal(e)
				}
				check = other
				defer func() {
					if e := os.Remove(side); e != nil {
						t.Error(e)
					}
				}()
			}
			got := Open(fs, path, main)
			if name == "one" || name == "torn block" {
				if got == nil || string(got.Get(k)) != "first" {
					t.Fatal("previous publication lost")
				}
				got.Close()
				return
			}
			if got != nil {
				got.Close()
				t.Fatal("adopted unowned sidecar")
			}
			if e := RemoveExisting(fs, path, main); e == nil {
				t.Fatal("clean accepted unowned sidecar")
			}
			after, e := os.ReadFile(check)
			if e != nil || !bytes.Equal(raw, after) {
				t.Fatal("changed unowned bytes", e)
			}
		})
	}
}

type unopenableFS struct {
	storage.OSFS
	openErr, ownerErr error
}

func (fs unopenableFS) OpenExistingOwned(string) (storage.File, error) { return nil, fs.openErr }

func (fs unopenableFS) InspectOwned(f storage.File) (storage.DerivedIdentity, error) {
	if fs.ownerErr != nil {
		return storage.DerivedIdentity{}, fs.ownerErr
	}
	return fs.OSFS.InspectOwned(f)
}

func TestRemoveExisting(t *testing.T) {
	fs := storage.OSFS{}
	path := filepath.Join(t.TempDir(), "db")
	main, err := fs.OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	defer main.Close()
	if err := RemoveExisting(nil, path, main); err == nil {
		t.Fatal("accepted unsupported filesystem")
	}
	if err := RemoveExisting(unopenableFS{openErr: os.ErrPermission}, path, main); !errors.Is(err, os.ErrPermission) {
		t.Fatal("sidecar access", err)
	}
	s := Open(fs, path, main)
	if s == nil {
		t.Fatal("create")
	}
	s.Close()
	for range 2 {
		if err := RemoveExisting(fs, path, main); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(path + ".derived"); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("expected absent sidecar", err)
		}
	}
	if err := RemoveExisting(unopenableFS{openErr: os.ErrNotExist, ownerErr: os.ErrNotExist}, path, main); err == nil {
		t.Fatal("accepted missing database")
	}
	t.Run("unlinked while open", func(t *testing.T) {
		s := Open(fs, path, main)
		if s == nil {
			t.Fatal("create")
		}
		defer s.Close()
		if err := os.Remove(path + ".derived"); err != nil {
			t.Skipf("cannot unlink an open file: %v", err)
		}
		if _, err := os.Lstat(path + ".derived"); !errors.Is(err, os.ErrNotExist) {
			t.Skipf("absence is not observable while open: %v", err)
		}
		if err := s.Remove(main); err != nil {
			t.Fatal(err)
		}
	})
}
func TestRebindMoveAndCollect(t *testing.T) {
	fs := storage.OSFS{}
	dir := t.TempDir()
	path := filepath.Join(dir, "main")
	f, e := fs.OpenOwned(path)
	if e != nil {
		t.Fatal(e)
	}
	s := Open(fs, path, f)
	s.Put(Key{1}, Key{2}, []byte("live"))
	s.Put(Key{3}, Key{4}, []byte("garbage"))
	old := s.h.owner.File
	w, e := fs.BeginCompact(f)
	if e != nil {
		t.Fatal(e)
	}
	next := w.Candidate()
	if e = w.Replace(); e != nil {
		t.Fatal(e)
	}
	s.Rebind(next)
	if old == s.h.owner.File {
		t.Fatal("stale file identity")
	}
	w.Cleanup()
	f.Close()
	s.Collect(func(k Key) bool { return k == (Key{2}) })
	if string(s.Get(Key{1})) != "live" || s.Has(Key{3}) {
		t.Fatal("collect")
	}
	s.Close()
	next.Close()
	moved := filepath.Join(dir, "renamed")
	if e = os.Rename(path, moved); e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(path+".derived", moved+".derived"); e != nil {
		t.Fatal(e)
	}
	f, e = fs.OpenOwned(moved)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	s = Open(fs, moved, f)
	if s == nil || string(s.Get(Key{1})) != "live" {
		t.Fatal("move")
	}
	s.Close()
}
func TestFaultedPublication(t *testing.T) {
	key := Key{1}
	for _, point := range []string{"derived-before-log", "derived-mid-log", "derived-after-log", "derived-before-sync", "derived-after-sync", "derived-before-super", "derived-mid-super", "derived-after-super"} {
		for occurrence := 1; occurrence <= 2; occurrence++ {
			for mode := dst.Drop; mode <= dst.Full; mode++ {
				fs := dst.New(4)
				f, _ := fs.OpenOwned("data")
				f.Sync()
				s := Open(fs, "data", f)
				s.Put(key, Key{}, []byte("old"))
				injected := errors.New("interrupted")
				n := 0
				fs.Hook = func(p string) error {
					if p == point {
						n++
						if n == occurrence {
							return injected
						}
					}
					return nil
				}
				s.Put(key, Key{}, []byte("new"))
				fs.Hook = nil
				s.Close()
				f.Close()
				fs.Crash(mode)
				f, e := fs.OpenOwned("data")
				if e != nil {
					t.Fatal(e)
				}
				s = Open(fs, "data", f)
				if s == nil {
					t.Fatal(point, mode)
				}
				got := string(s.Get(key))
				if got != "new" && got != "old" {
					t.Fatal(point, mode, got)
				}
				if n < occurrence && got != "new" {
					t.Fatal("successful publication lost")
				}
				s.Close()
				f.Close()
			}
		}
	}
}
