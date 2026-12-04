//go:build unix

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestRecoverIdentifiedWork(t *testing.T) {
	for _, replace := range []bool{false, true} {
		parent := t.TempDir()
		path := filepath.Join(parent, "db")
		fs := OSFS{}
		old, err := fs.OpenOwned(path)
		if err != nil {
			t.Fatal(err)
		}
		work, err := fs.BeginCompact(old)
		if err != nil {
			t.Fatal(err)
		}
		w := work.(*workspace)
		candidate := filepath.Join(w.dir, "candidate")
		for _, name := range []string{candidate, path} {
			if _, err = fs.OpenOwned(name); !errors.Is(err, ErrAlreadyOpen) {
				t.Fatal(name, err)
			}
		}
		if replace {
			if err = w.Replace(); err != nil {
				t.Fatal(err)
			}
			if _, err = fs.OpenOwned(path); !errors.Is(err, ErrAlreadyOpen) {
				t.Fatal(err)
			}
		}
		if err = w.next.Close(); err != nil {
			t.Fatal(err)
		}
		if err = old.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := fs.OpenOwned(path)
		if err != nil {
			t.Fatal(err)
		}
		if err = fs.RecoverCompact(reopened); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(w.dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("workspace survived", err)
		}
		reopened.Close()
	}
}

func TestForeignWorkspaceEntriesSurvive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	fs := OSFS{}
	old, err := fs.OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	work, err := fs.BeginCompact(old)
	if err != nil {
		t.Fatal(err)
	}
	w := work.(*workspace)
	name := filepath.Join(w.dir, "candidate")
	if err = os.Rename(name, name+"-saved"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(name, []byte("third party"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = w.Replace(); err == nil {
		t.Fatal("accepted substituted candidate")
	}
	if err = w.next.Close(); err != nil {
		t.Fatal(err)
	}
	if err = w.Cleanup(); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(filepath.Dir(path), workPrefix(path)+"unrelated")
	if err = os.Mkdir(foreign, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(foreign+".owner", []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = fs.RecoverCompact(old); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(name); err != nil || string(data) != "third party" {
		t.Fatal("removed foreign candidate", err)
	}
	if data, err := os.ReadFile(foreign + ".owner"); err != nil || string(data) != "unrelated" {
		t.Fatal("removed unowned directory", err)
	}
}

func TestRecoverAfterWorkspaceDirectoryRemoval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	fs := OSFS{}
	f, err := fs.OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	wk, err := fs.BeginCompact(f)
	if err != nil {
		t.Fatal(err)
	}
	w := wk.(*workspace)
	if err = w.Replace(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(w.dir); err != nil {
		t.Fatal(err)
	}
	if err = w.next.Close(); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = fs.OpenOwned(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = fs.RecoverCompact(f); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(w.dir + ".owner"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestWorkspaceIgnoresNonregularOwner(t *testing.T) {
	target := filepath.Join(t.TempDir(), "db")
	fs := OSFS{}
	main, err := fs.OpenOwned(target)
	if err != nil {
		t.Fatal(err)
	}
	defer main.Close()
	work, err := fs.BeginCompact(main)
	if err != nil {
		t.Fatal(err)
	}
	w := work.(*workspace)
	defer w.next.Close()
	dir := w.dir
	owner := dir + ".owner"
	saved := owner + ".saved"
	if err := os.Rename(owner, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(saved, owner); err != nil {
		t.Fatal(err)
	}
	if w, err := loadWorkspace(dir, target); w != nil || err != nil {
		t.Fatal(w, err)
	}
	if err := os.Remove(owner); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(owner, 0600); err != nil {
		t.Fatal(err)
	}
	if w, err := loadWorkspace(dir, target); w != nil || err != nil {
		t.Fatal(w, err)
	}
	if w, err := loadWorkspace(filepath.Join(target, "work"), target); w != nil || !errors.Is(err, syscall.ENOTDIR) {
		t.Fatal("owner open error", w, err)
	}
}
