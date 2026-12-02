package storage

import (
	"os"
	"path/filepath"
)

type FileIdentity = fileID

type DerivedIdentity struct {
	File, Parent FileIdentity
	Name         string
	Links        uint64
}

type DerivedFS interface {
	CompactFS
	CreateExclusive(path string) (File, error)
	OpenExistingOwned(path string) (File, error)
	InspectOwned(File) (DerivedIdentity, error)
}

func (OSFS) InspectOwned(f File) (DerivedIdentity, error) {
	owners.Lock()
	defer owners.Unlock()
	o, ok := f.(*osFile)
	if !ok {
		return DerivedIdentity{}, os.ErrInvalid
	}
	st, err := os.Lstat(o.path)
	if err != nil {
		return DerivedIdentity{}, err
	}
	if !st.Mode().IsRegular() || !os.SameFile(st, o.info) {
		return DerivedIdentity{}, os.ErrInvalid
	}
	id, err := identity(o.path, st)
	if err != nil {
		return DerivedIdentity{}, err
	}
	parent, err := pathID(filepath.Dir(o.path))
	if err != nil {
		return DerivedIdentity{}, err
	}
	n, err := linkCount(o.File)
	return DerivedIdentity{id, parent, filepath.Base(o.path), n}, err
}

func (OSFS) CreateExclusive(path string) (File, error)   { return ownDerived(path, true) }
func (OSFS) OpenExistingOwned(path string) (File, error) { return ownDerived(path, false) }

func ownDerived(path string, create bool) (File, error) {
	owners.Lock()
	defer owners.Unlock()
	f, err := openDerived(path, create)
	if err != nil {
		return nil, err
	}
	fail := func(e error) (File, error) { f.Close(); return nil, e }
	st, err := os.Lstat(path)
	if err != nil {
		return fail(err)
	}
	real, err := f.Stat()
	if err != nil {
		return fail(err)
	}
	if !st.Mode().IsRegular() || !os.SameFile(real, st) {
		return fail(os.ErrInvalid)
	}
	links, err := linkCount(f)
	if err != nil {
		return fail(err)
	}
	if links != 1 {
		return fail(os.ErrInvalid)
	}
	owned, err := registerFile(path, f)
	if err == nil {
		owned.(*osFile).derived = true
	}
	return owned, err
}

func (OSFS) RemoveDerived(file File) error {
	owners.Lock()
	defer owners.Unlock()
	f, ok := file.(*osFile)
	if !ok || !f.derived {
		return os.ErrInvalid
	}
	if err := checkTarget(f, f.path); err != nil {
		return err
	}
	if err := os.Remove(f.path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(f.path))
}
