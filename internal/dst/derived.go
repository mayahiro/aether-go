package dst

import (
	"os"
	"path/filepath"

	"github.com/mayahiro/aether-go/internal/storage"
)

func (fs *FS) CreateExclusive(name string) (storage.File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.files[name] != nil {
		return nil, os.ErrExist
	}
	h := &file{fs: fs, name: name, node: &inode{}}
	h.node.owner = h
	fs.files[name] = h.node
	return h, nil
}
func (fs *FS) OpenExistingOwned(name string) (storage.File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n := fs.files[name]
	if n == nil {
		return nil, os.ErrNotExist
	}
	if n.symlink != "" {
		return nil, os.ErrInvalid
	}
	if n.owner != nil {
		return nil, storage.ErrAlreadyOpen
	}
	h := &file{fs: fs, name: name, node: n}
	n.owner = h
	return h, nil
}
func (fs *FS) InspectOwned(f storage.File) (storage.DerivedIdentity, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	h, ok := f.(*file)
	if !ok || fs.files[h.name] != h.node || h.node.owner != h {
		return storage.DerivedIdentity{}, os.ErrInvalid
	}
	if h.node.id == 0 {
		fs.serial++
		h.node.id = fs.serial
	}
	dir := filepath.Dir(h.name)
	if fs.directories == nil {
		fs.directories = map[string]uint64{}
	}
	if fs.directories[dir] == 0 {
		fs.serial++
		fs.directories[dir] = fs.serial
	}
	var links uint64
	for _, node := range fs.files {
		if node == h.node {
			links++
		}
	}
	return storage.DerivedIdentity{File: storage.FileIdentity{Number: h.node.id}, Parent: storage.FileIdentity{Number: fs.directories[dir]}, Name: filepath.Base(h.name), Links: links}, nil
}
