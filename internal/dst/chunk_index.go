package dst

import (
	"context"
	"os"
	"strings"

	"github.com/mayahiro/aether-go/internal/storage"
)

func (fs *FS) OpenChunkIndex(source storage.File) (storage.File, error) {
	o, ok := source.(*file)
	if !ok || o.fs != fs {
		return nil, storage.ErrChunkIndexUnsupported
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	path := o.name + ".cidx"
	n := fs.files[path]
	if n == nil {
		return nil, os.ErrNotExist
	}
	if n == o.node || n.symlink != "" {
		return nil, os.ErrInvalid
	}
	return &file{fs: fs, name: path, node: n, chunkIndex: true}, nil
}

type chunkIndexWork struct{ *snapshotWork }

func (w chunkIndexWork) checkIndex() (bool, error) {
	if err := w.checkTarget(); err != nil {
		return false, err
	}
	fs := w.source.fs
	n := fs.files[w.target]
	stem := strings.TrimSuffix(w.target, ".cidx")
	for _, suffix := range []string{"", ".derived", ".lock"} {
		for path, hops := stem+suffix, 0; ; hops++ {
			other := fs.files[path]
			if path == w.target || other != nil && other == n || hops >= 40 {
				return false, os.ErrInvalid
			}
			if other == nil || other.symlink == "" {
				break
			}
			path = other.symlink
		}
	}
	if n == nil {
		return false, nil
	}
	if len(n.data) < 8 || string(n.data[:8]) != "AETHERIX" {
		return false, os.ErrInvalid
	}
	for path, other := range fs.files {
		if other == n && path != w.target {
			return false, os.ErrInvalid
		}
	}
	return true, nil
}

func (fs *FS) BeginChunkIndex(source storage.File, output string) (storage.ChunkIndexWork, error) {
	o, ok := source.(*file)
	if !ok || o.fs != fs {
		return nil, storage.ErrChunkIndexUnsupported
	}
	own := output == ""
	if own {
		output = o.name
	}
	w, err := fs.beginOutput(o, output+".cidx", ".aether-cidx-", own)
	if err != nil {
		return nil, err
	}
	iw := chunkIndexWork{w}
	if !own {
		fs.mu.Lock()
		_, err = iw.checkIndex()
		fs.mu.Unlock()
		if err != nil {
			iw.Cleanup()
			return nil, err
		}
	}
	return iw, nil
}
func (w chunkIndexWork) Cleanup() error {
	w.candidate.Close()
	return w.snapshotWork.Cleanup()
}
func (w chunkIndexWork) Publish(ctx context.Context, installed storage.File) error {
	fs := w.source.fs
	w.candidate.Close()
	if err := w.source.fire("cidx-before-rename"); err != nil {
		return err
	}
	fs.mu.Lock()
	_, err := w.checkIndex()
	if err == nil {
		err = ctx.Err()
	}
	o, ok := installed.(*file)
	if err == nil && (!ok || fs.files[strings.TrimSuffix(w.target, ".cidx")] != o.node || fs.files[w.candidate.name] != w.candidate.node) {
		err = os.ErrInvalid
	}
	if err == nil {
		fs.files[w.target] = w.candidate.node
		delete(fs.files, w.candidate.name)
	}
	fs.mu.Unlock()
	if err != nil {
		return err
	}
	if err = w.source.fire("cidx-before-directory-sync"); err != nil {
		return err
	}
	fs.mu.Lock()
	fs.stable[w.target] = w.candidate.node
	fs.mu.Unlock()
	return w.source.fire("cidx-after-directory-sync")
}
func (fs *FS) RemoveChunkIndex(source storage.File) (bool, error) {
	o, ok := source.(*file)
	if !ok || o.fs != fs {
		return false, storage.ErrChunkIndexUnsupported
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.files[o.name] != o.node {
		return false, os.ErrInvalid
	}
	w := chunkIndexWork{&snapshotWork{source: o, target: o.name + ".cidx", ownIndex: true}}
	if fs.files[w.target] == nil {
		return false, nil
	}
	ok, err := w.checkIndex()
	if !ok || err != nil {
		return false, err
	}
	delete(fs.files, w.target)
	delete(fs.stable, w.target)
	return true, nil
}
