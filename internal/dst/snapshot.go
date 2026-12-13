package dst

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/mayahiro/aether-go/internal/storage"
)

type snapshotWork struct {
	source, candidate *file
	target            string
	ownIndex          bool
}

func (w *snapshotWork) checkTarget() error {
	fs := w.source.fs
	for name := range fs.files {
		if strings.HasPrefix(name, w.target+string(filepath.Separator)) {
			return os.ErrInvalid
		}
	}
	out := fs.files[w.target]
	if out != nil && (out == w.source.node || out.symlink != "") {
		return os.ErrInvalid
	}
	for _, source := range []string{w.source.openedAs, w.source.name} {
		if source == "" {
			continue
		}
		for _, suffix := range []string{"", ".derived", ".lock", ".cidx"} {
			if w.ownIndex && suffix == ".cidx" {
				continue
			}
			path := source + suffix
			for hops := 0; ; hops++ {
				if hops == 40 || w.target == filepath.Clean(path) {
					return os.ErrInvalid
				}
				n := fs.files[path]
				if n == nil {
					break
				}
				if n == out {
					return os.ErrInvalid
				}
				if n.symlink == "" {
					break
				}
				path = n.symlink
			}
		}
	}
	if !w.ownIndex && out != nil && out.owner != nil {
		return storage.ErrAlreadyOpen
	}
	return nil
}

func (fs *FS) BeginSnapshot(f storage.File, path string) (storage.SnapshotWork, error) {
	work, err := fs.beginOutput(f, path, ".aether-snapshot-", false)
	if err != nil {
		return nil, err
	}
	return work, nil
}

func (fs *FS) beginOutput(f storage.File, path, prefix string, ownIndex bool) (*snapshotWork, error) {
	_, name := filepath.Split(path)
	if name == "" || name == "." || name == ".." {
		return nil, os.ErrInvalid
	}
	source, ok := f.(*file)
	if !ok || source.fs != fs {
		return nil, storage.ErrCompactUnsupported
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	w := &snapshotWork{source: source, target: filepath.Clean(path), ownIndex: ownIndex}
	if !ownIndex {
		if err := w.checkTarget(); err != nil {
			return nil, err
		}
	}
	for {
		fs.serial++
		temp := filepath.Join(filepath.Dir(path), fmt.Sprintf("%s%d", prefix, fs.serial))
		if fs.files[temp] != nil || temp == w.target {
			continue
		}
		n := &inode{named: true}
		w.candidate = &file{fs: fs, name: temp, node: n, snapshot: prefix == ".aether-snapshot-", chunkIndex: prefix == ".aether-cidx-"}
		n.owner = w.candidate
		fs.files[temp] = n
		return w, nil
	}
}

func (w *snapshotWork) Candidate() storage.File { return w.candidate }

func (w *snapshotWork) Publish(ctx context.Context) error {
	fs := w.source.fs
	if err := w.source.fire("snapshot-before-rename"); err != nil {
		return err
	}
	fs.mu.Lock()
	err := w.checkTarget()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && fs.files[w.candidate.name] != w.candidate.node {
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
	if err := w.source.fire("snapshot-before-directory-sync"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	fs.mu.Lock()
	fs.stable[w.target] = fs.files[w.target]
	fs.mu.Unlock()
	return nil
}

func (w *snapshotWork) Cleanup() error {
	fs := w.source.fs
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.files[w.candidate.name] == w.candidate.node {
		delete(fs.files, w.candidate.name)
	}
	return nil
}
