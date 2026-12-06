package dst

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/mayahiro/aether-go/internal/storage"
)

type workRecord struct {
	dir, target string
	old, next   *inode
	directory   *inode
}

type work struct {
	fs     *FS
	epoch  uint64
	record *workRecord
	handle *file
}

func (fs *FS) RecoverCompact(f storage.File) error {
	owner := f.(*file)
	fs.mu.Lock()
	var pending []*workRecord
	for name, n := range fs.files {
		r := n.record
		if r != nil && name == r.dir+".owner" && owner.name == r.target && (owner.node == r.old || owner.node == r.next) {
			pending = append(pending, r)
		}
	}
	epoch := fs.epoch
	fs.mu.Unlock()
	for _, r := range pending {
		w := work{fs: fs, epoch: epoch, record: r}
		if err := w.Cleanup(); err != nil {
			return err
		}
	}
	return nil
}

func (fs *FS) BeginCompact(f storage.File) (storage.CompactWork, error) {
	if err := fs.RecoverCompact(f); err != nil {
		return nil, err
	}
	owner := f.(*file)
	fs.mu.Lock()
	fs.serial++
	dir := fmt.Sprintf("%s.work-%d", owner.name, fs.serial)
	r := &workRecord{dir: dir, target: owner.name, old: owner.node, next: &inode{named: true, workDir: dir}, directory: &inode{named: true}}
	n := &inode{named: true, record: r}
	path := dir + "/candidate"
	h := &file{fs: fs, node: r.next, name: path, candidate: true, openedAs: owner.openedAs}
	r.next.owner = h
	fs.files[path], fs.files[dir+".owner"], fs.files[dir] = r.next, n, r.directory
	w := &work{fs: fs, epoch: fs.epoch, record: r, handle: h}
	fs.mu.Unlock()
	if err := owner.fire("work-before-record-sync"); err != nil {
		w.Cleanup()
		return nil, err
	}
	fs.mu.Lock()
	fs.stable[path], fs.stable[dir+".owner"], fs.stable[dir] = r.next, n, r.directory
	fs.mu.Unlock()
	if err := owner.fire("work-after-record-sync"); err != nil {
		w.Cleanup()
		return nil, err
	}
	return w, nil
}

func (w *work) Candidate() storage.File { return w.handle }

func (w *work) Replace() error {
	fs, r := w.fs, w.record
	f := r.old.owner
	if err := f.fire("replace-before-rename"); err != nil {
		return err
	}
	fs.mu.Lock()
	if fs.files[r.target] != r.old || fs.files[r.dir+"/candidate"] != r.next {
		fs.mu.Unlock()
		return errors.New("replacement identity changed")
	}
	fs.files[r.target] = r.next
	delete(fs.files, r.dir+"/candidate")
	fs.mu.Unlock()
	if err := f.fire("replace-after-rename"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	if err := f.fire("replace-before-target-sync"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	fs.mu.Lock()
	fs.stable[r.target] = r.next
	fs.mu.Unlock()
	if err := f.fire("replace-after-target-sync"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	if err := f.fire("replace-before-work-sync"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	fs.mu.Lock()
	delete(fs.stable, r.dir+"/candidate")
	w.handle.name = r.target
	w.handle.candidate = false
	fs.mu.Unlock()
	if err := f.fire("replace-after-work-sync"); err != nil {
		return errors.Join(storage.ErrCompactUnknown, err)
	}
	return nil
}

func (w *work) Cleanup() error {
	fs, r := w.fs, w.record
	candidate, record := r.dir+"/candidate", r.dir+".owner"
	fs.mu.Lock()
	current := fs.files[record]
	owned := fs.epoch == w.epoch && current != nil && current.record == r && (fs.files[r.dir] == nil || fs.files[r.dir] == r.directory) && (fs.files[candidate] == nil || fs.files[candidate] == r.next)
	fs.mu.Unlock()
	if !owned {
		return nil
	}
	probe := file{fs: fs}
	if err := probe.fire("work-before-cleanup"); err != nil {
		return err
	}
	fs.mu.Lock()
	delete(fs.files, candidate)
	fs.mu.Unlock()
	if err := probe.fire("work-after-unlink"); err != nil {
		return err
	}
	fs.mu.Lock()
	delete(fs.stable, candidate)
	delete(fs.files, r.dir)
	fs.mu.Unlock()
	if err := probe.fire("work-after-rmdir"); err != nil {
		return err
	}
	fs.mu.Lock()
	delete(fs.stable, r.dir)
	fs.stable[r.target] = fs.files[r.target]
	fs.mu.Unlock()
	if err := probe.fire("work-after-parent-sync"); err != nil {
		return err
	}
	fs.mu.Lock()
	delete(fs.files, record)
	fs.mu.Unlock()
	if err := probe.fire("work-after-record-remove"); err != nil {
		return err
	}
	fs.mu.Lock()
	delete(fs.stable, record)
	fs.mu.Unlock()
	return nil
}

// Names returns the visible namespace in stable order.
func (fs *FS) Names() []string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return slices.Sorted(maps.Keys(fs.files))
}
