package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// SnapshotFS creates a separate file for publication from a pinned source.
type SnapshotFS interface {
	BeginSnapshot(source File, path string) (SnapshotWork, error)
}

type SnapshotWork interface {
	Candidate() File
	Publish(context.Context) error
	Cleanup() error
}

func databasePaths(path string) ([2]string, error) {
	if !filepath.IsAbs(path) {
		cwd, err := os.Getwd()
		if err != nil {
			return [2]string{}, err
		}
		path = cwd + string(filepath.Separator) + path
	}
	resolved, err := filepath.EvalSymlinks(path)
	return [2]string{path, resolved}, err
}

type snapshotWork struct {
	root              *os.Root
	source, candidate *osFile
	dir, target, temp string
	targetLock        *os.File
	targetInfo        os.FileInfo
	ownIndex          bool
	chunkIndex        bool
}

func (w *snapshotWork) checkTarget() error {
	out, err := w.root.Lstat(w.target)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return w.validateTarget(out)
}

func (w *snapshotWork) validateTarget(out os.FileInfo) error {
	if out != nil && (!out.Mode().IsRegular() || os.SameFile(out, w.source.info) || w.candidate != nil && os.SameFile(out, w.candidate.info)) {
		return os.ErrInvalid
	}
	parent, err := w.root.Stat(".")
	if err != nil {
		return err
	}
	visibleParent, err := os.Stat(w.dir)
	if err != nil {
		return err
	}
	if !os.SameFile(visibleParent, parent) {
		return os.ErrInvalid
	}
	folded := false
	var stem os.FileInfo
	if out == nil {
		folded, stem, err = w.missingTarget()
		if err != nil {
			return err
		}
	}
	if w.chunkIndex && !w.ownIndex {
		stemPath := w.dir + string(filepath.Separator) + strings.TrimSuffix(w.target, ".cidx")
		for _, suffix := range []string{"", ".derived", ".lock"} {
			if err := w.checkProtected(parent, out, stemPath+suffix, folded); err != nil {
				return err
			}
		}
	}
	for _, path := range w.source.sourcePaths {
		if stem != nil {
			st, err := os.Lstat(path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if os.SameFile(st, stem) {
				return os.ErrInvalid
			}
		}
		for _, suffix := range []string{"", ".derived", ".lock", ".cidx"} {
			if w.ownIndex && suffix == ".cidx" {
				continue
			}
			if err := w.checkProtected(parent, out, path+suffix, folded); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *snapshotWork) unlockTarget() error {
	f := w.targetLock
	w.targetLock, w.targetInfo = nil, nil
	if f != nil {
		return f.Close()
	}
	return nil
}

func (w *snapshotWork) lockTarget() error {
	if err := w.unlockTarget(); err != nil {
		return err
	}
	out, err := w.root.Lstat(w.target)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := w.validateTarget(out); err != nil || out == nil {
		return err
	}
	f, err := w.root.OpenFile(w.target, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err == nil && (!info.Mode().IsRegular() || !os.SameFile(out, info)) {
		err = os.ErrInvalid
	}
	if err == nil {
		err = lockFile(f)
	}
	if err != nil {
		return errors.Join(err, f.Close())
	}
	w.targetLock, w.targetInfo = f, info
	return nil
}

func (w *snapshotWork) missingTarget() (folded bool, stem os.FileInfo, err error) {
	if w.candidate != nil {
		st, err := w.root.Lstat(strings.ToUpper(w.temp))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, nil, err
		}
		folded = os.SameFile(st, w.candidate.info)
	}
	ext := filepath.Ext(w.target)
	if folded {
		ext = strings.ToLower(ext)
	}
	if (ext != ".derived" && ext != ".lock" && (ext != ".cidx" || w.ownIndex)) || len(w.target) == len(ext) {
		return folded, nil, nil
	}
	stem, err = w.root.Lstat(w.target[:len(w.target)-len(ext)])
	if errors.Is(err, os.ErrNotExist) {
		return folded, nil, nil
	}
	return folded, stem, err
}

func (w *snapshotWork) checkProtected(parent, out os.FileInfo, path string, folded bool) error {
	for range 40 {
		dir, name := filepath.Split(path)
		if name == w.target || (folded && strings.EqualFold(name, w.target)) {
			st, err := os.Stat(dir)
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if os.SameFile(st, parent) {
				return os.ErrInvalid
			}
		}
		st, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if out != nil && os.SameFile(st, out) {
			return os.ErrInvalid
		}
		if st.Mode()&os.ModeSymlink == 0 {
			return nil
		}
		path, err = os.Readlink(path)
		if err != nil {
			return err
		}
		if !filepath.IsAbs(path) {
			path = dir + path
		}
	}
	return os.ErrInvalid
}

func (OSFS) BeginSnapshot(source File, path string) (_ SnapshotWork, err error) {
	work, err := beginOutput(source, path, ".aether-snapshot-", false)
	if err != nil {
		return nil, err
	}
	return work, nil
}

func beginOutput(source File, path, prefix string, ownIndex bool) (_ *snapshotWork, err error) {
	s, ok := source.(*osFile)
	if !ok {
		return nil, ErrCompactUnsupported
	}
	dir, target := filepath.Split(path)
	if target == "" || target == "." || target == ".." {
		return nil, os.ErrInvalid
	}
	if dir == "" {
		dir = "."
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	w := &snapshotWork{source: s, root: root, dir: dir, target: target, ownIndex: ownIndex}
	defer func() {
		if err != nil {
			err = errors.Join(err, w.unlockTarget(), root.Close())
		}
	}()
	if !ownIndex {
		if err := w.lockTarget(); err != nil {
			return nil, err
		}
	}
	for w.temp == "" || w.temp == target {
		w.temp = prefix + rand.Text()
	}
	f, err := root.OpenFile(w.temp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil {
		err = f.Chmod(0600)
	}
	if err == nil {
		w.candidate = &osFile{File: f, info: st}
		if !ownIndex {
			err = w.checkTarget()
		}
	}
	if err != nil {
		return nil, errors.Join(err, f.Close(), root.Remove(w.temp))
	}
	return w, nil
}

func (w *snapshotWork) Candidate() File { return w.candidate }

func (w *snapshotWork) Publish(ctx context.Context) error {
	return w.publish(ctx, ErrCompactUnknown)
}

func (w *snapshotWork) publish(ctx context.Context, syncFailure error) error {
	for range 8 {
		if err := w.checkPublication(ctx); err != nil {
			return err
		}
		if !w.ownIndex && w.targetLock == nil {
			err := w.root.Link(w.temp, w.target)
			if err == nil {
				if err := w.root.Remove(w.temp); err != nil {
					return errors.Join(syncFailure, err)
				}
				return w.syncOutput(syncFailure)
			}
			if !errors.Is(err, os.ErrExist) {
				return err
			}
		} else {
			cur, err := w.root.Lstat(w.target)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if w.ownIndex || os.SameFile(cur, w.targetInfo) {
				if err := w.root.Rename(w.temp, w.target); err != nil {
					return err
				}
				return w.syncOutput(syncFailure)
			}
		}
		if err := w.lockTarget(); err != nil {
			return err
		}
		if w.chunkIndex {
			if _, err := (&indexWork{snapshotWork: w}).checkIndex(); err != nil {
				return err
			}
		}
	}
	return ErrAlreadyOpen
}

func (w *snapshotWork) checkPublication(ctx context.Context) error {
	if err := w.checkTarget(); err != nil {
		return err
	}
	st, err := w.root.Lstat(w.temp)
	if err != nil {
		return err
	}
	if !os.SameFile(st, w.candidate.info) {
		return os.ErrInvalid
	}
	return ctx.Err()
}

func (w *snapshotWork) syncOutput(syncFailure error) error {
	w.temp = ""
	dir, err := w.root.Open(".")
	if err == nil {
		err = errors.Join(dir.Sync(), dir.Close())
	}
	if err != nil {
		return errors.Join(syncFailure, err)
	}
	return nil
}

func (w *snapshotWork) Cleanup() error {
	var err error
	if w.temp != "" {
		var st os.FileInfo
		st, err = w.root.Lstat(w.temp)
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		if st != nil && os.SameFile(st, w.candidate.info) {
			err = w.root.Remove(w.temp)
		}
	}
	return errors.Join(err, w.unlockTarget(), w.root.Close())
}
