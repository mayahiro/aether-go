package storage

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type fileID struct{ Device, Number uint64 }

type workRecord struct {
	Format, ID, Target                             string
	Parent, Directory, Record, Original, Candidate fileID
}

type workspace struct {
	dir, target string
	record      workRecord
	old, next   *osFile
}

func workPrefix(target string) string {
	h := sha256.Sum256([]byte(filepath.Base(target)))
	return fmt.Sprintf(".aether-work-%x-", h[:12])
}

func pathID(path string) (fileID, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return fileID{}, err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return fileID{}, os.ErrInvalid
	}
	return identity(path, st)
}

func (w *workspace) matches(dir, target string) bool {
	r := w.record
	return r.Format == "aether-work-v1" && r.ID == filepath.Base(dir) && r.Target == filepath.Base(target) &&
		strings.HasPrefix(r.ID, workPrefix(target))
}

func loadWorkspace(dir, target string) (*workspace, error) {
	w := &workspace{dir: dir, target: target}
	record := dir + ".owner"
	f, err := os.OpenFile(record, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, noFollowErrno) || errors.Is(err, syscall.ELOOP) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > 4096 {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return nil, err
	}
	if len(data) > 4096 || json.Unmarshal(data, &w.record) != nil || !w.matches(dir, target) {
		return nil, nil
	}
	recordID, err := identity("", st)
	if err != nil {
		return nil, err
	}
	parentID, err := pathID(filepath.Dir(target))
	if err != nil {
		return nil, err
	}
	if parentID != w.record.Parent || recordID != w.record.Record {
		return nil, nil
	}
	dirID, err := pathID(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		if errors.Is(err, os.ErrInvalid) {
			return nil, nil
		}
		return nil, err
	}
	if err == nil && dirID != w.record.Directory {
		return nil, nil
	}
	return w, nil
}

func cleanWorkspace(w *workspace) error {
	path := filepath.Join(w.dir, "candidate")
	id, err := pathID(path)
	switch {
	case err == nil && id == w.record.Candidate:
		if err = os.Remove(path); err != nil {
			return err
		}
	case errors.Is(err, os.ErrNotExist):
	case errors.Is(err, os.ErrInvalid):
		return nil
	case err != nil:
		return err
	default:
		return nil
	}
	entries, err := os.ReadDir(w.dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		if len(entries) != 0 {
			return nil
		}
		if err = syncDirectory(w.dir); err != nil {
			return err
		}
		if err = os.Remove(w.dir); err != nil {
			return err
		}
	}
	if err = syncDirectory(filepath.Dir(w.dir)); err != nil {
		return err
	}
	if err = os.Remove(w.dir + ".owner"); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(w.dir))
}

func (OSFS) RecoverCompact(f File) error {
	o, ok := f.(*osFile)
	if !ok {
		return ErrCompactUnsupported
	}
	id, err := identity(o.path, o.info)
	if err != nil {
		return err
	}
	parent := filepath.Dir(o.path)
	entries, err := os.ReadDir(parent)
	if err != nil {
		return err
	}
	prefix := workPrefix(o.path)
	for _, e := range entries {
		if !e.Type().IsRegular() || !strings.HasPrefix(e.Name(), prefix) || !strings.HasSuffix(e.Name(), ".owner") {
			continue
		}
		w, err := loadWorkspace(filepath.Join(parent, strings.TrimSuffix(e.Name(), ".owner")), o.path)
		if err != nil {
			return err
		}
		if w != nil && (id == w.record.Original || id == w.record.Candidate) {
			if err = w.Cleanup(); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkTarget(o *osFile, path string) error {
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(st, o.info) {
		return os.ErrInvalid
	}
	count, err := linkCount(o.File)
	if err == nil && count != 1 {
		return ErrMultipleHardLinks
	}
	return err
}

func removeCreated(path string, created os.FileInfo) {
	if current, err := os.Lstat(path); err == nil && os.SameFile(current, created) {
		os.Remove(path)
	}
}

func (fs OSFS) BeginCompact(f File) (_ CompactWork, err error) {
	o, ok := f.(*osFile)
	if !ok {
		return nil, ErrCompactUnsupported
	}
	if err = checkTarget(o, o.path); err != nil {
		return nil, err
	}
	if err = fs.RecoverCompact(f); err != nil {
		return nil, err
	}
	owners.Lock()
	defer owners.Unlock()
	parent := filepath.Dir(o.path)
	dir, err := os.MkdirTemp(parent, workPrefix(o.path))
	if err != nil {
		return nil, err
	}
	dirInfo, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			removeCreated(dir, dirInfo)
		}
	}()
	ownerPath := dir + ".owner"
	owner, err := os.OpenFile(ownerPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	recordInfo, err := owner.Stat()
	if err != nil {
		owner.Close()
		return nil, err
	}
	defer func() {
		owner.Close()
		if err != nil {
			removeCreated(ownerPath, recordInfo)
		}
	}()
	path := filepath.Join(dir, "candidate")
	var next *os.File
	if o.derived {
		next, err = openDerived(path, true)
	} else {
		next, err = createCandidate(path)
	}
	if err != nil {
		return nil, err
	}
	st, err := next.Stat()
	if err != nil {
		next.Close()
		return nil, err
	}
	defer func() {
		if err != nil {
			next.Close()
			removeCreated(path, st)
		}
	}()
	if err = lockFile(next); err != nil {
		return nil, err
	}
	mode, err := o.Stat()
	if err != nil {
		return nil, err
	}
	if err = next.Chmod(mode.Mode().Perm()); err != nil {
		return nil, err
	}
	w := &workspace{dir: dir, target: o.path, old: o, next: &osFile{File: next, info: st, path: path, derived: o.derived, sourcePaths: o.sourcePaths}}
	r := workRecord{Format: "aether-work-v1", ID: filepath.Base(dir), Target: filepath.Base(o.path)}
	for _, item := range []struct {
		path string
		id   *fileID
	}{{parent, &r.Parent}, {dir, &r.Directory}, {ownerPath, &r.Record}, {o.path, &r.Original}, {path, &r.Candidate}} {
		if *item.id, err = pathID(item.path); err != nil {
			return nil, err
		}
	}
	w.record = r
	if err = json.NewEncoder(owner).Encode(r); err != nil {
		return nil, err
	}
	if err = owner.Sync(); err != nil {
		return nil, err
	}
	if err = syncDirectory(dir); err != nil {
		return nil, err
	}
	if err = syncDirectory(parent); err != nil {
		return nil, err
	}
	owners.files = append(owners.files, w.next)
	return w, nil
}

func (w *workspace) Candidate() File { return w.next }

func (w *workspace) Replace() error {
	owners.Lock()
	defer owners.Unlock()
	owned, err := loadWorkspace(w.dir, w.target)
	if err != nil {
		return err
	}
	if owned == nil || owned.record != w.record {
		return os.ErrInvalid
	}
	if err := checkTarget(w.old, w.target); err != nil {
		return err
	}
	path := filepath.Join(w.dir, "candidate")
	if err := checkTarget(w.next, path); err != nil {
		return err
	}
	if err := replaceFile(path, w.target); err != nil {
		return errors.Join(ErrCompactUnknown, err)
	}
	if err := syncDirectory(filepath.Dir(w.target)); err != nil {
		return errors.Join(ErrCompactUnknown, err)
	}
	if err := syncDirectory(w.dir); err != nil {
		return errors.Join(ErrCompactUnknown, err)
	}
	w.old.path = ""
	w.next.path = w.target
	return nil
}

func (w *workspace) Cleanup() error {
	owners.Lock()
	defer owners.Unlock()
	owned, err := loadWorkspace(w.dir, w.target)
	if err != nil || owned == nil {
		return err
	}
	if owned.record != w.record {
		return nil
	}
	path := filepath.Join(w.dir, "candidate")
	for _, o := range owners.files {
		if o.path == path && o != w.next {
			return ErrAlreadyOpen
		}
	}
	return cleanWorkspace(owned)
}
