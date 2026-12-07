package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

func (OSFS) OpenChunkIndex(source File) (File, error) {
	o, ok := source.(*osFile)
	if !ok {
		return nil, ErrChunkIndexUnsupported
	}
	f, err := os.OpenFile(o.path+".cidx", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && (!st.Mode().IsRegular() || os.SameFile(st, o.info)) {
		err = os.ErrInvalid
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &osFile{File: f, info: st}, nil
}

type ChunkIndexStatus struct {
	Available, Matches, HasHeader bool
	Generation, Entries           uint64
	Bytes                         int64
}

func InspectChunkIndex(ctx context.Context, source File, s *Store) (ChunkIndexStatus, error) {
	var status ChunkIndexStatus
	if err := ctx.Err(); err != nil {
		return status, err
	}
	f, err := (OSFS{}).OpenChunkIndex(source)
	status.Available = !errors.Is(err, os.ErrNotExist)
	if err != nil {
		return status, ctx.Err()
	}
	defer f.Close()
	status.Generation, status.Entries, status.Bytes, err = ChunkIndexInfo(f)
	if err != nil {
		return status, ctx.Err()
	}
	status.HasHeader = true
	d, err := readDiskIndex(ctx, f, s, true)
	if err != nil {
		return status, ctx.Err()
	}
	defer d.release()
	probe := &Store{Super: s.Super, region: s.region, disk: d, anchors: d.anchors, OnBorrow: func(Hash) error { return ctx.Err() }}
	_, err = verify(probe, true)
	status.Matches = err == nil && ctx.Err() == nil
	return status, ctx.Err()
}

type indexWork struct {
	*snapshotWork
	closed bool
}

func (OSFS) BeginChunkIndex(source File, output string) (ChunkIndexWork, error) {
	o, ok := source.(*osFile)
	if !ok {
		return nil, ErrChunkIndexUnsupported
	}
	own := output == ""
	if own {
		output = o.path
	}
	w, err := beginOutput(source, output+".cidx", ".aether-cidx-", own)
	if err != nil {
		return nil, err
	}
	w.chunkIndex = true
	iw := &indexWork{snapshotWork: w}
	if !own {
		if _, err = iw.checkIndex(); err != nil {
			return nil, errors.Join(err, iw.Cleanup())
		}
	}
	return iw, nil
}

func (w *indexWork) checkIndex() (bool, error) {
	if err := w.checkTarget(); err != nil {
		return false, err
	}
	st, err := w.root.Lstat(w.target)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !st.Mode().IsRegular() {
		return false, os.ErrInvalid
	}
	f, err := w.root.OpenFile(w.target, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	n, err := linkCount(f)
	if err != nil {
		return false, err
	}
	if n != 1 || !os.SameFile(st, info) {
		return false, os.ErrInvalid
	}
	var magic [8]byte
	if _, err = io.ReadFull(f, magic[:]); err != nil || string(magic[:]) != chunkIndexMagic {
		return false, os.ErrInvalid
	}
	return true, nil
}

func (w *indexWork) closeCandidate() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.candidate.File.Close()
}
func (w *indexWork) Cleanup() error { return errors.Join(w.closeCandidate(), w.snapshotWork.Cleanup()) }

func (w *indexWork) checkInstalled(installed File) error {
	o, ok := installed.(*osFile)
	if !ok {
		return os.ErrInvalid
	}
	st, err := w.root.Lstat(strings.TrimSuffix(w.target, ".cidx"))
	if err != nil {
		return err
	}
	if !os.SameFile(st, o.info) {
		return os.ErrInvalid
	}
	return nil
}

func (w *indexWork) Publish(ctx context.Context, installed File) error {
	if err := w.closeCandidate(); err != nil {
		return err
	}
	if err := w.checkInstalled(installed); err != nil {
		return err
	}
	if _, err := w.checkIndex(); err != nil {
		return err
	}
	return w.snapshotWork.publish(ctx, nil)
}

func (OSFS) RemoveChunkIndex(source File) (bool, error) {
	o, ok := source.(*osFile)
	if !ok {
		return false, ErrChunkIndexUnsupported
	}
	dir := filepath.Dir(o.path)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return false, err
	}
	defer root.Close()
	w := indexWork{snapshotWork: &snapshotWork{root: root, dir: dir, target: filepath.Base(o.path) + ".cidx", source: o, ownIndex: true}}
	if err := w.checkInstalled(o); err != nil {
		return false, err
	}
	if _, err = root.Lstat(w.target); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	ok, err = w.checkIndex()
	if !ok || err != nil {
		return false, err
	}
	if err = root.Remove(w.target); err != nil {
		return false, err
	}
	d, err := root.Open(".")
	if err != nil {
		return true, err
	}
	return true, errors.Join(d.Sync(), d.Close())
}
