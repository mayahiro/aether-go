package ctl

import (
	"context"
	"errors"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/storage"
)

type indexFS struct {
	existingFS
	source storage.File
}

func (fs *indexFS) OpenOwned(path string) (storage.File, error) {
	f, err := fs.OpenExistingDatabase(path)
	fs.source = f
	return f, err
}

func runIndex(ctx context.Context, x options) (_ any, err error) {
	fs := &indexFS{}
	db, err := a.Open(x.db, &a.Options{FS: fs})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if x.action == "clean" {
		removed, err := fs.RemoveChunkIndex(fs.source)
		return obj{"removed": removed}, err
	}
	if err = db.WriteChunkIndex(ctx); err != nil {
		return nil, err
	}
	f, err := fs.OpenChunkIndex(fs.source)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	gen, n, size, err := storage.ChunkIndexInfo(f)
	if err != nil {
		return nil, err
	}
	return obj{"generation": gen, "entries": n, "bytes": size}, nil
}
