package aether

import (
	"context"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"iter"
)

// DiffOp describes a change between two stored versions of a key.
type DiffOp = prolly.DiffOp

const (
	// DiffAdd marks a newly present key.
	DiffAdd = prolly.DiffAdd
	// DiffDelete marks a removed key.
	DiffDelete = prolly.DiffDelete
	// DiffModify marks a changed value.
	DiffModify = prolly.DiffModify
)

// DiffEntry contains read-only bytes valid until yield returns.
// A blob side contains its 32-byte address. Op distinguishes absence from an empty value.
type DiffEntry = prolly.DiffEntry

// DiffCommits compares two committed versions in ascending key order.
// Each iteration pins one generation and reports at most one terminal error.
func (db *DB) DiffCommits(from, to Hash32) iter.Seq2[DiffEntry, error] {
	return db.diffCommits(context.Background(), from, to)
}

func (db *DB) diffCommits(ctx context.Context, from, to Hash32) iter.Seq2[DiffEntry, error] {
	return db.diff(ctx, func(g *generation) (Hash32, Hash32, error) {
		if from == (Hash32{}) || to == (Hash32{}) {
			return Hash32{}, Hash32{}, ErrCommitNotFound
		}
		return from, to, nil
	})
}

// DiffBranches resolves both heads anew at the start of each iteration.
// An uncommitted main denotes the empty tree. Stop iteration to release the reader.
func (db *DB) DiffBranches(from, to string) iter.Seq2[DiffEntry, error] {
	return db.diffBranches(context.Background(), from, to)
}

func (db *DB) diffBranches(ctx context.Context, from, to string) iter.Seq2[DiffEntry, error] {
	return db.diff(ctx, func(g *generation) (Hash32, Hash32, error) {
		a, err := g.head(from)
		if err != nil {
			return a, Hash32{}, err
		}
		b, err := g.head(to)
		return a, b, err
	})
}

func (db *DB) diff(ctx context.Context, roots func(*generation) (Hash32, Hash32, error)) iter.Seq2[DiffEntry, error] {
	return func(yield func(DiffEntry, error) bool) {
		g, err := db.acquire()
		if err != nil {
			yield(DiffEntry{}, err)
			return
		}
		defer g.release()
		if err := ctx.Err(); err != nil {
			yield(DiffEntry{}, err)
			return
		}
		a, b, err := roots(g)
		if err != nil {
			yield(DiffEntry{}, err)
			return
		}
		var reader prolly.Reader = g.store
		var partial *lazy
		if g.store.Flags&1 != 0 {
			partial = db.lazyReader(ctx, g, a)
			partial.other = b
			reader = partial
		}
		root := func(h Hash32) (Hash32, error) {
			if h == (Hash32{}) {
				return h, nil
			}
			if partial == nil {
				return g.root(h)
			}
			v, err := partial.Borrow(h)
			if err != nil {
				if !g.store.Meta.Target(h) {
					if _, lookup := g.store.Lookup(h); lookup == ErrChunkNotFound {
						return Hash32{}, ErrCommitNotFound
					}
				}
				return Hash32{}, err
			}
			if v.Kind() != chunk.Commit {
				return Hash32{}, ErrCommitNotFound
			}
			return v.Root(), nil
		}
		a, err = root(a)
		if err == nil {
			b, err = root(b)
		}
		if err != nil {
			yield(DiffEntry{}, err)
			return
		}
		if ctx.Done() == nil {
			prolly.Diff(reader, a, b)(yield)
			return
		}
		for entry, err := range prolly.Diff(contextReader{ctx, reader}, a, b) {
			if err == nil {
				err = ctx.Err()
			}
			if err != nil {
				yield(DiffEntry{}, err)
				return
			}
			if !yield(entry, nil) {
				return
			}
		}
		if err := ctx.Err(); err != nil {
			yield(DiffEntry{}, err)
		}
	}
}

type contextReader struct {
	ctx context.Context
	prolly.Reader
}

func (r contextReader) Borrow(h Hash32) (chunk.View, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	return r.Reader.Borrow(h)
}
