package aether

import (
	"context"
	"errors"
	"iter"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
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
// Both addresses must be local commits or declared missing parents in the starting generation.
// Each iteration pins one generation and reports at most one terminal error.
func (db *DB) DiffCommits(from, to Hash32) iter.Seq2[DiffEntry, error] {
	return db.DiffCommitsContext(context.Background(), from, to)
}

// DiffCommitsContext compares the same endpoints as DiffCommits. A nil context yields
// ErrInvalidQuery. Cancellation yields ctx.Err() once, unless the caller stops iteration.
func (db *DB) DiffCommitsContext(ctx context.Context, from, to Hash32) iter.Seq2[DiffEntry, error] {
	return db.diff(ctx, commitEnds(from, to))
}

type diffEnds func(*generation) (Hash32, Hash32, error)

func commitEnds(from, to Hash32) diffEnds {
	return func(*generation) (Hash32, Hash32, error) {
		if from == (Hash32{}) || to == (Hash32{}) {
			return Hash32{}, Hash32{}, ErrCommitNotFound
		}
		return from, to, nil
	}
}

// DiffBranches resolves both heads anew at the start of each iteration.
// An uncommitted main denotes the empty tree. Stop iteration to release the reader.
func (db *DB) DiffBranches(from, to string) iter.Seq2[DiffEntry, error] {
	return db.DiffBranchesContext(context.Background(), from, to)
}

// DiffBranchesContext resolves both heads at iteration time and observes cancellation
// during reads. It has the same context and early-stop contract as DiffCommitsContext.
func (db *DB) DiffBranchesContext(ctx context.Context, from, to string) iter.Seq2[DiffEntry, error] {
	return db.diff(ctx, branchEnds(from, to))
}
func branchEnds(from, to string) diffEnds {
	return func(g *generation) (Hash32, Hash32, error) {
		a, err := g.head(from)
		if err != nil {
			return a, Hash32{}, err
		}
		b, err := g.head(to)
		return a, b, err
	}
}

func (db *DB) diff(ctx context.Context, ends diffEnds) iter.Seq2[DiffEntry, error] {
	return diffSequence(ctx, db, ends, func(r prolly.Reader, commits [2]chunk.View, emit func(DiffEntry) bool) error {
		var roots [2]Hash32
		for i, c := range commits {
			if c != nil {
				roots[i] = c.Root()
			}
		}
		for entry, err := range prolly.Diff(r, roots[0], roots[1]) {
			if err != nil {
				return err
			}
			if !emit(entry) {
				break
			}
		}
		return nil
	})
}

func diffSequence[T any](ctx context.Context, db *DB, ends diffEnds, scan func(prolly.Reader, [2]chunk.View, func(T) bool) error) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		if ctx == nil || db == nil {
			yield(zero, ErrInvalidQuery)
			return
		}
		if err := ctx.Err(); err != nil {
			yield(zero, err)
			return
		}
		g, err := db.acquire()
		if err != nil {
			yield(zero, err)
			return
		}
		defer g.release()
		a, b, err := ends(g)
		if err != nil {
			yield(zero, err)
			return
		}
		r, commits, err := db.diffReader(ctx, g, [2]Hash32{a, b})
		stopped := false
		if err == nil && ctx.Err() == nil {
			err = scan(r, commits, func(v T) bool {
				if ctx.Err() != nil {
					return false
				}
				stopped = !yield(v, nil)
				return !stopped && ctx.Err() == nil
			})
		}
		if !stopped {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			if err != nil {
				yield(zero, err)
			}
		}
	}
}
func (db *DB) diffReader(ctx context.Context, g *generation, ends [2]Hash32) (prolly.Reader, [2]chunk.View, error) {
	var commits [2]chunk.View
	var r prolly.Reader = g.store
	for i, h := range ends {
		if err := ctx.Err(); err != nil {
			return nil, commits, err
		}
		if h == (Hash32{}) {
			continue
		}
		v, err := g.store.Lookup(h)
		if err != nil && !errors.Is(err, ErrChunkNotFound) {
			return nil, commits, err
		}
		if err != nil {
			if g.store.Flags&1 == 0 || !g.store.Meta.HasMissingRole(h, chunk.ParentRole) {
				return nil, commits, ErrCommitNotFound
			}
		} else if v.Kind() != chunk.Commit {
			return nil, commits, ErrCommitNotFound
		}
		commits[i] = v
	}
	if g.store.Flags&1 != 0 {
		l := db.lazyReader(ctx, g, ends[0])
		l.other = ends[1]
		r = l
		for i, h := range ends {
			if h != (Hash32{}) && commits[i] == nil {
				v, err := r.Borrow(h)
				if err != nil {
					return nil, commits, err
				}
				if v.Kind() != chunk.Commit {
					return nil, commits, ErrCorruptChunk
				}
				commits[i] = v
			}
		}
	}
	return contextReader{ctx, r}, commits, nil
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
