package aether

import (
	"context"
	"iter"

	"github.com/mayahiro/aether-go/internal/storage"
)

// ReadOnlyDB observes an existing file without acquiring a writer lock or modifying storage.
// Keep writers stopped or use a consistent copy until the handle, all snapshots and all diffs finish.
type ReadOnlyDB struct{ db *DB }

// OpenReadOnly opens an existing, stable database for observation.
func OpenReadOnly(path string) (*ReadOnlyDB, error) {
	return OpenReadOnlyContext(context.Background(), path)
}

// OpenReadOnlyContext verifies the committed generation, observing cancellation during verification.
func OpenReadOnlyContext(ctx context.Context, path string) (*ReadOnlyDB, error) {
	return OpenReadOnlyWithOptions(ctx, path, ReadOnlyOptions{})
}

// OpenReadOnlyWithOptions observes a stable existing database using the requested verification mode.
func OpenReadOnlyWithOptions(ctx context.Context, path string, opts ReadOnlyOptions) (*ReadOnlyDB, error) {
	if opts.VerifyMode > VerifyLazy {
		return nil, ErrInvalidVerifyMode
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var recovery storage.RecoveryOptions
	if opts.VerifyMode == VerifyLazy {
		recovery = storage.RecoveryOptions{IndexFS: storage.OSFS{}, Lazy: true}
	}
	o, err := storage.ObserveIndexed(ctx, path, recovery)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	db := &DB{readOnly: true, indexFS: storage.OSFS{}, snapshotFS: storage.OSFS{}, physicalFile: &physicalFile{file: o.File}}
	db.current.Store(db.generation(o.Store, o.Names))
	return &ReadOnlyDB{db}, nil
}

// Branches returns the branch names in ascending byte order.
func (r *ReadOnlyDB) Branches() ([]string, error) { return r.db.Branches() }

// Head returns the current commit on branch.
func (r *ReadOnlyDB) Head(branch string) (Hash32, error) { return r.db.Head(branch) }

// View borrows a branch snapshot for the duration of fn.
func (r *ReadOnlyDB) View(branch string, fn func(Snapshot) error) error { return r.db.View(branch, fn) }

// SnapshotAt pins commit until the caller closes its snapshot.
func (r *ReadOnlyDB) SnapshotAt(commit Hash32) (Snapshot, error) { return r.db.SnapshotAt(commit) }

// DiffCommits compares addresses that are local commits or declared missing parents in the starting generation.
func (r *ReadOnlyDB) DiffCommits(ctx context.Context, from, to Hash32) iter.Seq2[DiffEntry, error] {
	return r.diffDB().DiffCommitsContext(ctx, from, to)
}

// DiffBranches compares the named branch heads during iteration.
func (r *ReadOnlyDB) DiffBranches(ctx context.Context, from, to string) iter.Seq2[DiffEntry, error] {
	return r.diffDB().DiffBranchesContext(ctx, from, to)
}

// Close releases the observer. Previously acquired snapshots and running diffs retain their generation.
func (r *ReadOnlyDB) Close() error {
	if g := r.db.current.Swap(nil); g != nil {
		return g.release()
	}
	return nil
}
