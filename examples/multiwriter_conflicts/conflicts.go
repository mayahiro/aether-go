// Package multiwriterconflicts demonstrates synchronization and conflict resolution for two writers.
package multiwriterconflicts

import (
	"context"
	"errors"

	a "github.com/mayahiro/aether-go"
)

// Sync merges compatible updates and returns the retained pairs for a row, key or unique conflict.
func Sync(ctx context.Context, db *a.DB, remote a.Remote) (a.SyncResult, []a.ConflictHeads, error) {
	res, err := db.Sync(ctx, remote, "main", a.SyncOptions{})
	var collision *a.MergeConflictError
	if !errors.As(err, &collision) && !errors.Is(err, a.ErrUniqueConflict) {
		return res, nil, err
	}
	pairs, readErr := db.Conflicts("main")
	return res, pairs, errors.Join(err, readErr)
}

// Repair commits a domain-specific correction, then syncs both histories and prunes integrated pairs.
func Repair(ctx context.Context, db *a.DB, remote a.Remote, fix func(a.WriteTx) error) error {
	if _, err := db.Update("main", fix); err != nil {
		return err
	}
	_, err := db.Sync(ctx, remote, "main", a.SyncOptions{})
	return err
}

// Resolve adopts the explicit policy for a retained pair before publishing the result.
func Resolve(ctx context.Context, db *a.DB, remote a.Remote, pair a.ConflictHeads, opts ...a.MergeOption) error {
	if _, err := db.ResolveConflict(ctx, pair, opts...); err != nil {
		return err
	}
	_, err := db.Sync(ctx, remote, pair.Branch, a.SyncOptions{})
	return err
}

// Export writes a distribution snapshot with only main's tip. The writer keeps unresolved pairs.
func Export(ctx context.Context, db *a.DB, path string) error {
	_, err := db.ExportSnapshot(ctx, path, a.SnapshotExportOptions{Policy: a.RetentionPolicy{KeepLastCommits: 1}, Branches: []string{"main"}})
	return err
}
