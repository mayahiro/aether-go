package aether

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/mayahiro/aether-go/internal/storage"
)

// SnapshotExportOptions selects the history and branch heads in an exported database.
type SnapshotExportOptions struct {
	// Policy uses the same count and age rules as Compact.
	Policy RetentionPolicy
	// Branches defaults to all branches. An explicit selection must include main.
	// Duplicate names select a branch once.
	Branches []string
	// WriteChunkIndex also publishes a portable index after the database becomes durable.
	WriteChunkIndex bool
}

// ExportSnapshot writes a verified 0600 database at path from one pinned generation.
// Updates can continue during the copy. The copy omits pending CAS intents and local conflict records.
// A locked destination returns ErrAlreadyOpen. Cancellation before publication
// preserves the previous output. ErrCompactUnknown indicates publication succeeded
// but cleanup or directory sync failed. ErrChunkIndexPublish
// returns confirmed database statistics when publishing the optional index fails.
func (db *DB) ExportSnapshot(ctx context.Context, path string, opts SnapshotExportOptions) (stats CompactStats, err error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if path == "" {
		return stats, os.ErrInvalid
	}
	if err := opts.Policy.validate(); err != nil {
		return stats, err
	}
	g, err := db.acquire()
	if err != nil {
		return stats, err
	}
	defer func() { err = errors.Join(err, g.release()) }()
	opts.Branches, err = exportBranches(g, opts.Branches)
	if err != nil {
		return stats, err
	}
	if db.snapshotFS == nil {
		return stats, ErrCompactUnsupported
	}
	var now int64
	if opts.Policy.KeepDuration > 0 {
		if db.readOnly {
			now = time.Now().UnixNano()
		} else {
			now, err = db.retentionTime(ctx, opts.Policy)
			if err != nil {
				return stats, err
			}
		}
	}
	before, err := g.owner.file.Size()
	if err != nil {
		return stats, err
	}
	work, err := db.snapshotFS.BeginSnapshot(g.owner.file, path)
	if err != nil {
		return stats, err
	}
	defer func() {
		err = errors.Join(err, work.Cleanup())
		if stats.AfterBytes != 0 {
			stats.Duration = time.Since(start)
		}
	}()
	var indexWork storage.ChunkIndexWork
	f := work.Candidate()
	if opts.WriteChunkIndex {
		indexWork, err = db.beginIndex(g.owner.file, path)
		if err != nil {
			return stats, errors.Join(err, f.Close())
		}
		defer func() { err = errors.Join(err, indexWork.Cleanup()) }()
	}
	after, live, err := prepareSnapshot(ctx, f, g, opts, now, indexWork)
	if err != nil {
		return stats, err
	}
	if err := work.Publish(ctx); err != nil {
		return stats, err
	}
	stats = CompactStats{BeforeBytes: before, AfterBytes: after, ReclaimedBytes: max(0, before-after), LiveChunks: live}
	if indexWork != nil {
		if err = indexWork.Publish(ctx, f); err != nil {
			return stats, errors.Join(ErrChunkIndexPublish, err)
		}
	}
	return stats, nil
}

func exportBranches(g *generation, requested []string) ([]string, error) {
	if len(requested) == 0 {
		return nil, nil
	}
	names := slices.Clone(requested)
	slices.Sort(names)
	names = slices.Compact(names)
	var missing bool
	for _, name := range names {
		_, err := g.head(name)
		if err == ErrBranchNotFound {
			missing = true
		} else if err != nil {
			return nil, err
		}
	}
	if missing {
		return nil, ErrBranchNotFound
	}
	if !slices.Contains(names, "main") {
		return nil, ErrCannotDeleteMainBranch
	}
	return names, nil
}

func prepareSnapshot(ctx context.Context, f storage.File, g *generation, opts SnapshotExportOptions, now int64, indexWork storage.ChunkIndexWork) (size int64, live uint64, err error) {
	defer func() { err = errors.Join(err, f.Close()) }()
	plan, err := storage.MarkForExport(ctx, g.store, g.names, opts.Branches, opts.Policy.KeepLastCommits, opts.Policy.KeepDuration, now)
	if err != nil {
		return 0, 0, err
	}
	copier := storage.Copier{File: f}
	verified, _, live, err := copier.Prepare(plan)
	if err != nil {
		return 0, 0, err
	}
	defer func() { err = errors.Join(err, verified.Release()) }()
	if indexWork != nil {
		index, err := verified.PrepareChunkIndex(ctx, indexWork)
		if err != nil {
			return 0, 0, err
		}
		if err = index.Close(); err != nil {
			return 0, 0, err
		}
	}
	return int64(verified.Tail), live, nil
}

// ExportSnapshot writes a standalone copy using the observed generation.
// Keep the source quiescent until export completes. Age limits use the system clock.
func (r *ReadOnlyDB) ExportSnapshot(ctx context.Context, path string, opts SnapshotExportOptions) (CompactStats, error) {
	return r.db.ExportSnapshot(ctx, path, opts)
}
