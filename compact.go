package aether

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/mayahiro/aether-go/internal/storage"
)

var (
	// ErrCompactUnsupported indicates missing storage replacement capabilities.
	ErrCompactUnsupported = storage.ErrCompactUnsupported
	// ErrCompactUnknown requires reopening to determine the outcome of replacement.
	ErrCompactUnknown = storage.ErrCompactUnknown
	// ErrInvalidRetentionPolicy indicates negative or incompatible retention settings.
	ErrInvalidRetentionPolicy = errors.New("aether: invalid retention policy")
	// ErrInvalidAutoCompactOptions indicates an invalid automatic compaction threshold.
	ErrInvalidAutoCompactOptions = errors.New("aether: invalid automatic compaction options")
	// ErrMultipleHardLinks indicates a file with more than one directory entry.
	ErrMultipleHardLinks = storage.ErrMultipleHardLinks
)

// RetentionPolicy selects the history to preserve. Combining count and age limits retains commits matching either limit.
type RetentionPolicy struct {
	// KeepAllHistory explicitly selects the zero-value policy.
	KeepAllHistory bool
	// KeepLastCommits requests a commit count limit.
	KeepLastCommits int
	// KeepDuration requests an age limit.
	KeepDuration time.Duration
}

func (p RetentionPolicy) validate() error {
	limited := p.KeepLastCommits != 0 || p.KeepDuration != 0
	if p.KeepLastCommits < 0 || p.KeepDuration < 0 || (p.KeepAllHistory && limited) {
		return ErrInvalidRetentionPolicy
	}
	return nil
}

func (p RetentionPolicy) limited() bool { return p.KeepLastCommits > 0 || p.KeepDuration > 0 }

// CompactStats describes a durably installed replacement.
type CompactStats struct {
	// BeforeBytes and AfterBytes measure the physical file lengths at replacement.
	BeforeBytes, AfterBytes int64
	// ReclaimedBytes is the nonnegative reduction in physical length.
	ReclaimedBytes int64
	// LiveChunks counts distinct reachable chunk addresses.
	LiveChunks uint64
	// Duration is the elapsed compaction time, including cleanup.
	Duration time.Duration
}

// AutoCompactOptions schedules compaction following durable branch changes.
type AutoCompactOptions struct {
	// Enabled starts automatic compaction when all thresholds are met.
	Enabled bool
	// MinFileSize is the minimum committed tail in bytes. Zero selects 16 MiB.
	MinFileSize int64
	// GrowthFactor is the required tail growth since open or replacement. Zero selects two.
	GrowthFactor float64
	// Cooldown is the interval between installations. Zero selects one minute.
	Cooldown time.Duration
	// Policy selects retained history for each job.
	Policy RetentionPolicy
	// OnComplete runs once per automatic job after storage work ends. It may call Close.
	OnComplete func(CompactStats, error)
}

func (o *AutoCompactOptions) normalize() error {
	if err := o.Policy.validate(); err != nil {
		return err
	}
	if o.MinFileSize < 0 || o.Cooldown < 0 || math.IsNaN(o.GrowthFactor) || math.IsInf(o.GrowthFactor, 0) || (o.GrowthFactor != 0 && o.GrowthFactor <= 1) {
		return ErrInvalidAutoCompactOptions
	}
	if o.MinFileSize == 0 {
		o.MinFileSize = 16 << 20
	}
	if o.Cooldown == 0 {
		o.Cooldown = time.Minute
	}
	if o.GrowthFactor == 0 {
		o.GrowthFactor = 2
	}
	return nil
}

func (db *DB) due() bool {
	g, err := db.active()
	if err != nil {
		return false
	}
	if g.store.Tail < uint64(db.auto.MinFileSize) || float64(g.store.Tail) < float64(db.baseline)*db.auto.GrowthFactor {
		return false
	}
	if !db.hasCompacted {
		return true
	}
	now := db.clock.NowUnixNano()
	return now >= db.lastCompact && uint64(now)-uint64(db.lastCompact) >= uint64(db.auto.Cooldown)
}

// signalCompact is called with the writer held after publication.
func (db *DB) signalCompact() {
	if !db.due() {
		return
	}
	db.jobMu.Lock()
	defer db.jobMu.Unlock()
	if db.closing.Load() {
		return
	}
	if db.job != nil {
		db.pending = true
		return
	}
	db.startAuto()
}

func (db *DB) startAuto() {
	db.job = make(chan struct{})
	go func() {
		var due bool
		err := db.writer.lockContext(db.life)
		if err == nil {
			_, err = db.active()
			due = err == nil && db.due()
			db.writer.Unlock()
		}
		var stats CompactStats
		if due {
			stats, err = db.replaceFile(db.life, db.auto.Policy)
		}
		db.finishJob()
		if db.auto.OnComplete != nil && (due || err != nil) {
			db.auto.OnComplete(stats, err)
		}
	}()
}

func (db *DB) finishJob() {
	db.jobMu.Lock()
	defer db.jobMu.Unlock()
	close(db.job)
	db.job = nil
	if db.pending && !db.closing.Load() && !db.recovery.Load() {
		db.startAuto()
	}
	db.pending = false
}

// Compact reclaims unreachable chunks according to policy.
// Readers already iterating or holding snapshots may continue on their original file.
// Cancellation before replacement discards the candidate. A cleanup error can accompany
// confirmed statistics. ErrCompactUnknown requires closing and reopening the database.
func (db *DB) Compact(ctx context.Context, policy RetentionPolicy) (CompactStats, error) {
	if _, err := db.active(); err != nil {
		return CompactStats{}, err
	}
	if err := policy.validate(); err != nil {
		return CompactStats{}, err
	}
	return db.replaceJob(ctx, policy)
}

func (db *DB) replaceJob(ctx context.Context, policy RetentionPolicy) (CompactStats, error) {
	if db.compactFS == nil {
		return CompactStats{}, ErrCompactUnsupported
	}
	if err := db.reserveJob(ctx); err != nil {
		return CompactStats{}, err
	}
	defer db.finishJob()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(db.life, cancel)
	defer func() { stop(); cancel() }()
	return db.replaceFile(ctx, policy)
}

func (db *DB) reserveJob(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		db.jobMu.Lock()
		if db.closing.Load() {
			db.jobMu.Unlock()
			return ErrClosed
		}
		job := db.job
		if job == nil {
			db.job = make(chan struct{})
			db.jobMu.Unlock()
			break
		}
		db.jobMu.Unlock()
		select {
		case <-job:
		case <-ctx.Done():
			return ctx.Err()
		case <-db.life.Done():
			return ErrClosed
		}
	}
	return nil
}

func (db *DB) retentionTime(ctx context.Context, policy RetentionPolicy) (int64, error) {
	if !policy.limited() {
		return 0, nil
	}
	if err := db.writer.lockContext(ctx); err != nil {
		return 0, err
	}
	defer db.writer.Unlock()
	return db.clock.NowUnixNano(), nil
}

func (db *DB) replaceFile(ctx context.Context, policy RetentionPolicy) (stats CompactStats, err error) {
	start := time.Now()
	var maintain func()
	defer func() {
		if maintain != nil {
			maintain()
			stats.Duration = time.Since(start)
		}
	}()
	g, err := db.acquire()
	if err != nil {
		return stats, err
	}
	defer func() { g.release() }()
	if err = ctx.Err(); err != nil {
		return stats, err
	}
	if g.store.Generation == math.MaxUint64 {
		return stats, ErrGenerationOverflow
	}
	now, err := db.retentionTime(ctx, policy)
	if err != nil {
		return stats, err
	}
	work, err := db.compactFS.BeginCompact(g.owner.file)
	if err != nil {
		return stats, err
	}
	candidate := work.Candidate()
	installed, unknown := false, false
	defer func() {
		if unknown {
			return
		}
		if !installed {
			if e := candidate.Close(); e != nil {
				err = errors.Join(err, e)
			}
		}
		if e := work.Cleanup(); e != nil {
			err = errors.Join(err, e)
		}
	}()
	copy := storage.Copier{File: candidate}
	for {
		plan, err := storage.MarkWithRetention(ctx, g.store, policy.KeepLastCommits, policy.KeepDuration, now)
		if err != nil {
			return stats, err
		}
		if db.checkpoint != nil {
			db.checkpoint("compact-mark")
		}
		next, names, live, err := copy.Prepare(plan)
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			return stats, err
		}
		retry, installErr := func() (bool, error) {
			defer func() {
				if !installed {
					next.Release()
				}
			}()
			var indexWork storage.ChunkIndexWork
			var prepared *storage.PreparedChunkIndex
			if db.persistIndex {
				indexWork, err = db.beginIndex(g.owner.file, "")
				if err != nil {
					return false, err
				}
				defer indexWork.Cleanup()
				prepared, err = next.PrepareChunkIndex(ctx, indexWork)
				if err != nil {
					return false, err
				}
				defer prepared.Close()
			}
			if db.checkpoint != nil {
				db.checkpoint("compact-verified")
			}
			if err := db.writer.lockContext(ctx); err != nil {
				return false, err
			}
			defer db.writer.Unlock()
			if db.checkpoint != nil {
				db.checkpoint("compact-writer-enter")
				defer db.checkpoint("compact-writer-leave")
			}
			current, err := db.active()
			if err != nil {
				return false, err
			}
			if err = ctx.Err(); err != nil {
				return false, err
			}
			if current != g {
				return true, nil
			}
			before, err := g.owner.file.Size()
			if err != nil {
				return false, err
			}
			after, err := candidate.Size()
			if err != nil {
				return false, err
			}
			pubCh, err := db.beginPublish(ctx, next, next.Meta, names)
			if err != nil {
				return false, baseCause(err)
			}
			uncertainReplace := true
			defer func() {
				if installed {
					return
				}
				if uncertainReplace {
					unknown = true
					db.uncertain = candidate
					db.markRecovery(pubCh)
				} else {
					db.releasePublish(pubCh)
				}
			}()
			err = work.Replace()
			if err != nil {
				uncertainReplace = errors.Is(err, ErrCompactUnknown)
				return false, err
			}
			if db.checkpoint != nil {
				db.checkpoint("compact-before-publish")
			}
			if prepared != nil && indexWork.Publish(ctx, candidate) == nil {
				indexed := prepared.Adopt(next)
				next.Release()
				next = indexed
			}
			pf := &physicalFile{file: candidate}
			nextGen := db.generationWithOwner(pf, next, names)
			c := &db.fetch
			c.mu.Lock()
			db.physicalFile = pf
			db.durableGen = next.Generation
			db.current.Store(nextGen)
			installed = true
			clear(c.quarantined)
			c.epoch++
			c.endPublish(pubCh)
			c.mu.Unlock()
			defer g.release()
			maintain = db.analytics.replaced(pf, next)
			db.jobMu.Lock()
			db.pending = false
			db.jobMu.Unlock()
			db.baseline, db.lastCompact, db.hasCompacted = next.Tail, db.clock.NowUnixNano(), true
			stats = CompactStats{BeforeBytes: before, AfterBytes: after, ReclaimedBytes: max(0, before-after), LiveChunks: live}
			if db.checkpoint != nil {
				db.checkpoint("compact-after-publish")
			}
			return false, nil
		}()
		if !retry {
			return stats, installErr
		}
		latest, err := db.acquire()
		if err != nil {
			return stats, err
		}
		g.release()
		g = latest
		if db.checkpoint != nil {
			db.checkpoint("compact-catchup")
		}
	}
}
