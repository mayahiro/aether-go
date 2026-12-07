package aether

import (
	"context"
	"errors"

	"github.com/mayahiro/aether-go/internal/storage"
)

// VerifyMode selects the integrity checks performed when opening a database.
type VerifyMode uint8

const (
	// VerifyOnOpen verifies the complete log, management trees and reachable graph.
	VerifyOnOpen VerifyMode = iota
	// VerifyLazy checks a trusted chunk index and verifies indexed chunks on first read.
	// An unusable index triggers full recovery. Writable handles require DurabilityFull.
	VerifyLazy
)

var (
	// ErrInvalidVerifyMode indicates an unknown or incompatible verification mode.
	ErrInvalidVerifyMode = errors.New("aether: invalid verify mode")
	// ErrChunkIndexUnsupported indicates a backend without persistent chunk indexes.
	ErrChunkIndexUnsupported = storage.ErrChunkIndexUnsupported
	// ErrChunkIndexPublish means the snapshot database was published but index publication failed.
	ErrChunkIndexPublish = errors.New("aether: snapshot published without chunk index")
)

// ReadOnlyOptions selects verification for a stable observation.
type ReadOnlyOptions struct {
	// VerifyMode defaults to VerifyOnOpen.
	VerifyMode VerifyMode
}

// Verify checks every committed frame, the physical index and all local graph invariants
// in one pinned generation. Declared missing and cut edges are respected.
func (db *DB) Verify(ctx context.Context) error {
	g, err := db.acquire()
	if err != nil {
		return err
	}
	defer g.release()
	return g.store.Verify(ctx)
}

// Verify checks the observed log, physical index and reachable graph.
func (r *ReadOnlyDB) Verify(ctx context.Context) error { return r.db.Verify(ctx) }

func (db *DB) beginIndex(source File, output string) (storage.ChunkIndexWork, error) {
	if db.indexFS == nil {
		return nil, ErrChunkIndexUnsupported
	}
	return db.indexFS.BeginChunkIndex(source, output)
}

// WriteChunkIndex syncs the current generation and atomically publishes its portable index.
// Existing snapshots keep their prior mappings. Concurrent commits may require a retry.
func (db *DB) WriteChunkIndex(ctx context.Context) error {
	if _, err := db.active(); err != nil {
		return err
	}
	if db.indexFS == nil {
		return ErrChunkIndexUnsupported
	}
	if err := db.reserveJob(ctx); err != nil {
		return err
	}
	defer db.finishJob()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(db.life, cancel)
	defer func() { stop(); cancel() }()
	for {
		retry, err := db.writeIndexAttempt(ctx)
		if !retry || err != nil {
			return err
		}
	}
}

func (db *DB) writeIndexAttempt(ctx context.Context) (retry bool, err error) {
	if err := db.writer.lockContext(ctx); err != nil {
		return false, err
	}
	g, err := db.active()
	if err == nil {
		err = db.syncLocked(g)
	}
	if err == nil {
		g.refs.Add(1)
	}
	db.writer.Unlock()
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, g.release()) }()
	work, err := db.beginIndex(g.owner.file, "")
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, work.Cleanup()) }()
	p, err := g.store.PrepareChunkIndex(ctx, work)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, p.Close()) }()
	if err = db.writer.lockContext(ctx); err != nil {
		return false, err
	}
	installed := false
	defer func() {
		db.writer.Unlock()
		if installed {
			err = errors.Join(err, g.release())
		}
	}()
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
	if err = work.Publish(ctx, g.owner.file); err != nil {
		return false, err
	}
	next := db.generationWithOwner(g.owner, p.Adopt(g.store), g.names)
	db.fetch.mu.Lock()
	db.current.Store(next)
	db.fetch.mu.Unlock()
	installed = true
	return false, nil
}

func (db *DB) writeFinalIndex(g *generation) (err error) {
	work, err := db.beginIndex(g.owner.file, "")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, work.Cleanup()) }()
	ctx := context.Background()
	p, err := g.store.PrepareChunkIndex(ctx, work)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, p.Close()) }()
	return work.Publish(ctx, g.owner.file)
}
