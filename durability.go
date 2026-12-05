package aether

import (
	"context"
	"errors"
)

// Durability selects when ordinary local commits reach stable storage.
type Durability uint8

const (
	// DurabilityFull syncs the log and then its published header on each commit.
	DurabilityFull Durability = iota
	// DurabilityNormal guarantees recovery through the last complete disk sync.
	DurabilityNormal
)

// ErrInvalidDurability indicates an unknown durability mode.
var ErrInvalidDurability = errors.New("aether: invalid durability")

// SyncToDisk makes the current generation durable. On ErrCommitUnknown, reopen the DB.
func (db *DB) SyncToDisk(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return err
	}
	return db.syncLocked(g)
}

func (db *DB) syncLocked(g *generation) error {
	if db.durableGen == g.store.Generation {
		return nil
	}
	synced := false
	defer func() {
		if !synced {
			db.markRecovery(nil)
		}
	}()
	if err := g.owner.file.Sync(); err != nil {
		return errors.Join(ErrCommitUnknown, err)
	}
	synced = true
	db.durableGen = g.store.Generation
	return nil
}
