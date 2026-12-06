package aether

import (
	"bytes"
	"context"
	"errors"

	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/prolly"
)

// VerifyIndexes compares every declared physical index with the rows at the pinned commit.
func VerifyIndexes(ctx context.Context, s Snapshot) error {
	if ctx == nil || s == nil {
		return ErrInvalidQuery
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if snap, ok := s.(*snapshot); ok {
		if snap.g == nil {
			return ErrClosed
		}
		return index.Verify(ctx, snap.reader, snap.tableRoot, snap.schema)
	}
	schema, err := s.Schema()
	if err != nil || schema == nil || len(schema.Tables) == 0 {
		return err
	}
	c, err := BindTable(s, &schema.Tables[0])
	if err != nil {
		return err
	}
	return index.Verify(ctx, c.reader(), c.snap.tableRoot, schema)
}

// MigrateSchemaWithIndexes backfills declared indexes atomically with the final schema version.
func MigrateSchemaWithIndexes(ctx context.Context, db *DB, branch string, history []Schema, indexes []IndexDefinition) (Hash32, error) {
	return migrateIndexes(ctx, db, branch, history, indexes, false)
}

// PruneIndexes removes only matching, explicitly retired definitions from the branch.
func PruneIndexes(ctx context.Context, db *DB, branch string, targets []IndexDefinition) (Hash32, error) {
	return migrateIndexes(ctx, db, branch, nil, targets, true)
}
func migrateIndexes(ctx context.Context, db *DB, branch string, history []Schema, defs []IndexDefinition, prune bool) (Hash32, error) {
	if db == nil || ctx == nil {
		return Hash32{}, ErrInvalidQuery
	}
	changed := errors.New("branch advanced")
	for {
		var head Hash32
		var next *Schema
		latest, needsWrite := false, false
		err := db.ViewContext(ctx, branch, func(s Snapshot) error {
			snap := s.(*snapshot)
			head = s.CommitHash()
			if !prune {
				version := 0
				if snap.schema != nil {
					version = int(snap.schema.Version)
					if version < 1 || version > len(history) {
						return ErrIncompatibleSchema
					}
					digest, err := SchemaDigest(history[version-1])
					if err != nil {
						return err
					}
					if digest != snap.schemaID {
						return ErrIncompatibleSchema
					}
				}
				if version < len(history) {
					next = &history[version]
					if next.Version != uint32(version+1) {
						return ErrIncompatibleSchema
					}
					latest = version+1 == len(history)
					needsWrite = true
					return nil
				}
			}
			latest = true
			if err := checkIndexList(snap.schema, defs); err != nil {
				return err
			}
			for _, d := range defs {
				v, ok, err := prolly.Get(snap.reader, snap.tableRoot, index.IDOf(d).Prefix(3))
				if err != nil {
					return err
				}
				if ok && !bytes.Equal(v, index.DefinitionValue(d)) {
					return ErrIncompatibleIndex
				}
				needsWrite = needsWrite || ok == prune
			}
			return ctx.Err()
		})
		if err != nil || !needsWrite {
			return head, err
		}
		candidate, err := db.Update(branch, func(tx WriteTx) error {
			if tx.BaseCommitHash() != head {
				return changed
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if next != nil {
				if err := tx.SetSchema(*next); err != nil {
					return err
				}
			}
			if latest {
				_, err := tx.(*transaction).indexChanges(ctx, defs, prune)
				return err
			}
			return nil
		})
		if errors.Is(err, changed) {
			continue
		}
		if err != nil || latest {
			return candidate, err
		}
	}
}
