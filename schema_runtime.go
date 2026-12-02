package aether

import (
	"context"
	"errors"
	"slices"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

// SchemaDigest returns the content address of the canonical schema chunk.
func SchemaDigest(s Schema) (Hash32, error) {
	raw, err := chunk.EncodeSchema(s)
	if err != nil {
		return Hash32{}, err
	}
	return blake3.Sum256(raw), nil
}

// MigrateSchema advances a branch one committed schema version at a time.
// A failed publication returns the candidate commit from Update.
func MigrateSchema(ctx context.Context, db *DB, branch string, history []Schema) (Hash32, error) {
	if ctx == nil || db == nil {
		return Hash32{}, ErrInvalidQuery
	}
	changed := errors.New("aether: branch advanced during migration")
	for {
		if err := ctx.Err(); err != nil {
			return Hash32{}, err
		}
		var head Hash32
		var s *Schema
		err := db.ViewContext(ctx, branch, func(snap Snapshot) error {
			head = snap.CommitHash()
			var err error
			s, err = snap.Schema()
			return err
		})
		if err != nil {
			return head, err
		}
		var version int
		if s != nil {
			version = int(s.Version)
			if version < 1 || version > len(history) {
				return head, ErrIncompatibleSchema
			}
			want, err := SchemaDigest(history[version-1])
			if err != nil {
				return head, err
			}
			got, err := SchemaDigest(*s)
			if err != nil || got != want {
				return head, ErrIncompatibleSchema
			}
		}
		if version == len(history) {
			return head, nil
		}
		next := history[version]
		if next.Version != uint32(version+1) {
			return head, ErrIncompatibleSchema
		}
		candidate, err := db.Update(branch, func(tx WriteTx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if tx.BaseCommitHash() != head {
				return changed
			}
			return tx.SetSchema(next)
		})
		if err != nil && !errors.Is(err, changed) {
			return candidate, err
		}
	}
}

// BindTable checks the schema required by a borrowed typed reader.
func BindTable(s Snapshot, want *TableSchema) (Collection, error) {
	if s == nil || want == nil {
		return Collection{}, ErrInvalidSchema
	}
	c, e := s.Table(want.TableID)
	if e != nil {
		return Collection{}, e
	}
	c.typed = true
	if _, ok := s.(*snapshot); !ok {
		c.localOnly = true
	}
	return bindCollection(c, want)
}
func bindCollection(c Collection, want *TableSchema) (Collection, error) {
	if e := c.active(); e != nil {
		return Collection{}, e
	}
	t := c.definition()
	if t.Name != want.Name || len(t.Fields) < len(want.Fields) {
		return Collection{}, ErrIncompatibleSchema
	}
	for i, f := range want.Fields {
		g := t.Fields[i]
		f.Deprecated = g.Deprecated
		if f != g {
			return Collection{}, ErrIncompatibleSchema
		}
	}
	return c, nil
}

// BindTxTable checks the staged table definition for a typed transaction reader.
func BindTxTable(tx WriteTx, want *TableSchema) (Collection, error) {
	if tx == nil || want == nil {
		return Collection{}, ErrInvalidSchema
	}
	c, e := tx.Table(want.TableID)
	if e != nil {
		return Collection{}, e
	}
	return bindCollection(c.tableReader, want)
}

// BindWriteTable checks the staged schema before a complete row replacement.
func BindWriteTable(tx WriteTx, want *TableSchema, digest Hash32) (WriteCollection, error) {
	if tx == nil || want == nil {
		return WriteCollection{}, ErrInvalidSchema
	}
	c, e := tx.Table(want.TableID)
	if e != nil {
		return WriteCollection{}, e
	}
	if e = c.active(); e != nil {
		return WriteCollection{}, e
	}
	if c.tx == nil || c.tx.schemaHash != digest || !slices.Equal(c.definition().Fields, want.Fields) {
		return WriteCollection{}, ErrIncompatibleSchema
	}
	return c, nil
}
