package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
)

// MaxIndexColumns is the maximum number of columns in a secondary index.
const MaxIndexColumns = index.MaxColumns

// IndexColumn identifies a record field and its physical ordering.
type IndexColumn = index.Column

// IndexDefinition binds an immutable index ID to a tuple of ordered fields.
type IndexDefinition = index.Definition

var (
	// ErrInvalidIndex indicates a malformed or repeated index definition.
	ErrInvalidIndex = index.ErrInvalid
	// ErrIncompatibleIndex indicates conflicting definitions for the same index ID.
	ErrIncompatibleIndex = errors.New("aether: incompatible index definition")
	// ErrIndexNotReady indicates that the requested definition is absent.
	ErrIndexNotReady = errors.New("aether: index is not built in this commit")
	// ErrUniqueViolation indicates that another primary key owns the unique value.
	ErrUniqueViolation = errors.New("aether: unique index violation")
	// ErrUniqueConflict indicates a uniqueness collision in the merged rows.
	ErrUniqueConflict = errors.New("aether: unique index conflict")
)

// UniqueViolationError identifies the unique index and the two colliding rows.
// Key is the attempted primary key and ExistingKey is the current owner's primary key.
// Both slices are caller-owned and omitted from JSON.
type UniqueViolationError struct {
	TableID     uint32
	IndexID     uint16
	Key         []byte `json:"-"`
	ExistingKey []byte `json:"-"`
}

// Error describes the index without exposing either primary key.
func (e *UniqueViolationError) Error() string {
	return fmt.Sprintf("%s (table %d, index %d)", ErrUniqueViolation, e.TableID, e.IndexID)
}

// Unwrap exposes ErrUniqueViolation for errors.Is.
func (e *UniqueViolationError) Unwrap() error { return ErrUniqueViolation }

func uniqueViolation(d IndexDefinition, key, existing []byte) *UniqueViolationError {
	return &UniqueViolationError{TableID: d.TableID, IndexID: d.IndexID, Key: bytes.Clone(key), ExistingKey: bytes.Clone(existing)}
}

func (t *transaction) indexesFor(id uint32) ([]IndexDefinition, error) {
	if t.noIndexes {
		return nil, nil
	}
	if defs, ok := t.indexes[id]; ok {
		return defs, nil
	}
	if t.indexes == nil {
		if t.tableRoot == (Hash32{}) {
			t.noIndexes = true
			return nil, nil
		}
		root, err := t.base.Borrow(t.tableRoot)
		if err != nil {
			return nil, err
		}
		if bytes.Compare(root.Key(root.Len()-1), []byte{3}) < 0 {
			t.noIndexes = true
			return nil, nil
		}
	}
	defs, err := t.readTableIndexes(id)
	if err != nil {
		return nil, err
	}
	if t.indexes == nil {
		t.indexes = make(map[uint32][]IndexDefinition)
	}
	t.indexes[id] = defs
	return defs, nil
}
func (t *transaction) readTableIndexes(id uint32) ([]IndexDefinition, error) {
	lo := binary.BigEndian.AppendUint32([]byte{3}, id)
	var defs []IndexDefinition
	var bad error
	err := t.rows.Scan(lo, index.NextPrefix(lo), func(e Entry) bool {
		d, err := index.ParseDefinition(t.schema, e.Key, e.Value)
		bad = err
		defs = append(defs, d)
		return err == nil
	})
	if err != nil || bad != nil {
		return nil, errors.Join(err, bad)
	}
	return defs, nil
}
func (t *transaction) invalidateIndexes(id uint32) {
	t.noIndexes = false
	if t.indexes == nil {
		t.indexes = make(map[uint32][]IndexDefinition)
	}
	delete(t.indexes, id)
}

func encodeEntries(t *TableSchema, pk, raw []byte, defs []IndexDefinition) ([]prolly.Mutation, error) {
	if raw == nil {
		return nil, nil
	}
	row, err := record.Parse(t, raw)
	if err != nil {
		return nil, ErrCorrupt
	}
	ms := make([]prolly.Mutation, len(defs))
	for i, d := range defs {
		k, v, err := index.EncodeEntry(d, t, row, pk)
		if err != nil {
			return nil, err
		}
		ms[i] = prolly.Mutation{Key: k, Val: v}
	}
	return ms, nil
}
func (c WriteCollection) maintain(defs []IndexDefinition, primaryKey, raw []byte) error {
	rows := c.tx.rows
	t := c.definition()
	pk := primaryKey[5:]
	old, _, err := rows.Get(primaryKey)
	if err != nil {
		return err
	}
	before, err := encodeEntries(t, pk, old, defs)
	if err != nil {
		return err
	}
	after, err := encodeEntries(t, pk, raw, defs)
	if err != nil {
		return err
	}
	for i, m := range after {
		if before != nil && bytes.Equal(before[i].Key, m.Key) {
			after[i].Key = nil
			before[i].Key = nil
			continue
		}
		if len(m.Val) > 0 {
			prev, ok, err := rows.Get(m.Key)
			if err != nil {
				return err
			}
			if ok && !bytes.Equal(prev, pk) {
				return uniqueViolation(defs[i], pk, prev)
			}
		}
	}
	for _, m := range before {
		if m.Key != nil {
			m.Delete = true
			m.Val = nil
			rows.changes[string(m.Key)] = m
		}
	}
	for _, m := range after {
		if m.Key != nil {
			rows.changes[string(m.Key)] = m
		}
	}
	return nil
}
func checkIndexList(s *Schema, defs []IndexDefinition) error {
	seen := make(map[index.ID]bool, len(defs))
	for _, d := range defs {
		if !index.Valid(d, s.Table(d.TableID)) || seen[index.IDOf(d)] {
			return ErrInvalidIndex
		}
		seen[index.IDOf(d)] = true
	}
	return nil
}
func (t *transaction) indexChanges(ctx context.Context, defs []IndexDefinition, prune bool) (bool, error) {
	if t.closed {
		return false, ErrClosed
	}
	if t.scanning != 0 {
		return false, ErrTxMutateDuringScan
	}
	if err := checkIndexList(t.schema, defs); err != nil {
		return false, err
	}
	if len(defs) == 0 {
		return false, nil
	}
	rows := t.rows
	if rows == nil {
		rows = &transaction{base: t.base, root: t.tableRoot, changes: make(map[string]prolly.Mutation)}
	}
	var prepared map[string]prolly.Mutation
	for _, d := range defs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		k := index.IDOf(d).Prefix(3)
		v := index.DefinitionValue(d)
		found, ok, err := rows.Get(k)
		if err != nil {
			return false, err
		}
		if ok && !bytes.Equal(found, v) {
			return false, ErrIncompatibleIndex
		}
		if ok != prune {
			continue
		}
		if prepared == nil {
			prepared = make(map[string]prolly.Mutation)
		}
		prepared[string(k)] = prolly.Mutation{Key: k, Val: v, Delete: prune}
		var lo, hi []byte
		if prune {
			lo, hi = index.IDOf(d).Bounds()
		} else {
			lo = primary(nil, d.TableID, nil)
			hi = index.NextPrefix(lo)
		}
		table := t.schema.Table(d.TableID)
		var bad error
		err = rows.Scan(lo, hi, func(e Entry) bool {
			if bad = ctx.Err(); bad != nil {
				return false
			}
			if prune {
				prepared[string(e.Key)] = prolly.Mutation{Key: bytes.Clone(e.Key), Delete: true}
				return true
			}
			row, err := record.Parse(table, e.Value)
			if err != nil {
				bad = ErrCorrupt
				return false
			}
			k, v, badEntry := index.EncodeEntry(d, table, row, e.Key[5:])
			if badEntry != nil {
				bad = badEntry
				return false
			}
			if existing, ok := prepared[string(k)]; ok {
				bad = uniqueViolation(d, e.Key[5:], existing.Val)
				return false
			}
			prepared[string(k)] = prolly.Mutation{Key: k, Val: v}
			return true
		})
		if err != nil {
			return false, err
		}
		if bad != nil {
			return false, bad
		}
	}
	if len(prepared) == 0 {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	t.rows = rows
	for k, m := range prepared {
		rows.changes[k] = m
		if m.Key[0] == 3 {
			t.invalidateIndexes(index.ReadID(m.Key).Table)
		}
	}
	return true, nil
}

// EnsureIndexes atomically backfills all missing definitions against the staged rows.
func EnsureIndexes(tx WriteTx, defs []IndexDefinition) error {
	t, ok := tx.(*transaction)
	if !ok {
		return ErrInvalidIndex
	}
	_, err := t.indexChanges(context.Background(), defs, false)
	return err
}

// RegisterSchemaWithIndexes stages a schema and its secondary indexes as a unit.
func RegisterSchemaWithIndexes(tx WriteTx, s Schema, defs []IndexDefinition) error {
	t, ok := tx.(*transaction)
	if !ok {
		return ErrInvalidIndex
	}
	original := *t
	if err := t.SetSchema(s); err != nil {
		return err
	}
	if err := EnsureIndexes(tx, defs); err != nil {
		*t = original
		return err
	}
	return nil
}

// BindWriteTableWithIndexes requires a matching physical schema and built definitions.
func BindWriteTableWithIndexes(tx WriteTx, want *TableSchema, digest Hash32, defs []IndexDefinition) (WriteCollection, error) {
	c, err := BindWriteTable(tx, want, digest)
	if err != nil {
		return c, err
	}
	active, err := c.tx.indexesFor(want.TableID)
	if err != nil {
		return c, err
	}
	for _, d := range defs {
		if !index.Valid(d, want) {
			return c, ErrInvalidIndex
		}
		i := slices.IndexFunc(active, func(a IndexDefinition) bool { return a.IndexID == d.IndexID })
		if i < 0 {
			return c, ErrIndexNotReady
		}
		if !index.Equal(active[i], d) {
			return c, ErrIncompatibleIndex
		}
	}
	return c, nil
}
func (t *transaction) checkStagedSchema(s *Schema) error {
	checked := map[uint32]bool{}
	for _, m := range t.rows.changes {
		id := binary.BigEndian.Uint32(m.Key[1:])
		table := s.Table(id)
		if table == nil && (!m.Delete || m.Key[0] != 1) {
			return ErrIncompatibleSchema
		}
		if !m.Delete {
			switch m.Key[0] {
			case 1:
				if _, err := record.Parse(table, m.Val); err != nil {
					return ErrIncompatibleSchema
				}
			case 2:
			case 3:
				if _, err := index.ParseDefinition(s, m.Key, m.Val); err != nil {
					return ErrIncompatibleSchema
				}
			default:
				return ErrIncompatibleSchema
			}
		}
		if checked[id] {
			continue
		}
		checked[id] = true
		if t.noIndexes {
			continue
		}
		defs, cached := t.indexes[id]
		if !cached {
			var err error
			defs, err = t.readTableIndexes(id)
			if err != nil {
				return err
			}
		}
		for _, d := range defs {
			if !index.Valid(d, table) {
				return ErrIncompatibleSchema
			}
			for _, c := range d.Columns {
				a, b := t.schema.Table(id).Fields[c.FieldID], table.Fields[c.FieldID]
				if a.Type != b.Type || a.Nullable != b.Nullable {
					return ErrIncompatibleSchema
				}
			}
		}
	}
	return nil
}
