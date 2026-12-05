package aether

import (
	"bytes"
	"context"
	"iter"
	"math"
	"slices"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
)

// TableDiffEntry borrows a physical key and its decoded rows until yield returns.
type TableDiffEntry struct {
	Op             DiffOp
	Key            []byte
	Old, New       RecordView
	HasOld, HasNew bool
}

// TypedDiffEntry borrows its key and typed rows until yield returns. Copy a row to retain it.
type TypedDiffEntry[K ~string, V any] struct {
	Op             DiffOp
	Key            K
	Old, New       V
	HasOld, HasNew bool
}

// DiffSource supplies a single generation for a typed table diff.
type DiffSource interface {
	DiffTableCommits(context.Context, uint32, Hash32, Hash32) iter.Seq2[TableDiffEntry, error]
	DiffTableBranches(context.Context, uint32, string, string) iter.Seq2[TableDiffEntry, error]
	diffDB() *DB
}

func (db *DB) diffDB() *DB { return db }
func (r *ReadOnlyDB) diffDB() *DB {
	if r == nil {
		return nil
	}
	return r.db
}

// DiffTableCommits compares one table. Both endpoints must be local commits or declared missing parents in the starting generation.
func (db *DB) DiffTableCommits(ctx context.Context, id uint32, from, to Hash32) iter.Seq2[TableDiffEntry, error] {
	return db.tableDiff(ctx, id, nil, commitEnds(from, to))
}

// DiffTableBranches resolves both heads in one generation and returns changed rows in key order.
func (db *DB) DiffTableBranches(ctx context.Context, id uint32, from, to string) iter.Seq2[TableDiffEntry, error] {
	return db.tableDiff(ctx, id, nil, branchEnds(from, to))
}

// DiffTableCommits compares local commits or declared missing parents in the starting generation.
func (r *ReadOnlyDB) DiffTableCommits(ctx context.Context, id uint32, from, to Hash32) iter.Seq2[TableDiffEntry, error] {
	return r.diffDB().DiffTableCommits(ctx, id, from, to)
}

// DiffTableBranches compares one table in the named branch heads.
func (r *ReadOnlyDB) DiffTableBranches(ctx context.Context, id uint32, from, to string) iter.Seq2[TableDiffEntry, error] {
	return r.diffDB().DiffTableBranches(ctx, id, from, to)
}

func compatibleTables(a, b *TableSchema) bool {
	if a.TableID != b.TableID || a.Name != b.Name {
		return false
	}
	if len(a.Fields) > len(b.Fields) {
		a, b = b, a
	}
	for i, f := range a.Fields {
		f.Deprecated = b.Fields[i].Deprecated
		if f != b.Fields[i] {
			return false
		}
	}
	for _, f := range b.Fields[len(a.Fields):] {
		if !f.Nullable {
			return false
		}
	}
	return true
}

type diffSide struct {
	table *TableSchema
	root  Hash32
}

func (s diffSide) row(r prolly.Reader, want *TableSchema, raw []byte, blob bool) (RecordView, error) {
	if blob {
		if len(raw) != len(Hash32{}) {
			return RecordView{}, ErrCorrupt
		}
		v, e := r.Borrow(Hash32(raw))
		if e != nil {
			return RecordView{}, e
		}
		if v.Kind() != chunk.Blob {
			return RecordView{}, ErrCorrupt
		}
		raw = v.Payload()
	}
	row, e := record.Parse(s.table, raw)
	if e == nil && want != nil && len(s.table.Fields) < len(want.Fields) {
		row, e = record.Parse(want, raw)
	}
	if e != nil {
		return RecordView{}, ErrCorrupt
	}
	return row, nil
}
func (db *DB) tableDiff(ctx context.Context, id uint32, want *TableSchema, ends diffEnds) iter.Seq2[TableDiffEntry, error] {
	if id == 0 {
		ends = func(*generation) (Hash32, Hash32, error) { return Hash32{}, Hash32{}, ErrTableNotFound }
	}
	return diffSequence(ctx, db, ends, func(r prolly.Reader, commits [2]chunk.View, emit func(TableDiffEntry) bool) error {
		var sides [2]diffSide
		for i, c := range commits {
			if c == nil {
				continue
			}
			schema, e := loadSchema(r, c.SchemaHash())
			if e != nil {
				return e
			}
			if t := schema.Table(id); t != nil {
				if want != nil && !compatibleTables(t, want) {
					return ErrIncompatibleSchema
				}
				sides[i] = diffSide{t, c.TableRoot()}
			}
		}
		a, b := sides[0], sides[1]
		if a.table == nil && b.table == nil {
			return ErrTableNotFound
		}
		if a.table != nil && b.table != nil && !compatibleTables(a.table, b.table) {
			return ErrIncompatibleSchema
		}
		lo := primary(nil, id, nil)
		hi := []byte{2}
		if id < math.MaxUint32 {
			hi = primary(nil, id+1, nil)
		}
		for x, e := range prolly.DiffRange(r, r, a.root, b.root, lo, hi) {
			if e != nil {
				return e
			}
			if len(x.Key) < 6 || !bytes.HasPrefix(x.Key, lo) {
				return ErrCorrupt
			}
			d := TableDiffEntry{Op: x.Op, Key: x.Key[5:], HasOld: x.Op != DiffAdd, HasNew: x.Op != DiffDelete}
			if d.HasOld {
				d.Old, e = a.row(r, want, x.OldVal, x.OldIsBlob)
				if e != nil {
					return e
				}
			}
			if d.HasNew {
				d.New, e = b.row(r, want, x.NewVal, x.NewIsBlob)
				if e != nil {
					return e
				}
			}
			if !emit(d) {
				break
			}
		}
		return nil
	})
}

// TypedDiffCommits compares committed rows with a generated table definition and view constructor.
func TypedDiffCommits[K ~string, V any](ctx context.Context, src DiffSource, want *TableSchema, view func(string, RecordView) V, from, to Hash32) iter.Seq2[TypedDiffEntry[K, V], error] {
	return typedDiff[K](ctx, src, want, view, commitEnds(from, to))
}

// TypedDiffBranches compares branch heads with a generated table definition and view constructor.
func TypedDiffBranches[K ~string, V any](ctx context.Context, src DiffSource, want *TableSchema, view func(string, RecordView) V, from, to string) iter.Seq2[TypedDiffEntry[K, V], error] {
	return typedDiff[K](ctx, src, want, view, branchEnds(from, to))
}
func errorSequence[T any](err error) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) { var zero T; yield(zero, err) }
}
func typedDiff[K ~string, V any](ctx context.Context, src DiffSource, want *TableSchema, view func(string, RecordView) V, ends diffEnds) iter.Seq2[TypedDiffEntry[K, V], error] {
	if ctx == nil || src == nil || src.diffDB() == nil || view == nil {
		return errorSequence[TypedDiffEntry[K, V]](ErrInvalidQuery)
	}
	if want == nil {
		return errorSequence[TypedDiffEntry[K, V]](ErrInvalidSchema)
	}
	t := *want
	t.Fields = slices.Clone(t.Fields)
	if _, e := record.Encode(Schema{Version: 1, Tables: []TableSchema{t}}); e != nil {
		return errorSequence[TypedDiffEntry[K, V]](ErrInvalidSchema)
	}
	seq := src.diffDB().tableDiff(ctx, t.TableID, &t, ends)
	return func(yield func(TypedDiffEntry[K, V], error) bool) {
		for d, e := range seq {
			if e != nil {
				yield(TypedDiffEntry[K, V]{}, e)
				return
			}
			k := borrowedKey(d.Key)
			v := TypedDiffEntry[K, V]{Op: d.Op, Key: K(k), HasOld: d.HasOld, HasNew: d.HasNew}
			if d.HasOld {
				v.Old = view(k, d.Old)
			}
			if d.HasNew {
				v.New = view(k, d.New)
			}
			if !yield(v, nil) {
				return
			}
		}
	}
}
