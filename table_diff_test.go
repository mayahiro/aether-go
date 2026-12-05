package aether

import (
	"context"
	"errors"
	"iter"
	"math"
	"path/filepath"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func oneDiffError[T any](t *testing.T, seq iter.Seq2[T, error], want error) {
	t.Helper()
	count := 0
	for _, err := range seq {
		count++
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	if count != 1 {
		t.Fatal("error count", count)
	}
}
func TestTableDiffGenerationAndEvolution(t *testing.T) {
	db := openNamed(t, dst.New(10), "db")
	schema := Schema{Version: 1, Tables: []TableSchema{{TableID: 1, Name: "first", Fields: []FieldSchema{{FieldID: 0, Name: "v", Type: FieldInt64}}}}}
	h, err := db.Update("main", func(tx WriteTx) error {
		if e := tx.SetSchema(schema); e != nil {
			return e
		}
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		return c.Put([]byte("x"), RecordBuilder{Values: []any{int64(1)}})
	})
	requireOK(t, err)
	requireOK(t, db.Branch("other", "main"))
	schema.Version++
	schema.Tables[0].Fields = append(schema.Tables[0].Fields, FieldSchema{FieldID: 1, Name: "extra", Type: FieldString, Nullable: true})
	schema.Tables = append(schema.Tables, TableSchema{TableID: math.MaxUint32, Name: "last", Fields: []FieldSchema{{FieldID: 0, Name: "str", Type: FieldString}}})
	next, err := db.Update("main", func(tx WriteTx) error {
		if e := tx.SetSchema(schema); e != nil {
			return e
		}
		for _, id := range []uint32{1, math.MaxUint32} {
			c, e := tx.Table(id)
			if e != nil {
				return e
			}
			vals := []any{int64(2), "abc"}
			if id > 1 {
				vals = []any{"last"}
			}
			if e = c.Put([]byte("x"), RecordBuilder{Values: vals}); e != nil {
				return e
			}
		}
		return nil
	})
	requireOK(t, err)
	for i, pair := range [][2]Hash32{{h, next}, {next, h}} {
		n := 0
		for v, e := range db.DiffTableCommits(t.Context(), math.MaxUint32, pair[0], pair[1]) {
			requireOK(t, e)
			n++
			if v.Op != []DiffOp{DiffAdd, DiffDelete}[i] || string(v.Key) != "x" {
				t.Fatal(v)
			}
		}
		if n != 1 {
			t.Fatal(n)
		}
	}
	view := func(k string, r RecordView) RecordView { return r }
	want := schema.Clone().Tables[0]
	seq := TypedDiffCommits[string](t.Context(), db, &want, view, h, next)
	want.Fields[1].Type = FieldInt64
	n := 0
	for d, e := range seq {
		requireOK(t, e)
		n++
		_, ok, e := d.Old.String(1)
		if ok || e != nil {
			t.Fatal(ok, e)
		}
		s, ok, e := d.New.String(1)
		if !ok || s != "abc" || e != nil {
			t.Fatal(s, ok, e)
		}
	}
	if n != 1 {
		t.Fatal(n)
	}
	requireOK(t, db.BranchAt("schema-only", h))
	sameRoot, e := db.Update("schema-only", func(tx WriteTx) error { return tx.SetSchema(schema) })
	requireOK(t, e)
	right := schema.Clone()
	right.Tables[0].Fields[1].Type = FieldInt64
	r, e := db.Update("other", func(tx WriteTx) error { return tx.SetSchema(right) })
	requireOK(t, e)
	left, e := db.Update("main", func(tx WriteTx) error { return nil })
	requireOK(t, e)
	for _, end := range []Hash32{left, next, sameRoot} {
		oneDiffError(t, db.DiffTableCommits(t.Context(), 1, end, r), ErrIncompatibleSchema)
	}
	short := schema.Tables[0]
	short.Fields = short.Fields[:1]
	oneDiffError(t, TypedDiffCommits[string](t.Context(), db, &short, view, sameRoot, r), ErrIncompatibleSchema)
	oneDiffError(t, db.DiffTableCommits(t.Context(), 99, h, h), ErrTableNotFound)
	oneDiffError(t, db.DiffTableCommits(t.Context(), 1, Hash32{}, h), ErrCommitNotFound)
	oneDiffError(t, db.DiffTableBranches(nil, 1, "main", "main"), ErrInvalidQuery)
	var ro *ReadOnlyDB
	oneDiffError(t, ro.DiffCommits(nil, h, h), ErrInvalidQuery)
	for _, src := range []DiffSource{nil, (*DB)(nil), ro} {
		oneDiffError(t, TypedDiffBranches[string](t.Context(), src, &short, view, "main", "main"), ErrInvalidQuery)
	}
	oneDiffError(t, TypedDiffCommits[string](t.Context(), db, nil, view, h, h), ErrInvalidSchema)
	oneDiffError(t, TypedDiffCommits[string, RecordView](t.Context(), db, &short, nil, h, h), ErrInvalidQuery)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	oneDiffError(t, db.DiffTableCommits(ctx, 1, h, h), context.Canceled)
	gen := db.current.Load()
	refs := gen.refs.Load()
	rows := db.DiffTableBranches(t.Context(), 1, "main", "main")
	if gen.refs.Load() != refs {
		t.Fatal("unstarted generation")
	}
	for range rows {
		t.Fatal("same branch differs")
	}
	for d, e := range db.DiffTableCommits(t.Context(), 1, h, next) {
		requireOK(t, e)
		if !d.HasNew {
			t.Fatal(d)
		}
		_, e = db.Compact(t.Context(), RetentionPolicy{})
		requireOK(t, e)
		break
	}
	if gen.refs.Load() != 0 {
		t.Fatal("retired generation retained", gen.refs.Load())
	}
}

func TestTableDiffAdjacentDeferredLeaf(t *testing.T) {
	f := newCacheFixture(t)
	schema := Schema{Version: 1}
	for id := uint32(1); id <= 2; id++ {
		schema.Tables = append(schema.Tables, TableSchema{TableID: id, Name: string(rune('a' + id)), Fields: []FieldSchema{{Name: "v", Type: FieldString}}})
	}
	def, e := chunk.EncodeSchema(schema)
	requireOK(t, e)
	sh := f.object(t, def, true)
	var entries []chunk.Item
	for i, table := range schema.Tables {
		k := primary(nil, table.TableID, []byte("key"))
		raw, e := (RecordBuilder{Values: []any{"value"}}).Encode(&table)
		requireOK(t, e)
		id := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: k, Val: raw}}), i == 0)
		entries = append(entries, chunk.Item{Key: k, Hash: id, Count: 1})
	}
	root := f.object(t, chunk.EncodeTree(1, entries), true)
	old := f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, sh, 1, nil), true)
	next := f.object(t, chunk.EncodeCommitRoots(Hash32{}, root, sh, 2, []Hash32{old}), true)
	f.install(t, next)
	f.remote.Before = func(string) error { return ErrRemoteUnavailable }
	rows, fail := 0, 0
	for d, e := range f.db.DiffTableCommits(t.Context(), 1, old, next) {
		if e != nil {
			wantErr(t, e, ErrRemoteUnavailable)
			fail++
			continue
		}
		rows++
		if string(d.Key) != "key" {
			t.Fatal(d)
		}
	}
	if rows != 1 || fail != 1 {
		t.Fatal(rows, fail)
	}
	f.remote.Before = nil
	n := 0
	for _, e := range f.db.DiffTableCommits(t.Context(), 1, old, next) {
		requireOK(t, e)
		n++
	}
	if n != 1 {
		t.Fatal(n)
	}
}

func TestTableDiffBranchRaceAndIteratorReuse(t *testing.T) {
	db := openNamed(t, dst.New(9), "db")
	head := seedTable(t, db)
	requireOK(t, db.BranchAt("old", head))
	change := func(n int64) error {
		_, e := db.Update("main", func(tx WriteTx) error {
			c, e := tx.Table(math.MaxUint32)
			if e != nil {
				return e
			}
			return c.Put([]byte("k"), RecordBuilder{Values: []any{string(rune('a' + n))}})
		})
		return e
	}
	seq := db.DiffTableBranches(t.Context(), math.MaxUint32, "main", "main")
	done := make(chan error, 1)
	go func() {
		for i := range 40 {
			if e := change(int64(i)); e != nil {
				done <- e
				return
			}
		}
		done <- nil
	}()
	for range 100 {
		for d, e := range seq {
			t.Fatal(d, e)
		}
	}
	requireOK(t, await(t, done))
	g := db.current.Load()
	refs := g.refs.Load()
	rows := db.DiffTableBranches(t.Context(), math.MaxUint32, "old", "main")
	assertRow := func() {
		n := 0
		for _, e := range rows {
			requireOK(t, e)
			n++
		}
		if n != 1 {
			t.Fatal(n)
		}
	}
	assertRow()
	func() {
		defer func() {
			if recover() != "stop" {
				t.Fatal("missing callback panic")
			}
		}()
		for range rows {
			panic("stop")
		}
	}()
	if g.refs.Load() != refs {
		t.Fatal("leaked reference after panic")
	}
	requireOK(t, change(1))
	assertRow()
}

func verifyDiffContext[T any](t *testing.T, rows func(context.Context) iter.Seq2[T, error]) {
	t.Helper()
	oneDiffError(t, rows(nil), ErrInvalidQuery)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	oneDiffError(t, rows(ctx), context.Canceled)
	for _, after := range []int{1, 2} {
		for _, stop := range []bool{false, true} {
			ctx, cancel := context.WithCancel(t.Context())
			count, failures := 0, 0
			for _, err := range rows(ctx) {
				if err != nil {
					wantErr(t, err, context.Canceled)
					failures++
					continue
				}
				count++
				if count == after {
					cancel()
					if stop {
						break
					}
				}
			}
			cancel()
			if count != after || stop && failures != 0 || !stop && failures != 1 {
				t.Fatalf("after=%d stop=%t rows=%d errors=%d", after, stop, count, failures)
			}
		}
	}
}

func TestTableDiffContextOnFullAndPartialSources(t *testing.T) {
	for _, partial := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "database")
		remote := dst.NewRemote()
		db, err := Open(path, &Options{Remote: remote})
		requireOK(t, err)
		t.Cleanup(func() { db.Close() })
		f := cacheFixture{db: db, remote: remote, b: newReceived(db.current.Load().store)}
		table := TableSchema{TableID: 1, Name: "rows", Fields: []FieldSchema{{Name: "v", Type: FieldInt64}}}
		sh := f.schema(t, table.Name, FieldInt64, true)
		var raw Hash32
		if partial {
			blob := f.object(t, chunk.EncodeBlob(blobValue), false)
			raw = f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x"), Hash: blob}}), true)
		}
		value, err := (RecordBuilder{Values: []any{int64(42)}}).Encode(&table)
		requireOK(t, err)
		tree := f.object(t, chunk.EncodeTree(0, []chunk.Item{
			{Key: primary(nil, 1, []byte("a")), Val: value},
			{Key: primary(nil, 1, []byte("b")), Val: value},
		}), true)
		old := f.object(t, chunk.EncodeCommitRoots(raw, Hash32{}, sh, 1, nil), true)
		head := f.object(t, chunk.EncodeCommitRoots(raw, tree, sh, 2, []Hash32{old}), true)
		f.install(t, head, old)
		verify := func(src DiffSource) {
			t.Helper()
			if (src.diffDB().current.Load().store.Flags&1 != 0) != partial {
				t.Fatal("partial status", partial)
			}
			view := func(_ string, r RecordView) RecordView { return r }
			verifyDiffContext(t, func(ctx context.Context) iter.Seq2[TableDiffEntry, error] {
				return src.DiffTableCommits(ctx, 1, old, head)
			})
			verifyDiffContext(t, func(ctx context.Context) iter.Seq2[TableDiffEntry, error] {
				return src.DiffTableBranches(ctx, 1, "branch0", "main")
			})
			verifyDiffContext(t, func(ctx context.Context) iter.Seq2[TypedDiffEntry[string, RecordView], error] {
				return TypedDiffCommits[string](ctx, src, &table, view, old, head)
			})
			verifyDiffContext(t, func(ctx context.Context) iter.Seq2[TypedDiffEntry[string, RecordView], error] {
				return TypedDiffBranches[string](ctx, src, &table, view, "branch0", "main")
			})
		}
		verify(db)
		requireOK(t, db.Close())
		ro, err := OpenReadOnly(path)
		requireOK(t, err)
		verify(ro)
		requireOK(t, ro.Close())
		if len(remote.Gets) != 0 {
			t.Fatal("table diff fetched the unrelated raw blob")
		}
	}
}
