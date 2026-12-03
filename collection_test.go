package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func typedSchema() Schema {
	fields := []FieldSchema{{FieldID: 0, Name: "bool", Type: FieldBool}, {FieldID: 1, Name: "int", Type: FieldInt64}, {FieldID: 2, Name: "uint", Type: FieldUint64}, {FieldID: 3, Name: "float", Type: FieldFloat64}, {FieldID: 4, Name: "time", Type: FieldTimestampNS}, {FieldID: 5, Name: "bytes", Type: FieldBytes, Nullable: true}, {FieldID: 6, Name: "text", Type: FieldString, Nullable: true}, {FieldID: 7, Name: "hash", Type: FieldHash32, Nullable: true}}
	return Schema{Version: 1, Tables: []TableSchema{{TableID: 1, Name: "rows", Fields: fields}, {TableID: math.MaxUint32, Name: "last", Fields: []FieldSchema{{FieldID: 0, Name: "v", Type: FieldString, Nullable: true}}}}}
}
func rowValues() RecordBuilder {
	return RecordBuilder{Values: []any{true, int64(-23), uint64(9), math.NaN(), int64(-1), []byte{}, "", [32]byte{42}}}
}
func openV2(t testing.TB, fs FS, name string) *DB {
	t.Helper()
	db, err := Open(name, &Options{FS: fs, FormatVersion: 2, Clock: &dst.Clock{Time: 123}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}
func seedTable(t testing.TB, db *DB) Hash32 {
	t.Helper()
	h, err := db.Update("main", func(tx WriteTx) error {
		if err := tx.SetSchema(typedSchema()); err != nil {
			return err
		}
		c, err := tx.Table(1)
		if err != nil {
			return err
		}
		return c.Put([]byte("k"), rowValues())
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}
func getters(t testing.TB, v RecordView) {
	if b, ok, e := v.Bool(0); !b || !ok || e != nil {
		t.Fatal("bool", e)
	}
	if n, ok, e := v.Int64(1); n != -23 || !ok || e != nil {
		t.Fatal("int", e)
	}
	if n, ok, e := v.Uint64(2); n != 9 || !ok || e != nil {
		t.Fatal("uint", e)
	}
	if x, ok, e := v.Float64(3); !math.IsNaN(x) || !ok || e != nil {
		t.Fatal("float", e)
	}
	if n, ok, e := v.TimestampNS(4); n != -1 || !ok || e != nil {
		t.Fatal("time", e)
	}
	if p, ok, e := v.Bytes(5); len(p) != 0 || !ok || e != nil {
		t.Fatal("bytes", e)
	}
	if s, ok, e := v.String(6); s != "" || !ok || e != nil {
		t.Fatal("string", e)
	}
	if h, ok, e := v.Hash32(7); h != ([32]byte{42}) || !ok || e != nil {
		t.Fatal("hash", e)
	}
}
func BenchmarkRecordRead(b *testing.B) {
	db := openV2(b, dst.New(1), "record")
	s, err := db.SnapshotAt(seedTable(b, db))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	tab, err := s.Table(1)
	if err != nil {
		b.Fatal(err)
	}
	key := []byte("k")
	b.Run("Get", func(b *testing.B) {
		for b.Loop() {
			v, ok, err := tab.Get(key)
			if err != nil || !ok {
				b.Fatal(err)
			}
			getters(b, v)
		}
	})
	b.Run("Scan", func(b *testing.B) {
		for b.Loop() {
			if err := tab.Scan(nil, nil, func(k []byte, v RecordView) bool { getters(b, v); return true }); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReverseScan", func(b *testing.B) {
		for b.Loop() {
			if err := tab.ReverseScan(nil, nil, func(k []byte, v RecordView) bool { getters(b, v); return true }); err != nil {
				b.Fatal(err)
			}
		}
	})
}
func TestCollectionEvolutionAndIsolation(t *testing.T) {
	db := openV2(t, dst.New(4), "data")
	base := seedTable(t, db)
	c0, err := db.SnapshotAt(base)
	requireOK(t, err)
	defer c0.Close()
	tab, err := c0.Table(1)
	requireOK(t, err)
	key := []byte("k")
	alloc := testing.AllocsPerRun(10, func() {
		v, ok, err := tab.Get(key)
		if err != nil || !ok {
			t.Fatal(err)
		}
		getters(t, v)
		err = tab.Scan(nil, nil, func(k []byte, v RecordView) bool { getters(t, v); return true })
		requireOK(t, err)
	})
	if alloc != 0 {
		t.Fatal("record read allocations", alloc)
	}
	schema := typedSchema()
	schema.Version++
	schema.Tables[0].Fields = append(schema.Tables[0].Fields, FieldSchema{FieldID: 8, Name: "extra", Type: FieldString, Nullable: true})
	maxkey := bytes.Repeat([]byte{255}, 2043)
	rawkey := primary(nil, math.MaxUint32, maxkey)
	h, err := db.Update("main", func(tx WriteTx) error {
		if err := tx.SetSchema(schema); err != nil {
			return err
		}
		c, err := tx.Table(math.MaxUint32)
		if err != nil {
			return err
		}
		if err = c.Put(maxkey, RecordBuilder{Values: []any{nil}}); err != nil {
			return err
		}
		if err = tx.Put(nil, []byte{0}); err != nil {
			return err
		}
		return tx.Put(rawkey, []byte{1})
	})
	requireOK(t, err)
	var diffs [][]byte
	for d, err := range db.DiffCommits(base, h) {
		requireOK(t, err)
		diffs = append(diffs, bytes.Clone(d.Key))
	}
	if len(diffs) != 2 || !bytes.Equal(diffs[1], rawkey) {
		t.Fatal("raw diff", len(diffs))
	}
	err = db.View("main", func(s Snapshot) error {
		a, _ := s.Table(1)
		v, ok, err := a.Get(key)
		if !ok || err != nil {
			t.Fatal(err)
		}
		nilField, e := v.IsNull(8)
		if !nilField || e != nil {
			t.Fatal(e)
		}
		_, _, e = v.String(9)
		wantErr(t, e, ErrFieldNotFound)
		b, e := s.Table(math.MaxUint32)
		requireOK(t, e)
		n := 0
		e = b.Scan(nil, nil, func(k []byte, v RecordView) bool {
			n++
			if !bytes.Equal(k, maxkey) {
				t.Fatal("primary")
			}
			return true
		})
		if n != 1 {
			t.Fatal(n)
		}
		return e
	})
	requireOK(t, err)
	requireOK(t, db.BranchAt("fork", base))
	schema.Tables[0].Fields[8].Type = FieldBytes
	_, err = db.Update("fork", func(tx WriteTx) error { return tx.SetSchema(schema) })
	requireOK(t, err)
	_, err = db.Merge("main", "fork")
	wantErr(t, err, ErrIncompatibleSchema)
	for _, change := range []func(*Schema){func(s *Schema) { s.Tables[0].Fields = nil }, func(s *Schema) { s.Tables[0].Fields[0].FieldID = 1 }, func(s *Schema) { s.Tables[0].Name = s.Tables[1].Name }} {
		invalid := typedSchema()
		change(&invalid)
		_, err = db.Update("main", func(tx WriteTx) error { return tx.SetSchema(invalid) })
		wantErr(t, err, ErrInvalidSchema)
	}
}
func TestFormatGenerationExhausted(t *testing.T) {
	fs := dst.New(3)
	db := openTest(t, fs)
	g := db.current.Load()
	oldGen := g.store.Generation
	g.store.Generation = math.MaxUint64
	writes := fs.Writes
	wantErr(t, db.UpgradeFormat(context.Background()), ErrGenerationOverflow)
	if fs.Writes != writes {
		t.Fatal("candidate created after exhaustion")
	}
	g.store.Generation = oldGen
	requireOK(t, db.UpgradeFormat(context.Background()))
	mustPut(t, db, "main", "x", nil)
	g = db.current.Load()
	oldGen = g.store.Generation
	g.store.Generation = math.MaxUint64
	defer func() { g.store.Generation = oldGen }()
	r := dst.NewRemote()
	_, e := db.Push(context.Background(), r, "main", SyncOptions{})
	wantErr(t, e, ErrGenerationOverflow)
	if _, e := r.GetRef(context.Background(), "main"); !errors.Is(e, ErrBranchNotFound) {
		t.Fatal("published ref after exhaustion")
	}
}
func TestFormatUpgradeCrash(t *testing.T) {
	points := []string{"compact-file-before-truncate", "compact-file-before-log", "compact-file-mid-log", "compact-file-after-log", "compact-file-before-super", "compact-file-mid-super", "compact-file-after-super", "compact-file-before-sync", "compact-file-after-sync", "replace-before-rename", "replace-after-rename", "replace-before-target-sync", "replace-after-target-sync", "replace-after-work-sync", "compact-before-publish", "compact-after-publish", "success"}
	for i, point := range points {
		for mode := range 4 {
			fs := dst.New(int64(i*4 + mode))
			opts := &Options{FS: fs}
			db, err := Open("file", opts)
			requireOK(t, err)
			historic := mustPut(t, db, "main", "a", []byte("1"))
			requireOK(t, db.Branch("dev", "main"))
			tip := mustPut(t, db, "main", "b", nil)
			old := fs.Image("file")
			_, err = db.Update("main", func(tx WriteTx) error { return tx.SetSchema(typedSchema()) })
			wantErr(t, err, ErrUpgradeRequired)
			once := false
			fs.Hook = func(p string) error {
				if !once && p == point {
					once = true
					fs.Crash(dst.Mode(mode))
					return dst.ErrInjectedCrash
				}
				return nil
			}
			crash := stopped(func() { requireOK(t, db.UpgradeFormat(context.Background())) })
			if crash != (point != "success") {
				t.Fatal(point, mode)
			}
			fs.Hook = nil
			if !crash {
				fs.Crash(dst.Mode(mode))
			}
			raw := fs.Image("file")
			format := binary.LittleEndian.Uint32(raw[8:])
			other := binary.LittleEndian.Uint32(raw[4104:])
			if format != other || format != 1 && format != 2 {
				t.Fatal("mixed slots", point, mode, format, other)
			}
			if !bytes.Equal(old[storage.DataStart:], raw[storage.DataStart:]) {
				t.Fatal("changed log", point)
			}
			for slot := range 2 {
				f := dst.New(1)
				p := slices.Clone(raw)
				if format == 2 {
					p[slot*storage.BlockSize+104] ^= 1
				}
				f.Restore("db", p)
				d, e := Open("db", &Options{FS: f})
				requireOK(t, e)
				got, _ := d.Head("main")
				dev, _ := d.Head("dev")
				if got != tip || dev != historic {
					t.Fatal(point)
				}
				requireOK(t, d.Close())
			}
		}
	}
}
func TestRowMergeResolver(t *testing.T) {
	db := openV2(t, dst.New(9), "rows")
	h := seedTable(t, db)
	requireOK(t, db.BranchAt("edit", h))
	for i, name := range []string{"main", "edit"} {
		_, e := db.Update(name, func(tx WriteTx) error {
			tab, e := tx.Table(1)
			if e != nil {
				return e
			}
			row := rowValues()
			row.Values[6] = name
			if i == 1 {
				row.Values[5] = bytes.Repeat([]byte{2}, 2100)
			}
			return tab.Put([]byte("k"), row)
		})
		requireOK(t, e)
	}
	calls := 0
	invalid := WithRowResolver(func(c RowConflict) (Resolution, error) { return Resolution{Value: []byte{1}}, nil })
	_, e := db.Merge("main", "edit", invalid)
	wantErr(t, e, ErrInvalidRecord)
	head, e := db.Merge("main", "edit", WithRowResolver(func(c RowConflict) (Resolution, error) {
		calls++
		if c.TableID != 1 || string(c.Key) != "k" || c.BaseSchema.Version != 1 || c.OursSchema.Version != 1 || c.TheirsSchema.Version != 1 {
			t.Fatal("row conflict", c.TableID)
		}
		return Resolution{Value: c.TheirsVal}, nil
	}))
	requireOK(t, e)
	if calls != 1 {
		t.Fatal(calls)
	}
	s, e := db.SnapshotAt(head)
	requireOK(t, e)
	defer s.Close()
	tab, e := s.Table(1)
	requireOK(t, e)
	v, ok, e := tab.Get([]byte("k"))
	if !ok || e != nil {
		t.Fatal(e)
	}
	text, ok, e := v.String(6)
	if text != "edit" || !ok || e != nil {
		t.Fatal(text, e)
	}
}
func TestSchemelessMergeAcrossVersions(t *testing.T) {
	ctx := t.Context()
	fs := dst.New(4)
	db := openV2(t, fs, "db")
	base := mustPut(t, db, "main", "raw", nil)
	for _, branch := range []string{"old", "fork", "ff"} {
		requireOK(t, db.BranchAt(branch, base))
	}
	mustPut(t, db, "fork", "fork", []byte("kept"))
	s := typedSchema()
	s.Version = 2
	_, err := db.Update("old", func(tx WriteTx) error { return tx.SetSchema(s) })
	wantErr(t, err, ErrIncompatibleSchema)
	seedTable(t, db)
	s.Tables[0].Fields[0].Deprecated = true
	tip, err := db.Update("main", func(tx WriteTx) error { return tx.SetSchema(s) })
	requireOK(t, err)
	ff, err := db.Merge("ff", "main", WithFastForward())
	requireOK(t, err)
	if ff != tip {
		t.Fatal("fast-forward", ff)
	}
	r := dst.NewRemote()
	for _, target := range []string{"old", "fork"} {
		before, err := db.Head(target)
		requireOK(t, err)
		h, err := db.Merge(target, "main")
		requireOK(t, err)
		p, err := db.current.Load().store.Borrow(h)
		requireOK(t, err)
		if p.Parent(0) != before || p.Parent(1) != tip {
			t.Fatal("merge parents", target)
		}
		_, err = db.Push(ctx, r, target, SyncOptions{})
		requireOK(t, err)
	}
	requireOK(t, db.Close())
	db, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer db.Close()
	receiver := openV2(t, dst.New(5), "received")
	for _, target := range []string{"old", "fork"} {
		_, err := receiver.Pull(ctx, r, target, SyncOptions{})
		requireOK(t, err)
		for _, d := range []*DB{db, receiver} {
			requireOK(t, d.View(target, func(v Snapshot) error {
				schema, e := v.Schema()
				requireOK(t, e)
				if schema.Version != 2 || !schema.Tables[0].Fields[0].Deprecated {
					t.Fatal("wrong schema")
				}
				tab, e := v.Table(1)
				requireOK(t, e)
				row, ok, e := tab.Get([]byte("k"))
				if !ok || e != nil {
					t.Fatal("row", e)
				}
				getters(t, row)
				if target == "fork" {
					val, ok, e := v.Get([]byte("fork"))
					if !ok || e != nil || string(val) != "kept" {
						t.Fatal("lost fork update", e)
					}
				}
				return nil
			}))
		}
	}
}
func TestSchemelessMerge(t *testing.T) {
	db := openV2(t, dst.New(1), "db")
	h := mustPut(t, db, "main", "k", nil)
	requireOK(t, db.BranchAt("other", h))
	seedTable(t, db)
	mustPut(t, db, "other", "raw", []byte{2})
	merged, err := db.Merge("main", "other")
	requireOK(t, err)
	_, err = db.Compact(context.Background(), RetentionPolicy{})
	requireOK(t, err)
	s, err := db.SnapshotAt(merged)
	requireOK(t, err)
	defer s.Close()
	_, err = s.Table(1)
	requireOK(t, err)
	_, err = db.Compact(context.Background(), RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	_, err = db.SnapshotAt(h)
	wantErr(t, err, ErrCommitNotFound)
	v, err := db.current.Load().store.Lookup(merged)
	if err != nil || v.Kind() != chunk.Commit || v[2] != 2 {
		t.Fatal(err)
	}
	_, err = db.Update("main", func(tx WriteTx) error {
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		return c.Put(nil, RecordBuilder{})
	})
	if !errors.Is(err, ErrInvalidRecord) {
		t.Fatal(err)
	}
}
