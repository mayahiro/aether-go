package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestMergedSearchRowsAndSchemaOnly(t *testing.T) {
	ctx := t.Context()
	db := openV2(t, dst.New(42), "db")
	seedTable(t, db)
	requireOK(t, db.Branch("other", "main"))
	def := directDefinition()
	f := FTSQuery{Field: 6, Text: "東京", K: 8, Definition: &def}
	base := insertRows(t, db, "main", map[string]RecordBuilder{"left": searchRow("東京", 3, nil)})
	_, e := db.ProjectColumnar(ctx, QueryTarget{Commit: base}, 1)
	requireOK(t, e)
	old, e := db.SearchFTS(ctx, QueryTarget{Commit: base}, 1, f)
	requireOK(t, e)
	_, e = db.Update("other", func(tx WriteTx) error {
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		if e = c.Put([]byte("right"), searchRow(strings.Repeat("京都 ", 1024), 99, nil)); e != nil {
			return e
		}
		return c.Put([]byte("right"), searchRow("東京", 2, nil))
	})
	requireOK(t, e)
	head, e := db.Merge("main", "other")
	requireOK(t, e)
	r, e := db.SearchFTS(ctx, QueryTarget{Commit: head}, 1, f)
	requireOK(t, e)
	if len(r.Hits) != 2 || string(r.Hits[0].Key) != "left" || string(r.Hits[1].Key) != "right" || math.Abs(r.Hits[0].Score-math.Log1p(.5/2.5)) > 1e-15 {
		t.Fatal(r)
	}
	again, e := db.SearchFTS(ctx, QueryTarget{Commit: base}, 1, f)
	requireOK(t, e)
	if !reflect.DeepEqual(old, again) {
		t.Fatal(again)
	}
	schema := typedSchema()
	schema.Version++
	schema.Tables[0].Fields = append(schema.Tables[0].Fields, FieldSchema{FieldID: 8, Name: "new", Type: FieldString, Nullable: true})
	changed, e := db.Update("main", func(tx WriteTx) error { return tx.SetSchema(schema) })
	requireOK(t, e)
	_, e = db.ProjectColumnar(ctx, QueryTarget{Commit: changed}, 1)
	requireOK(t, e)
	a, e := db.Aggregate(ctx, QueryTarget{Commit: changed}, 1, AggregateQuery{Where: []Condition{{Field: 8, Op: "is null", Values: nil}}, GroupBy: []uint16{8}, Measures: []Measure{{Op: "count(*)", Field: 0}}})
	requireOK(t, e)
	if len(a.Rows) != 1 || a.Rows[0].Keys[0] != nil || a.Rows[0].Values[0] != uint64(3) {
		t.Fatal(a)
	}
	f.Field = 8
	def.IndexedFTS = []uint16{8}
	r, e = db.SearchFTS(ctx, QueryTarget{Commit: changed}, 1, f)
	requireOK(t, e)
	if len(r.Hits) != 0 {
		t.Fatal(r)
	}
	_, e = db.SearchFTS(ctx, QueryTarget{Commit: base}, 1, f)
	wantErr(t, e, ErrInvalidSearchDefinition)
}
func TestTableDiffBlobAndLastTable(t *testing.T) {
	db := openV2(t, dst.New(1), "db")
	seedTable(t, db)
	ctx := t.Context()
	long := strings.Repeat("京都 ", 1500)
	id := uint32(math.MaxUint32)
	write := func(text string) Hash32 {
		h, e := db.Update("main", func(tx WriteTx) error {
			tab, e := tx.Table(id)
			if e != nil {
				return e
			}
			return tab.Put([]byte("z"), RecordBuilder{Values: []any{text}})
		})
		requireOK(t, e)
		return h
	}
	for _, s := range []string{long, "東京", long} {
		h := write(s)
		target := QueryTarget{Commit: h}
		a, e := db.Aggregate(ctx, target, id, AggregateQuery{Measures: []Measure{{Op: "max", Field: 0}}})
		requireOK(t, e)
		if a.Rows[0].Values[0] != s {
			t.Fatal("stale blob")
		}
		_, e = db.ProjectColumnar(ctx, target, id)
		requireOK(t, e)
	}
}
func TestSearchCloseCancelsAndWaits(t *testing.T) {
	fs := dst.New(5)
	db := openV2(t, fs, "db")
	seedTable(t, db)
	entered, release := make(chan struct{}), make(chan struct{})
	fs.Hook = func(p string) error {
		if p == "derived-before-truncate" {
			close(entered)
			<-release
		}
		return nil
	}
	job := make(chan error, 1)
	go func() { _, e := db.ProjectColumnar(context.Background(), QueryTarget{Branch: "main"}, 1); job <- e }()
	await(t, entered)
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	await(t, db.life.Done())
	select {
	case <-closed:
		t.Fatal("Close passed a live builder")
	default:
	}
	close(release)
	if e := await(t, job); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	requireOK(t, await(t, closed))
}
func TestQueriesWithDeferredIntermediateSchema(t *testing.T) {
	fs := dst.New(2)
	remote := dst.NewRemote()
	src := openV2(t, dst.New(1), "src")
	seedTable(t, src)
	ctx := t.Context()
	_, e := src.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, e)
	db := openV2(t, fs, "db")
	_, e = db.Pull(ctx, remote, "main", SyncOptions{})
	requireOK(t, e)
	schema := typedSchema()
	var mid Hash32
	for i := range 2 {
		schema.Version++
		schema.Tables[0].Fields[i].Deprecated = true
		h, e := src.Update("main", func(tx WriteTx) error { return tx.SetSchema(schema) })
		requireOK(t, e)
		if i == 0 {
			mid = h
		}
	}
	_, e = src.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, e)
	_, e = db.Pull(ctx, remote, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	agg := AggregateQuery{Measures: []Measure{{Op: "count(*)", Field: 0}}}
	r, e := db.Aggregate(ctx, QueryTarget{Branch: "main"}, 1, agg)
	requireOK(t, e)
	if r.Rows[0].Values[0] != uint64(1) {
		t.Fatal(r)
	}
	_, e = db.ProjectColumnar(ctx, QueryTarget{Branch: "main"}, 1)
	requireOK(t, e)
	_, e = db.Compact(ctx, RetentionPolicy{})
	requireOK(t, e)
	v, e := db.current.Load().store.Borrow(mid)
	requireOK(t, e)
	if !db.current.Load().store.Meta.Missing(chunk.Edge{Owner: mid, Role: chunk.SchemaRole}, v.SchemaHash()) {
		t.Fatal("intermediate schema materialized")
	}
	cutParent(t, db, r.Commit, 0)
	r, e = db.Aggregate(ctx, QueryTarget{Commit: r.Commit}, 1, agg)
	requireOK(t, e)
	if r.Rows[0].Values[0] != uint64(1) {
		t.Fatal(r)
	}
}

type mainOnly struct{ FS }

func TestFallbackAndOriginalBytes(t *testing.T) {
	ctx := t.Context()
	fs := dst.New(4)
	src := openV2(t, fs, "data")
	h := seedTable(t, src)
	requireOK(t, src.Close())
	before := fs.Image("data")
	foreign := []byte("separate database")
	fs.Restore("data.derived", foreign)
	for _, backend := range []FS{fs, mainOnly{fs}} {
		db, e := Open("data", &Options{FS: backend})
		requireOK(t, e)
		_, e = db.ProjectColumnar(ctx, QueryTarget{Commit: h}, 1)
		requireOK(t, e)
		requireOK(t, db.Close())
		if !bytes.Equal(before, fs.Image("data")) || !bytes.Equal(foreign, fs.Image("data.derived")) {
			t.Fatal("unexpected file writes")
		}
	}
	path := filepath.Join(t.TempDir(), "one")
	db, e := Open(path, nil)
	requireOK(t, e)
	defer db.Close()
	_, e = db.ProjectColumnar(ctx, QueryTarget{Branch: "main"}, 1)
	wantErr(t, e, ErrUpgradeRequired)
	requireOK(t, db.UpgradeFormat(ctx))
	_, e = db.ProjectColumnar(ctx, QueryTarget{Branch: "main"}, 1)
	wantErr(t, e, ErrTableNotFound)
}

func TestOnlineReplacementRebindsExistingSidecar(t *testing.T) {
	fs := dst.New(17)
	db, e := Open("db", &Options{FS: fs, SearchDefinitions: []SearchDefinition{directDefinition()}})
	requireOK(t, e)
	check := func() uint64 {
		t.Helper()
		raw := fs.Image("db.derived")
		le := binary.LittleEndian
		if le.Uint64(raw[4096+16:]) > le.Uint64(raw[16:]) {
			raw = raw[4096:]
		}
		id, e := fs.InspectOwned(db.file)
		requireOK(t, e)
		if le.Uint64(raw[48:]) != id.File.Device || le.Uint64(raw[56:]) != id.File.Number {
			t.Fatal("stale main file identity", id)
		}
		return id.File.Number
	}
	old := check()
	requireOK(t, db.UpgradeFormat(t.Context()))
	next := check()
	if next == old {
		t.Fatal("upgrade did not replace main")
	}
	requireOK(t, db.Close())
	db, e = Open("db", &Options{FS: fs})
	requireOK(t, e)
	defer db.Close()
	seedTable(t, db)
	_, e = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, e)
	if check() == next {
		t.Fatal("compact did not replace main")
	}
}
