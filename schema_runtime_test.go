package aether

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

func phase4History() []Schema {
	t := TableSchema{TableID: 1, Name: "T"}
	for i := range 64 {
		t.Fields = append(t.Fields, FieldSchema{FieldID: uint16(i), Name: fmt.Sprintf("col%d", i), Type: FieldString, Nullable: i > 0})
	}
	a := Schema{Version: 1, Tables: []TableSchema{t}}
	b := a.Clone()
	b.Version++
	b.Tables[0].Fields = append(b.Tables[0].Fields, FieldSchema{FieldID: 64, Name: "last", Type: FieldString, Nullable: true})
	c := b.Clone()
	c.Version++
	c.Tables[0].Fields[1].Deprecated = true
	return []Schema{a, b, c}
}
func TestMigrateThroughHistory(t *testing.T) {
	history := phase4History()
	p := filepath.Join(t.TempDir(), "data")
	db, e := Open(p, &Options{FormatVersion: 2})
	requireOK(t, e)
	ctx := t.Context()
	_, e = MigrateSchema(ctx, db, "main", history[:1])
	requireOK(t, e)
	_, e = db.Update("main", func(tx WriteTx) error {
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		return c.Put([]byte("a"), RecordBuilder{Values: []any{"old", ""}})
	})
	requireOK(t, e)
	_, e = MigrateSchema(ctx, db, "main", history[:2])
	requireOK(t, e)
	db.Close()
	db, e = Open(p, nil)
	requireOK(t, e)
	defer db.Close()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := MigrateSchema(ctx, db, "main", history); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	head, _ := db.Head("main")
	same, e := MigrateSchema(ctx, db, "main", history)
	if e != nil || same != head {
		t.Fatal(same, e)
	}
	s, e := db.SnapshotAt(head)
	requireOK(t, e)
	defer s.Close()
	c, e := BindTable(s, &history[2].Tables[0])
	requireOK(t, e)
	row, ok, e := c.Get([]byte("a"))
	if !ok || e != nil {
		t.Fatal(e)
	}
	if v, ok, _ := row.String(1); !ok || v != "" {
		t.Fatal(v, ok)
	}
	if _, ok, _ := row.String(64); ok {
		t.Fatal("absent 65th slot")
	}
	fork := history[2].Clone()
	fork.Tables[0].Fields[1].Name = "fork"
	if _, e = MigrateSchema(ctx, db, "main", []Schema{history[0], history[1], fork}); !errors.Is(e, ErrIncompatibleSchema) {
		t.Fatal(e)
	}
	_, e = db.Update("main", func(tx WriteTx) error {
		d, _ := SchemaDigest(history[0])
		_, e := BindWriteTable(tx, &history[0].Tables[0], d)
		return e
	})
	if !errors.Is(e, ErrIncompatibleSchema) {
		t.Fatal("obsolete writer", e)
	}
	fresh := openV2(t, dst.New(55), "fresh")
	head, e = MigrateSchema(ctx, fresh, "main", history)
	requireOK(t, e)
	store := fresh.current.Load().store
	for i := 3; i > 0; i-- {
		v, e := store.Lookup(head)
		requireOK(t, e)
		d, _ := SchemaDigest(history[i-1])
		if v.SchemaHash() != d {
			t.Fatal(i)
		}
		if i > 1 {
			head = v.Parent(0)
		} else if v.Len() != 0 {
			t.Fatal("extra commit")
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, e = MigrateSchema(canceled, db, "main", history); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

func TestMigrationFormatAndNilModel(t *testing.T) {
	h := phase4History()
	db, e := Open("db", &Options{FS: dst.New(51)})
	requireOK(t, e)
	defer db.Close()
	if _, e = MigrateSchema(t.Context(), db, "main", h); !errors.Is(e, ErrUpgradeRequired) {
		t.Fatal(e)
	}
	var model *StaticEmbedder
	if model.Hash() != (Hash32{}) || model.Dimension() != 0 || model.Embed("text") != nil {
		t.Fatal("nil model")
	}
}

func TestBoundTableLocalScan(t *testing.T) {
	history := phase4History()[:1]
	db := openV2(t, dst.New(72), "db")
	head, err := MigrateSchema(t.Context(), db, "main", history)
	requireOK(t, err)
	snap, err := db.SnapshotAt(head)
	requireOK(t, err)
	defer snap.Close()
	stats := db.analytics.tableStats(1)
	scan := func(reader Snapshot, want uint64) {
		t.Helper()
		c, err := BindTable(reader, &history[0].Tables[0])
		requireOK(t, err)
		requireOK(t, c.Scan(nil, nil, func([]byte, RecordView) bool { return true }))
		if n := stats.scans.Load(); n != want {
			t.Fatalf("observed %d native scans, want %d", n, want)
		}
	}
	scan(snap, 1)
	scan(struct{ Snapshot }{snap}, 1)
	requireOK(t, db.Close())
	scan(snap, 1)
}
