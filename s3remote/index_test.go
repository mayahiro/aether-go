package s3remote

import (
	"errors"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/index"
)

func TestIndexedCandidateAndDeltaPull(t *testing.T) {
	ctx := t.Context()
	b := newTestBucket(t)
	c := bucketClient(t, b.config)
	db, _ := sampleDB(t)
	s := a.Schema{Version: 1, Tables: []a.TableSchema{{TableID: 1, Name: "T", Fields: []a.FieldSchema{{Name: "value", Type: a.FieldBool}}}}}
	d := a.IndexDefinition{TableID: 1, IndexID: 1, Unique: true, Columns: []a.IndexColumn{{FieldID: 0}}}
	first, err := db.Update("main", func(tx a.WriteTx) error {
		if err := a.RegisterSchemaWithIndexes(tx, s, []a.IndexDefinition{d}); err != nil {
			return err
		}
		col, err := tx.Table(1)
		if err != nil {
			return err
		}
		return col.Put([]byte("a"), a.RecordBuilder{Values: []any{true}})
	})
	if err != nil {
		t.Fatal(err)
	}
	src := dst.NewRemote()
	if _, err = db.Push(ctx, src, "main", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	put := func(raw []byte) a.Hash32 {
		t.Helper()
		h := a.Hash32(blake3.Sum256(raw))
		if err := c.PutChunk(ctx, h, raw); err != nil {
			t.Fatal(err)
		}
		return h
	}
	for _, raw := range src.Chunks {
		put(raw)
	}
	cas := func(branch string, head a.Hash32) error {
		_, e := c.CompareAndSwapRef(ctx, branch, a.RefUpdate{NextCommit: &head, Version: "0123456789abcdef0123456789abcdef"})
		return e
	}
	if err = cas("main", first); err != nil {
		t.Fatal(err)
	}
	reader, err := a.Open("replica", &a.Options{FS: dst.New(4)})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	verify := func() {
		t.Helper()
		if _, err := reader.Pull(ctx, c, "main", a.SyncOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := reader.View("main", func(s a.Snapshot) error { return a.VerifyIndexes(ctx, s) }); err != nil {
			t.Fatal(err)
		}
	}
	verify()
	if _, err = db.Update("main", func(tx a.WriteTx) error {
		col, e := tx.Table(1)
		if e != nil {
			return e
		}
		return col.Put([]byte("b"), a.RecordBuilder{Values: []any{false}})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Push(ctx, c, "main", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	verify()
	old := chunk.View(src.Chunks[first])
	root := chunk.View(src.Chunks[old.TableRoot()])
	for _, mode := range []string{"orphan", "syntax", "entryBlob", "definitionBlob"} {
		var entries []chunk.Item
		for i := range root.Len() {
			e := root.Item(i)
			switch {
			case e.Key[0] == 3 && mode == "orphan":
				continue
			case e.Key[0] == 2 && mode == "syntax":
				e.Key = append(index.IDOf(d).Prefix(2), 2)
			case e.Key[0] == 2 && mode == "entryBlob", e.Key[0] == 3 && mode == "definitionBlob":
				e.Hash = a.Hash32{77}
			}
			entries = append(entries, e)
		}
		tr := put(chunk.EncodeTree(0, entries))
		tip := put(chunk.EncodeCommitRoots(old.Root(), tr, old.SchemaHash(), 1, []a.Hash32{first}))
		if e := cas(mode, tip); !errors.Is(e, a.ErrCorrupt) {
			t.Fatal(mode, e)
		}
		requireAbsent(t, c, mode)
	}
}
