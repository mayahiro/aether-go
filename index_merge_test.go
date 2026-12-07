package aether

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func seedIndexes(t *testing.T, db *DB, s Schema, defs []IndexDefinition) Hash32 {
	t.Helper()
	h, err := db.Update("main", func(tx WriteTx) error { return RegisterSchemaWithIndexes(tx, s, defs) })
	requireOK(t, err)
	return h
}
func indexUpdate(t *testing.T, db *DB, branch string, fn func(WriteTx) error) Hash32 {
	t.Helper()
	h, err := db.Update(branch, fn)
	requireOK(t, err)
	return h
}
func TestMergeSecondaryIndexes(t *testing.T) {
	s := secondarySchema(FieldString)
	defs := []IndexDefinition{secondaryDef(1, true, false), secondaryDef(2, false, true)}
	db := openNamed(t, dst.New(6), "merge")
	seedIndexes(t, db, s, defs)
	indexUpdate(t, db, "main", func(tx WriteTx) error { requireOK(t, putIndexed(tx, "z", "one")); return putIndexed(tx, "a", "two") })
	requireOK(t, db.Branch("other", "main"))
	indexUpdate(t, db, "main", func(tx WriteTx) error { return putIndexed(tx, "k", "ours") })
	indexUpdate(t, db, "other", func(tx WriteTx) error {
		c, _ := tx.Table(1)
		requireOK(t, c.Delete([]byte("z")))
		requireOK(t, putIndexed(tx, "a", "one"))
		return putIndexed(tx, "z", "two")
	})
	_, err := db.Merge("main", "other")
	requireOK(t, err)
	verifyHead(t, db)
	requireOK(t, db.Branch("diff", "main"))
	indexUpdate(t, db, "main", func(tx WriteTx) error {
		requireOK(t, putIndexed(tx, "a", "oursRow"))
		return putIndexed(tx, "w", "dup")
	})
	indexUpdate(t, db, "diff", func(tx WriteTx) error {
		requireOK(t, putIndexed(tx, "a", "theirsRow"))
		return putIndexed(tx, "v", "dup")
	})
	_, err = db.Merge("main", "diff")
	var conflict *MergeConflictError
	if !errors.As(err, &conflict) {
		t.Fatal("row before uniqueness", err)
	}
	calls := 0
	resolve := WithRowResolver(func(r RowConflict) (Resolution, error) {
		calls++
		if r.TableID != 1 || string(r.Key) != "a" {
			t.Fatalf("non-row conflict %v", r)
		}
		return Resolution{Value: r.TheirsVal}, nil
	})
	_, err = db.Merge("main", "diff", resolve)
	wantErr(t, err, ErrUniqueConflict)
	indexUpdate(t, db, "main", func(tx WriteTx) error { return putIndexed(tx, "w", nil) })
	_, err = db.Merge("main", "diff", resolve)
	requireOK(t, err)
	if calls != 2 {
		t.Fatal(calls)
	}
	verifyHead(t, db)
	requireOK(t, db.Branch("retired", "main"))
	_, err = PruneIndexes(t.Context(), db, "retired", defs[:1])
	requireOK(t, err)
	indexUpdate(t, db, "main", func(tx WriteTx) error { return putIndexed(tx, "x", "new") })
	_, err = db.Merge("main", "retired")
	requireOK(t, err)
	verifyHead(t, db)
	requireOK(t, db.View("main", func(snap Snapshot) error {
		_, e := BindIndex[string](snap, &s.Tables[0], defs[0], keyView).Count()
		wantErr(t, e, ErrIndexNotReady)
		return nil
	}))
}
func TestMergeNewIndexAndUnindexedBlob(t *testing.T) {
	s := secondarySchema(FieldString)
	s.Tables = append(s.Tables, TableSchema{TableID: 2, Name: "Media", Fields: []FieldSchema{{Name: "blob", Type: FieldBytes}}})
	src := openNamed(t, dst.New(41), "source")
	seedIndexes(t, src, s, nil)
	requireOK(t, src.Branch("incoming", "main"))
	indexUpdate(t, src, "main", func(tx WriteTx) error { return putIndexed(tx, "local", "local") })
	v2 := s.Clone()
	v2.Version++
	v2.Tables[0].Fields = append(v2.Tables[0].Fields, FieldSchema{FieldID: 2, Type: FieldString, Name: "extra", Nullable: true})
	d := secondaryDef(1, false, true)
	d.Columns[0].FieldID = 2
	payload := bytes.Repeat([]byte("media"), 800)
	indexUpdate(t, src, "incoming", func(tx WriteTx) error {
		requireOK(t, RegisterSchemaWithIndexes(tx, v2, []IndexDefinition{d}))
		c, _ := tx.Table(1)
		requireOK(t, c.Put([]byte("remote"), RecordBuilder{Values: []any{"remote", nil, "data"}}))
		b, _ := tx.Table(2)
		return b.Put([]byte("media"), RecordBuilder{Values: []any{payload}})
	})
	remote := dst.NewRemote()
	for _, branch := range []string{"main", "incoming"} {
		_, err := src.Push(t.Context(), remote, branch, SyncOptions{})
		requireOK(t, err)
	}
	local := openNamed(t, dst.New(42), "partial")
	_, err := local.Pull(t.Context(), remote, "main", SyncOptions{})
	requireOK(t, err)
	_, err = local.Pull(t.Context(), remote, "incoming", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	raw, err := (RecordBuilder{Values: []any{payload}}).Encode(&s.Tables[1])
	requireOK(t, err)
	blob := Hash32(blake3.Sum256(chunk.EncodeBlob(raw)))
	requireOK(t, local.View("incoming", func(snap Snapshot) error { return VerifyIndexes(t.Context(), snap) }))
	requireOK(t, local.FlushCache(t.Context()))
	if remote.Gets[blob] != 0 {
		t.Fatal("index verification read unindexed blob")
	}
	_, err = local.Merge("main", "incoming")
	requireOK(t, err)
	verifyHead(t, local)
	requireOK(t, local.View("main", func(snap Snapshot) error {
		q := BindIndex[string](snap, &v2.Tables[0], d, keyView)
		n, e := q.IsNull().Count()
		if n != 1 || e != nil {
			t.Fatal(n, e)
		}
		n, e = q.EQ("data").Count()
		if n != 1 || e != nil {
			t.Fatal(n, e)
		}
		return nil
	}))
	if remote.Gets[blob] != 0 || !local.current.Load().store.Meta.Target(blob) {
		t.Fatal("unindexed Blob was expanded")
	}
}
func TestIndexConflictRetention(t *testing.T) {
	for _, mode := range []string{"unique", "unique-push", "unique-sync", "definitions", "base-definition"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			unique := strings.HasPrefix(mode, "unique")
			r := dst.NewRemote()
			src := openNamed(t, dst.New(11), "src")
			fs := dst.New(12)
			local := openNamed(t, fs, "local")
			s := secondarySchema(FieldString)
			a := secondaryDef(1, true, false)
			b := secondaryDef(1, false, true)
			var defs []IndexDefinition
			if mode != "definitions" {
				defs = []IndexDefinition{a}
			}
			seedIndexes(t, src, s, defs)
			_, err := src.Push(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			_, err = local.Pull(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			localHead := indexUpdate(t, local, "main", func(tx WriteTx) error {
				if mode == "definitions" {
					requireOK(t, EnsureIndexes(tx, []IndexDefinition{a}))
				}
				if !unique {
					requireOK(t, putIndexed(tx, "row", "ours"))
				}
				return putIndexed(tx, "local", "dup")
			})
			if mode == "base-definition" {
				_, err = PruneIndexes(ctx, src, "main", []IndexDefinition{a})
				requireOK(t, err)
			}
			indexUpdate(t, src, "main", func(tx WriteTx) error {
				if !unique {
					requireOK(t, EnsureIndexes(tx, []IndexDefinition{b}))
					requireOK(t, putIndexed(tx, "row", "theirs"))
				}
				return putIndexed(tx, "remote", "dup")
			})
			_, err = src.Push(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			_, err = local.Pull(ctx, r, "main", SyncOptions{})
			want := ErrUniqueConflict
			if !unique {
				want = ErrIncompatibleIndex
			}
			wantErr(t, err, want)
			h, _ := local.Head("main")
			if h != localHead {
				t.Fatal("head moved")
			}
			_, err = local.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
			requireOK(t, err)
			requireOK(t, local.Close())
			again, err := Open("local", &Options{FS: fs})
			requireOK(t, err)
			defer again.Close()
			pairs, err := again.Conflicts("main")
			requireOK(t, err)
			if len(pairs) != 1 {
				t.Fatal(pairs)
			}
			if mode == "base-definition" {
				_, err = again.ResolveConflict(ctx, pairs[0])
				wantErr(t, err, ErrIncompatibleIndex)
				return
			}
			if mode == "definitions" {
				_, err = PruneIndexes(ctx, again, "main", []IndexDefinition{a})
				requireOK(t, err)
			}
			indexUpdate(t, again, "main", func(tx WriteTx) error { return putIndexed(tx, "local", "fixed") })
			switch mode {
			case "unique-push":
				_, err = again.Push(ctx, r, "main", SyncOptions{})
			case "unique-sync":
				_, err = again.Sync(ctx, r, "main", SyncOptions{})
			default:
				_, err = again.ResolveConflict(ctx, pairs[0], WithRowResolver(func(r RowConflict) (Resolution, error) { return Resolution{Value: r.OursVal}, nil }))
			}
			requireOK(t, err)
			pairs, err = again.Conflicts("main")
			if len(pairs) != 0 || err != nil {
				t.Fatal(pairs, err)
			}
			verifyHead(t, again)
		})
	}
}
func TestIndexBatchRetry(t *testing.T) {
	db, err := Open("batch", &Options{FS: dst.New(1), MaxBatchSize: 2, MaxBatchDelay: time.Hour})
	requireOK(t, err)
	defer db.Close()
	seedIndexes(t, db, secondarySchema(FieldString), []IndexDefinition{secondaryDef(1, true, false)})
	first := submitBatch(db, t.Context(), func(tx WriteTx) error { return putIndexed(tx, "a", "one") })
	awaitQueued(t, db, 1)
	second := submitBatch(db, t.Context(), func(tx WriteTx) error { return putIndexed(tx, "b", "one") })
	requireOK(t, (<-first).err)
	wantErr(t, (<-second).err, ErrUniqueViolation)
	verifyHead(t, db)
	requireOK(t, db.View("main", func(s Snapshot) error {
		c, _ := s.Table(1)
		_, a, _ := c.Get([]byte("a"))
		_, b, _ := c.Get([]byte("b"))
		if !a || b {
			t.Fatal(a, b)
		}
		return nil
	}))
}

func TestIndexCrashRecovery(t *testing.T) {
	fs := dst.New(55)
	s := secondarySchema(FieldString)
	d := secondaryDef(1, true, false)
	db := openNamed(t, fs, "base")
	seedIndexes(t, db, s, nil)
	old := indexUpdate(t, db, "main", func(tx WriteTx) error { return putIndexed(tx, "p", "value") })
	image := fs.Image("base")
	for _, point := range []string{"after-log", "mid-super", "before-publish", "before-response"} {
		for mode := range 4 {
			f := dst.New(int64(mode))
			f.Restore("db", image)
			db, err := Open("db", &Options{FS: f})
			requireOK(t, err)
			f.Hook = func(p string) error {
				if p == point {
					f.Crash(dst.Mode(mode))
					return dst.ErrInjectedCrash
				}
				return nil
			}
			if !stopped(func() { _, _ = MigrateSchemaWithIndexes(t.Context(), db, "main", []Schema{s}, []IndexDefinition{d}) }) {
				t.Fatal(point, mode)
			}
			f.Hook = nil
			db, err = Open("db", &Options{FS: f})
			requireOK(t, err)
			verifyHead(t, db)
			requireOK(t, db.View("main", func(snap Snapshot) error {
				n, e := BindIndex[string](snap, &s.Tables[0], d, keyView).Count()
				if snap.CommitHash() == old {
					wantErr(t, e, ErrIndexNotReady)
				} else if e != nil || n != 1 {
					t.Fatal(point, mode, n, e)
				}
				return nil
			}))
			requireOK(t, db.Close())
		}
	}
}
