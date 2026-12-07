package multiwriterconflicts

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/remotetest"
)

func pair(t *testing.T) (*a.DB, *a.DB, a.Remote) {
	t.Helper()
	left, _ := remotetest.Writer(t)
	right, _ := remotetest.Writer(t)
	r := dst.NewRemote()
	remotetest.Update(t, left, "main", func(tx a.WriteTx) error { return tx.Put([]byte("k"), []byte("base")) })
	if _, _, err := Sync(t.Context(), left, r); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Sync(t.Context(), right, r); err != nil {
		t.Fatal(err)
	}
	return left, right, r
}

func TestIndependentDelayedWriters(t *testing.T) {
	ctx := t.Context()
	left, right, remote := pair(t)
	for i := range 14 {
		remotetest.Update(t, left, "main", func(tx a.WriteTx) error { return tx.Put([]byte(fmt.Sprint(i)), []byte("left")) })
	}
	remotetest.Update(t, right, "main", func(tx a.WriteTx) error { return tx.Put([]byte("side"), []byte("right")) })
	if _, _, err := Sync(ctx, left, remote); err != nil {
		t.Fatal(err)
	}
	res, pairs, err := Sync(ctx, right, remote)
	if err != nil || len(pairs) != 0 || res.Remote.Commit == nil || *res.Remote.Commit != res.LocalHead {
		t.Fatal(res, pairs, err)
	}
	updated, _, err := Sync(ctx, left, remote)
	if err != nil || updated.LocalHead != res.LocalHead {
		t.Fatal(updated, err)
	}
	if err := left.View("main", func(s a.Snapshot) error {
		for _, k := range []string{"0", "13", "side"} {
			if _, ok, err := s.Get([]byte(k)); !ok || err != nil {
				return fmt.Errorf("missing %s: %v", k, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRetainedConflictWorkflows(t *testing.T) {
	for _, mode := range []string{"repair", "resolve", "distribute"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			left, right, remote := pair(t)
			put := func(value string) func(a.WriteTx) error {
				return func(tx a.WriteTx) error { return tx.Put([]byte("k"), []byte(value)) }
			}
			head := remotetest.Update(t, left, "main", put("local"))
			peer := remotetest.Update(t, right, "main", put("remote"))
			if _, _, err := Sync(ctx, right, remote); err != nil {
				t.Fatal(err)
			}
			_, pairs, err := Sync(ctx, left, remote)
			var conflict *a.MergeConflictError
			if !errors.As(err, &conflict) || len(pairs) != 1 || pairs[0].LocalHead != head || pairs[0].RemoteHead != peer {
				t.Fatal(pairs, err)
			}
			switch mode {
			case "repair":
				err = Repair(ctx, left, remote, put("remote"))
			case "resolve":
				err = Resolve(ctx, left, remote, pairs[0], a.WithResolver(a.ResolveOurs))
			case "distribute":
				path := filepath.Join(t.TempDir(), "distribution")
				if err = Export(ctx, left, path); err != nil {
					t.Fatal(err)
				}
				copy, err := a.Open(path, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer copy.Close()
				detached, err := copy.Conflicts("main")
				if err != nil || len(detached) != 0 {
					t.Fatal(detached, err)
				}
				if h, err := copy.Head("main"); err != nil || h != head {
					t.Fatal(h, err)
				}
				if snap, err := copy.SnapshotAt(peer); err == nil {
					snap.Close()
					t.Fatal("peer conflict leaked")
				}
				if _, err = left.Compact(ctx, a.RetentionPolicy{KeepLastCommits: 1}); err != nil {
					t.Fatal(err)
				}
				kept, err := left.Conflicts("main")
				if err != nil || len(kept) != 1 || kept[0] != pairs[0] {
					t.Fatal(kept, err)
				}
				for _, h := range []a.Hash32{head, peer} {
					snap, err := left.SnapshotAt(h)
					if err != nil {
						t.Fatal(err)
					}
					snap.Close()
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			kept, err := left.Conflicts("main")
			if err != nil || len(kept) != 0 {
				t.Fatal(kept, err)
			}
			got, _, err := Sync(ctx, right, remote)
			if err != nil || got.Remote.Commit == nil || *got.Remote.Commit != got.LocalHead {
				t.Fatal(got, err)
			}
			err = right.View("main", func(s a.Snapshot) error {
				v, _, err := s.Get([]byte("k"))
				want := "remote"
				if mode == "resolve" {
					want = "local"
				}
				if string(v) != want {
					return fmt.Errorf("got %q want %q", v, want)
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUniqueConflictRepair(t *testing.T) {
	ctx := t.Context()
	left, right, remote := pair(t)
	schema := a.Schema{Version: 1, Tables: []a.TableSchema{{Name: "Account", TableID: 1, Fields: []a.FieldSchema{{Name: "alias", Type: a.FieldString}}}}}
	constraint := a.IndexDefinition{TableID: 1, IndexID: 1, Unique: true, Columns: []a.IndexColumn{{FieldID: 0}}}
	remotetest.Update(t, left, "main", func(tx a.WriteTx) error {
		return a.RegisterSchemaWithIndexes(tx, schema, []a.IndexDefinition{constraint})
	})
	for _, db := range []*a.DB{left, right} {
		if _, _, err := Sync(ctx, db, remote); err != nil {
			t.Fatal(err)
		}
	}
	set := func(key, alias string) func(a.WriteTx) error {
		return func(tx a.WriteTx) error {
			c, err := tx.Table(1)
			if err != nil {
				return err
			}
			return c.Put([]byte(key), a.RecordBuilder{Values: []any{alias}})
		}
	}
	remotetest.Update(t, left, "main", set("left", "same"))
	remotetest.Update(t, right, "main", set("right", "same"))
	if _, _, err := Sync(ctx, right, remote); err != nil {
		t.Fatal(err)
	}
	_, pairs, err := Sync(ctx, left, remote)
	if !errors.Is(err, a.ErrUniqueConflict) || len(pairs) != 1 {
		t.Fatal(pairs, err)
	}
	if err = Repair(ctx, left, remote, set("left", "different")); err != nil {
		t.Fatal(err)
	}
	kept, err := left.Conflicts("main")
	if len(kept) != 0 || err != nil {
		t.Fatal(kept, err)
	}
	if err = left.View("main", func(s a.Snapshot) error { return a.VerifyIndexes(ctx, s) }); err != nil {
		t.Fatal(err)
	}
}
