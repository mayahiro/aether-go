package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func conflictFixture(t *testing.T, branch string, ffOnly bool) (*DB, *dst.FS, *dst.Remote, ConflictHeads) {
	t.Helper()
	ctx := t.Context()
	fs, remote := dst.New(2), dst.NewRemote()
	src := openNamed(t, dst.New(1), "src")
	local := openNamed(t, fs, "local")
	mustPut(t, src, "main", "k", []byte("base"))
	_, err := src.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, err)
	_, err = local.Pull(ctx, remote, "main", SyncOptions{})
	requireOK(t, err)
	if branch != "main" {
		requireOK(t, src.Branch(branch, "main"))
		requireOK(t, local.Branch(branch, "main"))
	}
	l := mustPut(t, local, branch, "k", []byte("local"))
	r := mustPut(t, src, branch, "k", []byte("remote"))
	_, err = src.Push(ctx, remote, branch, SyncOptions{})
	requireOK(t, err)
	_, err = local.Pull(ctx, remote, branch, SyncOptions{FastForwardOnly: ffOnly})
	if ffOnly {
		wantErr(t, err, ErrRefConflict)
	} else {
		var conflict *MergeConflictError
		if !errors.As(err, &conflict) {
			t.Fatal(err)
		}
	}
	c := ConflictHeads{remote.ID(), branch, l, r}
	checkConflictHeads(t, local, branch, c)
	return local, fs, remote, c
}

func checkConflictHeads(t *testing.T, db *DB, branch string, want ...ConflictHeads) {
	t.Helper()
	got, err := db.Conflicts(branch)
	requireOK(t, err)
	if !slices.Equal(got, want) {
		t.Fatalf("%s conflicts %v, want %v", branch, got, want)
	}
}

func TestSyncPrunesIntegratedConflicts(t *testing.T) {
	for _, route := range []string{"auto-push", "auto-sync", "send", "ff-pull", "ff-sync", "ahead", "ahead-partial", "equal-push", "equal-pull", "equal-sync", "resolve"} {
		t.Run(route, func(t *testing.T) {
			ctx := t.Context()
			db, fs, r, c := conflictFixture(t, "main", !strings.HasPrefix(route, "auto"))
			op := db.Push
			var opts SyncOptions
			switch route {
			case "resolve":
				mustPut(t, db, "main", "next", nil)
				_, err := db.Pull(ctx, r, "main", SyncOptions{FastForwardOnly: true})
				wantErr(t, err, ErrRefConflict)
				cs, err := db.Conflicts("main")
				requireOK(t, err)
				if len(cs) != 2 {
					t.Fatal(cs)
				}
				_, err = db.ResolveConflict(ctx, c, WithResolver(ResolveOurs))
				requireOK(t, err)
				checkConflictHeads(t, db, "main")
				return
			case "auto-push", "auto-sync":
				mustPut(t, db, "main", "k", []byte("remote"))
			default:
				merge := func(writer *DB) {
					requireOK(t, writer.BranchAt("peer", c.RemoteHead))
					_, err := writer.Merge("main", "peer", WithResolver(ResolveOurs))
					requireOK(t, err)
				}
				ff := strings.HasPrefix(route, "ff")
				if !ff {
					merge(db)
				}
				if route != "send" {
					fs.Restore("mirror", fs.Image("local"))
					mirror := openNamed(t, fs, "mirror")
					if ff {
						merge(mirror)
					}
					if strings.HasPrefix(route, "ahead") {
						mustPut(t, mirror, "main", "advance", nil)
					}
					_, err := mirror.Push(ctx, r, "main", SyncOptions{})
					requireOK(t, err)
					if route == "ahead-partial" {
						requireOK(t, mirror.Branch("deferred", "main"))
						mustPut(t, mirror, "deferred", "unread", bytes.Repeat([]byte("unread"), 500))
						_, err = mirror.Push(ctx, r, "deferred", SyncOptions{})
						requireOK(t, err)
						_, err = db.Pull(ctx, r, "deferred", SyncOptions{Mode: SyncPartial})
						requireOK(t, err)
						if db.current.Load().store.Flags&1 == 0 {
							t.Fatal("expected a partially materialized writer")
						}
					}
				}
			}
			if strings.HasSuffix(route, "sync") {
				op = db.Sync
			} else if strings.HasSuffix(route, "pull") {
				op = db.Pull
			}
			if route == "ahead-partial" {
				opts.Mode = SyncPartial
			}
			checkConflictHeads(t, db, "main", c)
			before, err := db.Head("main")
			requireOK(t, err)
			result, err := op(ctx, r, "main", opts)
			requireOK(t, err)
			checkConflictHeads(t, db, "main")
			if strings.HasPrefix(route, "ahead") && (result.LocalHead != before || *result.Remote.Commit == before) {
				t.Fatal("remote-ahead push moved a head", result)
			}
		})
	}
}

func TestRecreatedBranchRetainsConflict(t *testing.T) {
	ctx := t.Context()
	db, fs, r, c := conflictFixture(t, "work", true)
	requireOK(t, db.DeleteBranch("work"))
	res, err := db.Pull(ctx, r, "work", SyncOptions{})
	requireOK(t, err)
	if res.LocalHead != c.RemoteHead {
		t.Fatal(res)
	}
	checkConflictHeads(t, db, "work", c)
	_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	requireOK(t, db.Close())
	db = openNamed(t, fs, "local")
	checkConflictHeads(t, db, "work", c)
	s, err := db.SnapshotAt(c.LocalHead)
	requireOK(t, err)
	defer s.Close()
	v, ok, err := s.Get([]byte("k"))
	if !ok || err != nil || string(v) != "local" {
		t.Fatal(v, ok, err)
	}
}

func TestConflictPruningUsesPinnedGeneration(t *testing.T) {
	db, _, r, c := conflictFixture(t, "work", true)
	requireOK(t, db.BranchAt("peer", c.RemoteHead))
	merged, err := db.Merge("work", "peer", WithResolver(ResolveOurs))
	requireOK(t, err)
	g, err := db.acquire()
	requireOK(t, err)
	defer g.release()
	requireOK(t, db.DeleteBranch("work"))
	requireOK(t, db.BranchAt("work", c.LocalHead))
	run := syncRun{db: db, r: r, branch: "work"}
	wantErr(t, run.pruneConflictsIfNeeded(t.Context(), g, merged, false), errChanged)
	_, err = db.Pull(t.Context(), r, "main", SyncOptions{})
	requireOK(t, err)
	checkConflictHeads(t, db, "work", c)
}

func TestPruneConflictTraversal(t *testing.T) {
	db := openNamed(t, dst.New(5), "walk")
	var chain []Hash32
	for i := range 36 {
		chain = append(chain, mustPut(t, db, "main", "k", []byte{byte(i)}))
	}
	requireOK(t, db.BranchAt("peer", chain[0]))
	side := mustPut(t, db, "peer", "side", nil)
	merged, err := db.Merge("main", "peer")
	requireOK(t, err)
	store := db.current.Load().store
	for _, boundary := range []string{"cut", "missing"} {
		for _, cancelWalk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancel=%t", boundary, cancelWalk), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stage := &storage.Stage{Base: store, Meta: storage.EditMeta(store.Meta)}
				v, err := store.Lookup(merged)
				requireOK(t, err)
				slot := slices.Index([]Hash32{v.Parent(0), v.Parent(1)}, side)
				if slot < 0 {
					t.Fatal("side is not a merge parent")
				}
				edge := chunk.Edge{Owner: merged, Role: chunk.ParentRole, Slot: uint16(slot)}
				key := storage.HistoryKey(merged, edge.Slot)
				if boundary == "missing" {
					key = storage.EdgeKey(edge)
				}
				stage.Meta.Set(key, string(side[:]))
				var resolved []ConflictHeads
				for i := 0; i < len(chain)-1; i++ {
					c := ConflictHeads{Hash32{byte(i + 1)}, "main", chain[i], chain[i+1]}
					resolved = append(resolved, c)
					stage.Meta.Set(c.key(), "")
				}
				keep := []ConflictHeads{{Hash32{99}, "main", merged, side}, {Hash32{2}, "peer", chain[0], merged}}
				for _, c := range keep {
					stage.Meta.Set(c.key(), "")
				}
				calls := make(map[Hash32]int)
				store.OnBorrow = func(h Hash32) error {
					calls[h]++
					if cancelWalk && len(calls) == 8 {
						cancel()
					}
					return nil
				}
				defer func() { store.OnBorrow = nil }()
				err = pruneResolvedConflicts(ctx, stage, "main", merged)
				if cancelWalk {
					wantErr(t, err, context.Canceled)
				} else {
					requireOK(t, err)
				}
				if len(calls) > len(chain)+1 || calls[side] != 0 {
					t.Fatal(calls)
				}
				for h, n := range calls {
					if n != 1 {
						t.Fatal(h, n)
					}
				}
				for _, c := range resolved {
					if _, ok := stage.Meta.Get(c.key()); ok != cancelWalk {
						t.Fatal(c, ok)
					}
				}
				for _, c := range keep {
					if _, ok := stage.Meta.Get(c.key()); !ok {
						t.Fatal("lost unresolved or other branch", c)
					}
				}
			})
		}
	}
}
