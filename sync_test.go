package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestPullPendingObservation(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%t", existing), func(t *testing.T) {
			ctx := t.Context()
			db := openNamed(t, dst.New(1), "local")
			r := dst.NewRemote()
			mustPut(t, db, "main", "base", nil)
			requireOK(t, db.Branch("work", "main"))
			if existing {
				_, err := db.Push(ctx, r, "work", SyncOptions{})
				requireOK(t, err)
			}
			h := mustPut(t, db, "work", "candidate", nil)
			r.Before = func(op string) error {
				if op == "cas" {
					return ErrRemoteUnavailable
				}
				return nil
			}
			_, err := db.Push(ctx, r, "work", SyncOptions{MaxRetries: 1})
			var unknown *SyncOutcomeUnknownError
			if !errors.As(err, &unknown) {
				t.Fatal(err)
			}
			key := storage.BranchKey(5, r.ID(), "work")
			value, ok := db.current.Load().store.Meta.Get(key)
			if !ok || pendingUpdate(value).Version != unknown.Version {
				t.Fatal("missing intent")
			}
			calls := 0
			r.Before = func(op string) error {
				if op == "cas" {
					calls++
				}
				return nil
			}
			for _, mode := range []SyncMode{SyncFull, SyncPartial} {
				for _, ff := range []bool{false, true} {
					_, err := db.Pull(ctx, r, "work", SyncOptions{Mode: mode, FastForwardOnly: ff})
					var pending *SyncOutcomeUnknownError
					if !errors.As(err, &pending) || pending.Version != unknown.Version || calls != 0 {
						t.Fatal(mode, ff, calls, err)
					}
					if got, ok := db.current.Load().store.Meta.Get(key); !ok || got != value {
						t.Fatal("intent changed")
					}
				}
			}
			wantErr(t, db.DeleteBranch("work"), ErrSyncOutcomeUnknown)
			requireOK(t, db.Branch("other", "work"))
			requireOK(t, db.DeleteBranch("other"))
			base, err := db.Head("main")
			requireOK(t, err)
			r.Refs["work"] = RefState{Commit: &base, Version: "0123456789abcdef0123456789abcdef", ETag: `"rewritten"`}
			_, err = db.Pull(ctx, r, "work", SyncOptions{})
			wantErr(t, err, ErrSyncOutcomeUnknown)
			if got, ok := db.current.Load().store.Meta.Get(key); !ok || got != value || calls != 0 {
				t.Fatal("unconfirmed intent lost or retried", calls)
			}
			r.Refs["work"] = RefState{Commit: &h, Version: unknown.Version, ETag: `"applied"`}
			if existing {
				next := mustPut(t, db, "work", "later", nil)
				r.Refs["work"] = RefState{Commit: &next, Version: "11223344556677889900112233445566", ETag: `"later"`}
			}
			_, err = db.Pull(ctx, r, "work", SyncOptions{})
			requireOK(t, err)
			if _, ok := db.current.Load().store.Meta.Get(key); ok || calls != 0 {
				t.Fatal("observation failed", calls)
			}
			requireOK(t, db.DeleteBranch("work"))
		})
	}
}

func TestPendingRetryKeepsOperationID(t *testing.T) {
	for _, mode := range []string{"push", "sync"} {
		t.Run(mode, func(t *testing.T) {
			db := openNamed(t, dst.New(1), "db")
			h := mustPut(t, db, "main", "candidate", nil)
			r := dst.NewRemote()
			r.Before = func(op string) error {
				if op == "cas" {
					return ErrRemoteUnavailable
				}
				return nil
			}
			_, err := db.Push(t.Context(), r, "main", SyncOptions{MaxRetries: 1})
			var pending *SyncOutcomeUnknownError
			if !errors.As(err, &pending) {
				t.Fatal(err)
			}
			r.Before = nil
			retry := db.Push
			if mode == "sync" {
				retry = db.Sync
			}
			result, err := retry(t.Context(), r, "main", SyncOptions{})
			requireOK(t, err)
			if result.Remote.Version != pending.Version || result.Remote.Commit == nil || *result.Remote.Commit != h {
				t.Fatal(result)
			}
		})
	}
}

func TestSyncResolverPanicReleasesGeneration(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "db")
	db := openNamed(t, nil, path)
	peer := openNamed(t, dst.New(1), "peer")
	r := dst.NewRemote()
	mustPut(t, db, "main", "k", nil)
	_, err := db.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = peer.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	mustPut(t, db, "main", "k", []byte("ours"))
	mustPut(t, peer, "main", "k", []byte("theirs"))
	_, err = peer.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	func() {
		defer func() {
			if v := recover(); v != "resolver panic" {
				t.Fatalf("unexpected panic: %v", v)
			}
		}()
		_, _ = db.Sync(ctx, r, "main", SyncOptions{Resolver: ResolveFunc(func(Conflict) (Resolution, error) {
			panic("resolver panic")
		})})
	}()
	requireOK(t, db.Close())
	openNamed(t, nil, path)
}

func TestPartialCacheAndRestore(t *testing.T) {
	ctx := context.Background()
	remote := dst.NewRemote()
	src := openNamed(t, dst.New(1), "src")
	seedTable(t, src)
	old, _ := src.Head("main")
	h, err := src.Update("main", func(tx WriteTx) error {
		for i := range 1024 {
			v := bytes.Repeat([]byte{byte(i)}, 2049)
			if err := tx.Put(numberKey(i), v); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(t, err)
	_, err = src.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, err)
	fs := dst.New(2)
	db := openNamed(t, fs, "db")
	result, err := db.Pull(ctx, remote, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	if result.LocalHead != h || len(remote.Gets)*10 >= len(remote.Chunks) {
		t.Fatal("initial fetch", result, len(remote.Gets), len(remote.Chunks))
	}
	t.Logf("initial chunks %d/%d", len(remote.Gets), len(remote.Chunks))
	snap, err := db.SnapshotAt(h)
	requireOK(t, err)
	defer snap.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, ok, e := snap.Get(numberKey(512))
			if !ok || e != nil || len(v) != 2049 {
				t.Errorf("shared read %v %v", ok, e)
			}
		}()
	}
	wg.Wait()
	for h, n := range remote.Gets {
		if n != 1 {
			t.Fatal("duplicate", h, n)
		}
	}
	n := 0
	err = snap.Scan(numberKey(512), numberKey(514), func(e Entry) bool { n++; return true })
	requireOK(t, err)
	if n != 2 {
		t.Fatal(n)
	}
	_, err = db.Update("main", func(tx WriteTx) error { return tx.Put(numberKey(1010), []byte("new")) })
	var miss *MissingChunksError
	if !errors.As(err, &miss) || len(miss.Hashes) == 0 {
		t.Fatal("write without missing path", err)
	}
	requireOK(t, db.FlushCache(ctx))
	_, err = db.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	p, ok, err := snap.Get(numberKey(512))
	if !ok || err != nil || p[0] != 0 {
		t.Fatal(err)
	}
	requireOK(t, db.Close())
	db, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer db.Close()
	before := len(remote.Gets)
	requireOK(t, db.View("main", func(s Snapshot) error {
		v, ok, e := s.Get(numberKey(512))
		if !ok || len(v) != 2049 || e != nil {
			t.Fatal("offline cache", e)
		}
		_, _, e = s.Get(numberKey(1010))
		wantErr(t, e, ErrRemoteUnavailable)
		return nil
	}))
	if len(remote.Gets) != before {
		t.Fatal("offline GET")
	}
	other := dst.NewRemote()
	other.Identity[0]++
	other.Refs = remote.Refs
	_, err = db.Pull(ctx, other, "main", SyncOptions{Mode: SyncPartial})
	wantErr(t, err, ErrRemoteMismatch)
	_, err = db.Pull(ctx, remote, "main", SyncOptions{})
	requireOK(t, err)
	if db.current.Load().store.Flags != 0 {
		t.Fatal("full left boundary")
	}
	prior, err := db.SnapshotAt(old)
	requireOK(t, err)
	requireOK(t, prior.Close())
	if _, ok, err = snap.Get(numberKey(1009)); err != nil || !ok {
		t.Fatal("old snapshot", err)
	}
}

func TestPartialPushBetweenRemotes(t *testing.T) {
	ctx := context.Background()
	src := openNamed(t, dst.New(1), "a")
	r, dest := dst.NewRemote(), dst.NewRemote()
	dest.Identity[0] = 2
	seedTable(t, src)
	large := bytes.Repeat([]byte{42}, 3000)
	tip := mustPut(t, src, "main", "blob", large)
	_, e := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	fs := dst.New(2)
	partial := openNamed(t, fs, "b")
	_, e = partial.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	requireOK(t, partial.Close())
	offline, e := Open("b", &Options{FS: fs})
	requireOK(t, e)
	_, e = offline.Push(ctx, dest, "main", SyncOptions{})
	wantErr(t, e, ErrRemoteUnavailable)
	_, e = dest.GetRef(ctx, "main")
	wantErr(t, e, ErrBranchNotFound)
	requireOK(t, offline.Close())
	online, e := Open("b", &Options{FS: fs, Remote: r})
	requireOK(t, e)
	defer online.Close()
	_, e = online.Push(ctx, dest, "main", SyncOptions{})
	requireOK(t, e)
	target := openNamed(t, dst.New(3), "c")
	res, e := target.Pull(ctx, dest, "main", SyncOptions{})
	requireOK(t, e)
	if res.LocalHead != tip {
		t.Fatal(res)
	}
	requireOK(t, target.View("main", func(s Snapshot) error {
		p, ok, e := s.Get([]byte("blob"))
		if !ok || !bytes.Equal(p, large) {
			t.Fatal("blob missing", e)
		}
		_, e = s.Table(1)
		return e
	}))
}
func TestSyncConflictAndUnknown(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	a := openNamed(t, dst.New(1), "a")
	fs := dst.New(2)
	b := openNamed(t, fs, "b")
	old := mustPut(t, a, "main", "k", []byte{0})
	_, err := a.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = b.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	ours := mustPut(t, b, "main", "k", []byte{1})
	theirs := mustPut(t, a, "main", "k", []byte{2})
	_, err = a.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = b.Push(ctx, r, "main", SyncOptions{})
	var conflict *MergeConflictError
	if !errors.As(err, &conflict) {
		t.Fatal(err)
	}
	mustPut(t, b, "main", "intermediate", nil)
	mustPut(t, b, "main", "later", nil)
	_, err = b.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	requireOK(t, b.Close())
	b, err = Open("b", &Options{FS: fs})
	requireOK(t, err)
	cs, err := b.Conflicts("main")
	requireOK(t, err)
	if len(cs) != 1 || cs[0].LocalHead != ours || cs[0].RemoteHead != theirs {
		t.Fatal(cs)
	}
	merged, err := b.ResolveConflict(ctx, cs[0], WithResolver(ResolveOurs))
	requireOK(t, err)
	r.AfterCAS = func() error {
		r.Before = func(string) error { return ErrRemoteUnavailable }
		return errors.New("lost response")
	}
	_, err = b.Push(ctx, r, "main", SyncOptions{MaxRetries: 1})
	var unknown *SyncOutcomeUnknownError
	if !errors.As(err, &unknown) || len(unknown.Version) != 32 {
		t.Fatal(err)
	}
	_, err = b.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	requireOK(t, b.Close())
	r.AfterCAS = nil
	r.Before = nil
	b, err = Open("b", &Options{FS: fs})
	requireOK(t, err)
	defer b.Close()
	res, err := b.Sync(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	if res.LocalHead != merged || res.Remote.Version != unknown.Version {
		t.Fatal(res)
	}
	cs, err = b.Conflicts("main")
	if len(cs) != 0 || err != nil {
		t.Fatal(cs, err)
	}
	for _, h := range []Hash32{old, ours, theirs, merged} {
		s, err := b.SnapshotAt(h)
		requireOK(t, err)
		requireOK(t, s.Close())
	}
	_, err = b.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	_, err = b.SnapshotAt(old)
	wantErr(t, err, ErrCommitNotFound)
}
func TestHistoryEdgeRestoredOnlyByFullPull(t *testing.T) {
	ctx := context.Background()
	db := openNamed(t, dst.New(3), "db")
	r := dst.NewRemote()
	old := mustPut(t, db, "main", "a", []byte{1})
	requireOK(t, db.Branch("side", "main"))
	side := mustPut(t, db, "side", "side", nil)
	mustPut(t, db, "main", "tip", nil)
	_, err := db.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	_, err = db.Merge("main", "side")
	wantErr(t, err, ErrHistoryBoundary)
	requireOK(t, db.DeleteBranch("side"))
	_, err = db.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	if _, e := db.SnapshotAt(old); !errors.Is(e, ErrCommitNotFound) {
		t.Fatal("cut parent", e)
	}
	_, err = db.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	if db.current.Load().store.Flags != 0 {
		t.Fatal("cut retained")
	}
	s, err := db.SnapshotAt(old)
	requireOK(t, err)
	requireOK(t, s.Close())
	_, err = db.SnapshotAt(side)
	wantErr(t, err, ErrCommitNotFound)
}
func TestPullReobservesLocalHead(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	a := openNamed(t, dst.New(1), "a")
	b := openNamed(t, dst.New(2), "b")
	mustPut(t, a, "main", "base", nil)
	_, e := a.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	_, e = b.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	remote := mustPut(t, a, "main", "remote", nil)
	_, e = a.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	started, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.Before = func(op string) error {
		if op == "get" {
			once.Do(func() { close(started); <-resume })
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { _, e := b.Pull(ctx, r, "main", SyncOptions{}); done <- e }()
	await(t, started)
	local := mustPut(t, b, "main", "offline", nil)
	close(resume)
	requireOK(t, await(t, done))
	head, _ := b.Head("main")
	v, e := b.current.Load().store.Borrow(head)
	requireOK(t, e)
	if v.Len() != 2 || v.Parent(0) != local || v.Parent(1) != remote {
		t.Fatal("concurrent local update lost")
	}
}
func TestSyncMatrixAndCorruptRemote(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	a := openNamed(t, dst.New(1), "a")
	b := openNamed(t, dst.New(2), "b")
	_, err := a.Sync(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = b.Pull(ctx, r, "main", SyncOptions{})
	wantErr(t, err, ErrBranchNotFound)
	base := mustPut(t, a, "main", "base", nil)
	name := "a/%/日本"
	requireOK(t, a.Branch(name, "main"))
	_, err = a.Push(ctx, r, name, SyncOptions{})
	requireOK(t, err)
	_, err = b.Pull(ctx, r, name, SyncOptions{})
	requireOK(t, err)
	if names, _ := b.Branches(); !slices.Equal(names, []string{name, "main"}) {
		t.Fatal(names)
	}
	remote := mustPut(t, a, name, "remote", []byte{1})
	_, err = a.Push(ctx, r, name, SyncOptions{})
	requireOK(t, err)
	local := mustPut(t, b, name, "local", []byte{2})
	res, err := b.Sync(ctx, r, name, SyncOptions{})
	requireOK(t, err)
	v, err := b.current.Load().store.Borrow(res.LocalHead)
	if err != nil || v.Len() != 2 || v.Parent(0) != local || v.Parent(1) != remote {
		t.Fatal("merge parents", err)
	}
	_, err = a.Pull(ctx, r, name, SyncOptions{})
	requireOK(t, err)
	head, _ := a.Head(name)
	if head != res.LocalHead {
		t.Fatal(head)
	}
	// A valid digest can still name a tree where a commit is required.
	invalid := v.Root()
	r.Refs[name] = RefState{Commit: &invalid, Version: fmt.Sprintf("%032x", 7), ETag: "\"r\""}
	_, err = a.Pull(ctx, r, name, SyncOptions{})
	wantErr(t, err, ErrCorruptChunk)
	other := openNamed(t, dst.New(3), "c")
	independent := mustPut(t, other, "main", "independent", nil)
	r.Refs["main"] = RefState{Commit: &base, Version: fmt.Sprintf("%032x", 8), ETag: "\"z\""}
	_, err = other.Push(ctx, r, "main", SyncOptions{})
	wantErr(t, err, ErrNoCommonAncestor)
	cs, _ := other.Conflicts("main")
	if len(cs) != 1 || cs[0].LocalHead != independent {
		t.Fatal(cs)
	}
	if v.Kind() != chunk.Commit {
		t.Fatal("kind")
	}
}

func TestPullRejectsLegacyRemoteWithoutPublication(t *testing.T) {
	for _, version := range []byte{1, 2} {
		fs := dst.New(5)
		db := openNamed(t, fs, "db")
		mustPut(t, db, "main", "existing", nil)
		raw := refHeader(chunk.Commit, 0, 0, 88)
		if version == 2 {
			raw = refHeader(chunk.Commit, 0, 0, 120)
			raw[2], raw[48] = 2, 1
		}
		h := Hash32(blake3.Sum256(raw))
		r := dst.NewRemote()
		ref := RefState{Commit: &h, Version: "0123456789abcdef0123456789abcdef", ETag: "\"legacy\""}
		r.Chunks[h], r.Refs["main"] = bytes.Clone(raw), ref
		before := fs.Image("db")
		g := db.current.Load()
		for _, mode := range []SyncMode{SyncFull, SyncPartial} {
			_, err := db.Pull(t.Context(), r, "main", SyncOptions{Mode: mode})
			wantErr(t, err, ErrCorruptChunk)
		}
		if db.current.Load() != g || !bytes.Equal(before, fs.Image("db")) || len(r.Puts) != 0 || len(r.Chunks) != 1 || !bytes.Equal(raw, r.Chunks[h]) || len(r.Refs) != 1 || r.Refs["main"] != ref {
			t.Fatal("legacy pull changed either store")
		}
	}
}

func TestFormatV1Workflow(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts *Options
	}{{"default", nil}, {"normal", &Options{Durability: DurabilityNormal}}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			path := filepath.Join(dir, "replica")
			source, err := Open(filepath.Join(dir, "source"), tc.opts)
			requireOK(t, err)
			defer source.Close()
			db, err := Open(path, tc.opts)
			requireOK(t, err)
			defer db.Close()
			seedTable(t, source)
			mustPut(t, source, "main", "blob", blobValue)
			remote := dst.NewRemote()
			_, err = source.Push(ctx, remote, "main", SyncOptions{})
			requireOK(t, err)
			_, err = db.Pull(ctx, remote, "main", SyncOptions{Mode: SyncPartial})
			requireOK(t, err)
			if db.current.Load().store.Flags&1 == 0 {
				t.Fatal("missing partial boundary")
			}
			read := func(s Snapshot) error {
				b, ok, err := s.Get([]byte("blob"))
				if err != nil || !ok || !bytes.Equal(b, blobValue) {
					t.Fatal("raw blob", ok, err)
				}
				table, err := s.Table(1)
				if err != nil {
					return err
				}
				row, ok, err := table.Get([]byte("k"))
				if err != nil || !ok {
					t.Fatal("typed row", ok, err)
				}
				getters(t, row)
				return nil
			}
			requireOK(t, db.View("main", read))
			requireOK(t, db.FlushCache(ctx))
			_, err = db.Pull(ctx, remote, "main", SyncOptions{})
			requireOK(t, err)
			mustPut(t, db, "main", "key", []byte("local"))
			mustPut(t, source, "main", "key", []byte("remote"))
			_, err = source.Push(ctx, remote, "main", SyncOptions{})
			requireOK(t, err)
			_, err = db.Sync(ctx, remote, "main", SyncOptions{})
			var conflict *MergeConflictError
			if !errors.As(err, &conflict) {
				t.Fatal(err)
			}
			cs, err := db.Conflicts("main")
			requireOK(t, err)
			if len(cs) != 1 {
				t.Fatal(cs)
			}
			h, err := db.ResolveConflict(ctx, cs[0], WithResolver(ResolveOurs))
			requireOK(t, err)
			_, err = db.Sync(ctx, remote, "main", SyncOptions{})
			requireOK(t, err)
			requireOK(t, db.RebuildDerived(ctx, QueryTarget{Commit: h}, 1, "columnar", nil, nil))
			entries, err := db.DerivedEntries()
			requireOK(t, err)
			if len(entries) != 1 {
				t.Fatal(entries)
			}
			_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
			requireOK(t, err)
			requireOK(t, db.Close())
			r, err := OpenReadOnly(path)
			requireOK(t, err)
			defer r.Close()
			requireOK(t, r.View("main", read))
			got, err := r.Head("main")
			if got != h || err != nil {
				t.Fatal(got, err)
			}
		})
	}
}
