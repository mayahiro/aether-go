package aether

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestPartialMergeSharesBlobAcrossBranches(t *testing.T) {
	ctx := t.Context()
	r := dst.NewRemote()
	src := openNamed(t, dst.New(1), "src")
	mustPut(t, src, "main", "k", []byte("base"))
	requireOK(t, src.Branch("other", "main"))
	mustPut(t, src, "other", "blob", blobValue)
	secondBlob := bytes.Repeat([]byte("remote data"), 240)
	mustPut(t, src, "other", "second", secondBlob)
	for _, branch := range []string{"main", "other"} {
		_, err := src.Push(ctx, r, branch, SyncOptions{})
		requireOK(t, err)
	}
	fs := dst.New(2)
	db := openNamed(t, fs, "local")
	_, err := db.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = db.Pull(ctx, r, "other", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	local := mustPut(t, db, "main", "k", []byte("ours"))
	mustPut(t, src, "main", "second", secondBlob)
	mustPut(t, src, "main", "k", []byte("theirs"))
	_, err = src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	start := fs.Image("local")
	_, err = db.Pull(ctx, r, "main", SyncOptions{})
	var conflict *MergeConflictError
	if !errors.As(err, &conflict) {
		t.Fatal(err)
	}
	conflicts, err := db.Conflicts("main")
	requireOK(t, err)
	if len(conflicts) != 1 {
		t.Fatal(conflicts)
	}
	pending := fs.Image("local")
	resolve := ResolveFunc(func(Conflict) (Resolution, error) { return Resolution{Value: blobValue}, nil })
	check := func(t *testing.T, db *DB, merged bool) {
		t.Helper()
		pairs, err := db.Conflicts("main")
		requireOK(t, err)
		if merged != (len(pairs) == 0) {
			t.Fatal("conflict protection", pairs)
		}
		digest := Hash32(blake3.Sum256(chunk.EncodeBlob(blobValue)))
		if db.current.Load().store.Meta.Target(digest) == merged {
			t.Fatal("blob boundary disagrees with publication")
		}
		if merged {
			for branch, key := range map[string]string{"main": "k", "other": "blob"} {
				requireOK(t, db.View(branch, func(s Snapshot) error {
					v, ok, err := s.Get([]byte(key))
					if err != nil || !ok || !bytes.Equal(v, blobValue) {
						t.Fatalf("%s: blob missing: %v", branch, err)
					}
					return nil
				}))
			}
		}
	}
	for _, mode := range []string{"manual", "automatic-full", "automatic-partial"} {
		t.Run(mode, func(t *testing.T) {
			f := dst.New(3)
			image := pending
			if mode != "manual" {
				image = start
			}
			f.Restore("db", image)
			d, err := Open("db", &Options{FS: f})
			requireOK(t, err)
			if mode == "manual" {
				_, err = d.ResolveConflict(ctx, conflicts[0], WithResolver(resolve))
			} else {
				opts := SyncOptions{Resolver: resolve}
				if mode == "automatic-partial" {
					opts.Mode = SyncPartial
				}
				_, err = d.Pull(ctx, r, "main", opts)
			}
			requireOK(t, err)
			requireOK(t, d.Close())
			d, err = Open("db", &Options{FS: f})
			requireOK(t, err)
			defer d.Close()
			check(t, d, true)
		})
	}
	for _, point := range []string{"after-log", "mid-super", "before-publish", "before-response"} {
		t.Run(point, func(t *testing.T) {
			for mode := range 4 {
				f := dst.New(int64(mode))
				f.Restore("db", pending)
				d, err := Open("db", &Options{FS: f})
				requireOK(t, err)
				f.Hook = func(p string) error {
					if p == point {
						f.Crash(dst.Mode(mode))
						return dst.ErrInjectedCrash
					}
					return nil
				}
				if !stopped(func() { _, _ = d.ResolveConflict(ctx, conflicts[0], WithResolver(resolve)) }) {
					t.Fatal("checkpoint", point)
				}
				f.Hook = nil
				d, err = Open("db", &Options{FS: f})
				requireOK(t, err)
				head, err := d.Head("main")
				requireOK(t, err)
				check(t, d, head != local)
				if (point == "before-publish" || point == "before-response") && head == local {
					t.Fatal("lost durable resolution")
				}
				requireOK(t, d.Close())
			}
		})
	}
}

func TestFirstPartialPublicationSharesRefsLeaf(t *testing.T) {
	fs := dst.New(2)
	d := openNamed(t, fs, "db")
	g := d.current.Load()
	b := newReceived(g.store)
	id := Hash32{1}
	commit := chunk.EncodeCommit(Hash32{}, 1, nil)
	head := Hash32(blake3.Sum256(commit))
	ref := chunk.EncodeTree(0, []chunk.Item{{Key: []byte("main"), Val: head[:]}})
	target := Hash32(blake3.Sum256(ref))
	prior := chunk.EncodeCommit(target, 2, nil)
	owner := Hash32(blake3.Sum256(prior))
	requireOK(t, b.add(head, commit, id))
	requireOK(t, b.add(owner, prior, id))
	pair := ConflictHeads{id, "main", head, owner}
	b.meta.Set(pair.key(), "")
	stage, err := b.stage()
	requireOK(t, err)
	requireOK(t, d.publish(g, stage, "main", head))
	requireOK(t, d.Close())
	d, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer d.Close()
	pairs, err := d.Conflicts("main")
	requireOK(t, err)
	if len(pairs) != 1 || pairs[0] != pair || d.current.Load().store.Flags != 0 {
		t.Fatal("published metadata", pairs)
	}
	s, err := d.SnapshotAt(owner)
	requireOK(t, err)
	defer s.Close()
	p, ok, err := s.Get([]byte("main"))
	if !ok || err != nil || !bytes.Equal(p, head[:]) {
		t.Fatal("shared leaf", err)
	}
}

func TestInheritDeferredSubtree(t *testing.T) {
	fs := dst.New(4)
	db := openNamed(t, fs, "db")
	g := db.current.Load()
	b := newReceived(g.store)
	id := Hash32{4}
	receive := func(raw chunk.View) Hash32 {
		h := Hash32(blake3.Sum256(raw))
		requireOK(t, b.add(h, raw, id))
		return h
	}
	leaf := func(key string) chunk.View {
		return chunk.EncodeTree(0, []chunk.Item{{Key: []byte(key)}})
	}
	deferred := Hash32(blake3.Sum256(leaf("z")))
	old := chunk.Item{Key: []byte("m"), Hash: receive(leaf("m")), Count: 1}
	child := chunk.Item{Key: []byte("z"), Hash: deferred, Count: 1}
	tree := receive(chunk.EncodeTree(1, []chunk.Item{old, child}))
	tip := receive(chunk.EncodeCommit(tree, 1, nil))
	stage, err := b.stage()
	requireOK(t, err)
	requireOK(t, db.publish(g, stage, "main", tip))
	g = db.current.Load()
	for _, tc := range []struct {
		name string
		raw  chunk.View
	}{
		{"role", chunk.EncodeCommit(deferred, 2, nil)},
		{"level", chunk.EncodeTree(2, []chunk.Item{child})},
		{"count", chunk.EncodeTree(1, []chunk.Item{{Key: child.Key, Hash: deferred, Count: 2}})},
		{"upper key", chunk.EncodeTree(1, []chunk.Item{{Key: []byte("y"), Hash: deferred, Count: 1}})},
		{"lower bound", chunk.EncodeTree(1, []chunk.Item{{Key: []byte("n"), Hash: old.Hash, Count: 1}, child})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &storage.Stage{Base: g.store}
			_, err := s.Put(tc.raw)
			requireOK(t, err)
			wantErr(t, s.FinalizeMetadata(), ErrMissingLocalChunks)
		})
	}
	t.Run("undeclared target", func(t *testing.T) {
		s := &storage.Stage{Base: g.store}
		unknown := Hash32{99}
		h, err := s.Put(chunk.EncodeCommit(unknown, 3, []Hash32{tip}))
		requireOK(t, err)
		before := fs.Image("db")
		err = db.publish(g, s, "main", h)
		wantErr(t, err, ErrCorrupt)
		if errors.Is(err, ErrMissingLocalChunks) || db.current.Load() != g || !bytes.Equal(before, fs.Image("db")) {
			t.Fatal("undeclared target", err)
		}
	})
	stage = &storage.Stage{Base: g.store}
	newTree, err := stage.Put(chunk.EncodeTree(1, []chunk.Item{child}))
	requireOK(t, err)
	next, err := stage.Put(chunk.EncodeCommit(newTree, 3, []Hash32{tip}))
	requireOK(t, err)
	requireOK(t, db.publish(g, stage, "main", next))
	requireOK(t, db.Close())
	db, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer db.Close()
	m := db.current.Load().store.Meta
	if !m.Missing(chunk.Edge{Owner: newTree, Role: chunk.ChildRole}, deferred) ||
		!m.Missing(chunk.Edge{Owner: tree, Role: chunk.ChildRole, Slot: 1}, deferred) || m.Remote != id {
		t.Fatal("inherited subtree or source missing")
	}
}

func TestPartialUpdateReportsDeferredLeaf(t *testing.T) {
	const oldBoundary, newBoundary, deferredKey, lastKey = "b392", "a2", "c0", "d6"
	ctx := t.Context()
	value := bytes.Repeat([]byte("v"), 1024)
	remote := dst.NewRemote()
	source := openNamed(t, dst.New(1), "src")
	head, err := source.Update("main", func(tx WriteTx) error {
		for _, key := range []string{oldBoundary, deferredKey, lastKey} {
			if err := tx.Put([]byte(key), value); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(t, err)
	_, err = source.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, err)
	fs := dst.New(2)
	db := openNamed(t, fs, "db")
	_, err = db.Pull(ctx, remote, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	readAndFlush := func(keys ...string) {
		t.Helper()
		s, err := db.SnapshotAtContext(ctx, head)
		requireOK(t, err)
		defer s.Close()
		for _, key := range keys {
			got, ok, err := s.Get([]byte(key))
			if err != nil || !ok || !bytes.Equal(got, value) {
				t.Fatalf("read %q: found %v, err %v", key, ok, err)
			}
		}
		requireOK(t, db.FlushCache(ctx))
	}
	readAndFlush(oldBoundary, lastKey)
	moveBoundary := func(tx WriteTx) error {
		if err := tx.Delete([]byte(oldBoundary)); err != nil {
			return err
		}
		return tx.Put([]byte(newBoundary), value)
	}
	before := fs.Image("db")
	_, err = db.Update("main", moveBoundary)
	wantErr(t, err, ErrMissingLocalChunks)
	var missing *MissingChunksError
	want := Hash32(blake3.Sum256(chunk.EncodeTree(0, []chunk.Item{{Key: []byte(deferredKey), Val: value}})))
	if errors.Is(err, ErrCorrupt) || !errors.As(err, &missing) || len(missing.Hashes) != 1 || missing.Hashes[0] != want {
		t.Fatalf("missing leaf %x: got %#v", want, err)
	}
	current, err := db.Head("main")
	requireOK(t, err)
	if current != head || !bytes.Equal(before, fs.Image("db")) {
		t.Fatal("partial update published a change")
	}
	readAndFlush(deferredKey)
	next, err := db.Update("main", moveBoundary)
	requireOK(t, err)
	s, err := db.SnapshotAt(next)
	requireOK(t, err)
	defer s.Close()
	if _, ok, err := s.Get([]byte(oldBoundary)); err != nil || ok {
		t.Fatal("old boundary after retry", ok, err)
	}
	if got, ok, err := s.Get([]byte(newBoundary)); err != nil || !ok || !bytes.Equal(got, value) {
		t.Fatal("new boundary after retry", ok, err)
	}
}

func receiveTestCommit(t *testing.T, b *received, id Hash32, stamp int64, root Hash32) Hash32 {
	t.Helper()
	raw := chunk.EncodeCommit(root, stamp, nil)
	h := Hash32(blake3.Sum256(raw))
	requireOK(t, b.add(h, raw, id))
	return h
}

func TestMetadataLeafMaterializesDeferredRawRoot(t *testing.T) {
	fs := dst.New(7)
	db := openNamed(t, fs, "db")
	g := db.current.Load()
	b := newReceived(g.store)
	id := Hash32{7}
	left := receiveTestCommit(t, b, id, 1, Hash32{})
	right := receiveTestCommit(t, b, id, 2, Hash32{})
	rows := make([]Entry, 400)
	for i := range rows {
		pair := ConflictHeads{id, fmt.Sprintf("branch%03d", i), left, right}
		rows[i].Key = []byte(pair.key())
		b.meta.Set(pair.key(), "")
	}
	tree := oracle{}
	root := tree.tree(rows)
	target := root
	for v := chunk.View(tree[target]); v.Kind() == chunk.Internal; v = chunk.View(tree[target]) {
		target = v.Item(v.Len() - 1).Hash
	}
	if target == root {
		t.Fatal("expected a multi-level management tree")
	}
	owner := receiveTestCommit(t, b, id, 3, target)
	if !b.meta.Target(target) {
		t.Fatal("missing raw root was not recorded")
	}
	stage, err := b.stage()
	requireOK(t, err)
	requireOK(t, db.publish(g, stage, "main", owner))
	requireOK(t, db.Close())
	db, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer db.Close()
	store := db.current.Load().store
	if store.Flags != 0 || store.MetaRoot != root {
		t.Fatal("deferred edge remained in the management tree")
	}
	requireOK(t, db.View("main", func(s Snapshot) error {
		_, ok, err := s.Get(rows[len(rows)-1].Key)
		if err != nil || !ok {
			t.Fatal("shared management leaf", err)
		}
		return nil
	}))
}

func TestCompactRetainsMaterializedMetadataLeaf(t *testing.T) {
	fs := dst.New(8)
	db := openNamed(t, fs, "db")
	g := db.current.Load()
	b := newReceived(g.store)
	id := Hash32{8}
	left := receiveTestCommit(t, b, id, 1, Hash32{})
	right := receiveTestCommit(t, b, id, 2, Hash32{})
	var rows []Entry
	for i := 0; len(rows) < 160; i++ {
		k := (ConflictHeads{id, fmt.Sprintf("k%06d", i), left, right}).key()
		digest := blake3.Sum256(append([]byte{0}, k...))
		if uint64(little.Uint32(digest[:])) < uint64(8+len(k))<<20 {
			continue
		}
		rows = append(rows, Entry{Key: []byte(k)})
		b.meta.Set(k, "")
	}
	// The first 16 KiB leaf fits 141, 142, then 143 conflict entries as boundaries disappear.
	target := oracle{}.tree(rows[142:])
	owner := receiveTestCommit(t, b, id, 3, target)
	orphan := receiveTestCommit(t, b, id, 4, Hash32{11})
	stage, err := b.stage()
	requireOK(t, err)
	requireOK(t, db.publish(g, stage, "main", owner))
	if !db.current.Load().store.Meta.Target(target) {
		t.Fatal("expected raw root to be deferred before compaction")
	}
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	requireOK(t, db.Close())
	db, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer db.Close()
	store := db.current.Load().store
	if store.Flags != 0 || store.MetaRoot != (oracle{}).tree(rows) {
		t.Fatal("unexpected compacted metadata")
	}
	_, err = store.Lookup(orphan)
	wantErr(t, err, ErrChunkNotFound)
	requireOK(t, db.View("main", func(s Snapshot) error {
		_, ok, err := s.Get(rows[142].Key)
		if !ok || err != nil {
			t.Fatal("materialized raw root", err)
		}
		return nil
	}))
}

func TestCompactWithDeferredParentSchema(t *testing.T) {
	ctx := t.Context()
	r := dst.NewRemote()
	src := openNamed(t, dst.New(1), "src")
	seedTable(t, src)
	_, err := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	fs := dst.New(2)
	d := openNamed(t, fs, "db")
	_, err = d.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	s := typedSchema()
	var mid Hash32
	for i := range 2 {
		s.Version++
		s.Tables[0].Fields[i].Deprecated = true
		h, e := src.Update("main", func(tx WriteTx) error { return tx.SetSchema(s) })
		requireOK(t, e)
		if i == 0 {
			mid = h
		}
	}
	_, err = src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = d.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	requireOK(t, d.Close())
	d, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	raw, err := d.current.Load().store.Borrow(mid)
	requireOK(t, err)
	edge := chunk.Edge{Owner: mid, Role: chunk.SchemaRole}
	if !d.current.Load().store.Meta.Missing(edge, raw.SchemaHash()) {
		t.Fatal("expected intermediate schema boundary")
	}
	fs.Restore("unrecorded", fs.Image("db"))
	f, err := fs.OpenOwned("unrecorded")
	requireOK(t, err)
	unrecorded, _, err := storage.Recover(f)
	requireOK(t, err)
	unrecorded.Meta = &storage.Metadata{}
	_, err = storage.Mark(ctx, unrecorded)
	requireOK(t, unrecorded.Release())
	requireOK(t, f.Close())
	wantErr(t, err, ErrCorrupt)
	_, err = d.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	requireOK(t, d.Close())
	d, err = Open("db", &Options{FS: fs})
	requireOK(t, err)
	defer d.Close()
	_, err = d.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	view, err := d.SnapshotAt(mid)
	requireOK(t, err)
	defer view.Close()
	sc, err := view.Schema()
	requireOK(t, err)
	if sc.Version != 2 || d.current.Load().store.Flags != 0 {
		t.Fatal("schema restoration")
	}
}

func TestResolvedMissingValidatesRetainedHeads(t *testing.T) {
	for _, kind := range []string{"branch", "conflict", "pending"} {
		t.Run(kind, func(t *testing.T) {
			fs := dst.New(19)
			db := openNamed(t, fs, "db")
			g := db.current.Load()
			b := newReceived(g.store)
			id := Hash32{8}
			head := receiveTestCommit(t, b, id, 1, Hash32{})
			var rows []chunk.Item
			if kind == "branch" {
				rows = []chunk.Item{{Key: []byte("z"), Val: []byte("new value")}}
			} else {
				rows = []chunk.Item{{Key: []byte("alias"), Val: head[:]}, {Key: []byte("main"), Val: head[:]}}
			}
			target := Hash32(blake3.Sum256(chunk.EncodeTree(0, rows)))
			parent := chunk.EncodeTree(1, []chunk.Item{{Key: rows[len(rows)-1].Key, Count: 99, Hash: target}})
			root := Hash32(blake3.Sum256(parent))
			requireOK(t, b.add(root, parent, id))
			invalid := receiveTestCommit(t, b, id, 2, root)
			requireOK(t, b.verify(invalid))
			switch kind {
			case "conflict":
				b.meta.Set((ConflictHeads{id, "main", head, invalid}).key(), "")
			case "pending":
				value := append([]byte(nil), invalid[:]...)
				value = append(value, bytes.Repeat([]byte{1}, 16)...)
				b.meta.Set(storage.BranchKey(5, id, "main"), string(append(value, 0, 0)))
			}
			stage, err := b.stage()
			requireOK(t, err)
			requireOK(t, db.publish(g, stage, "main", head))
			if kind == "branch" {
				requireOK(t, db.BranchAt("deferred", invalid))
			}
			g = db.current.Load()
			before := fs.Image("db")
			for _, fault := range []error{io.ErrClosedPipe, nil} {
				g.store.OnBorrow = func(h Hash32) error {
					if h == invalid {
						return fault
					}
					return nil
				}
				if kind == "branch" {
					_, err = db.Update("main", func(tx WriteTx) error { return tx.Put(rows[0].Key, rows[0].Val) })
				} else {
					err = db.Branch("alias", "main")
				}
				want := fault
				if want == nil {
					want = ErrCorrupt
				}
				wantErr(t, err, want)
				if db.current.Load() != g || !bytes.Equal(before, fs.Image("db")) {
					t.Fatal("published invalid resolved edge")
				}
			}
			g.store.OnBorrow = nil
		})
	}
}
