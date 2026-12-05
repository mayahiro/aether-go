package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/storage"
)

func materializes(b *received, h Hash32) bool {
	var rows []Entry
	for k, v := range b.meta.Entries("") {
		rows = append(rows, Entry{[]byte(k), []byte(v)})
	}
	nodes := oracle{}
	nodes.tree(rows)
	return nodes[h] != nil
}
func finalizationFixture(t *testing.T) (*cacheFixture, Hash32, Hash32, Hash32, Hash32) {
	t.Helper()
	f := newCacheFixture(t)
	id := f.remote.ID()
	local := func(raw chunk.View) Hash32 { return f.object(t, raw, true) }
	remote := func(raw chunk.View) Hash32 { return f.object(t, raw, false) }
	left := local(chunk.EncodeCommit(Hash32{}, 1, nil))
	right := local(chunk.EncodeCommit(Hash32{}, 2, nil))
	var rows []Entry
	for i := 0; len(rows) < 160; i++ {
		k := (ConflictHeads{id, fmt.Sprintf("k%06d", i), left, right}).key()
		digest := blake3.Sum256(append([]byte{0}, k...))
		if uint64(little.Uint32(digest[:])) >= uint64(8+len(k))<<20 {
			rows = append(rows, Entry{Key: []byte(k)})
		}
	}
	y := remote(chunk.EncodeBlob(blobValue))
	x := remote(chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x"), Hash: y}}))
	h := remote(chunk.EncodeTree(1, []chunk.Item{{Key: []byte("x"), Hash: x, Count: 1}}))
	for start := 130; start < 150; start++ {
		target := oracle{}.tree(rows[start:])
		p := remote(chunk.EncodeTree(1, []chunk.Item{{Key: rows[len(rows)-1].Key, Hash: target, Count: 999}}))
		f.b = newReceived(f.db.current.Load().store)
		local(f.remote.Chunks[left])
		local(f.remote.Chunks[right])
		for _, row := range rows {
			f.b.meta.Set(string(row.Key), "")
		}
		tip := local(chunk.EncodeCommit(p, 3, nil))
		goodHead := local(chunk.EncodeCommit(h, 4, nil))
		for i := range 8 {
			local(chunk.EncodeCommit(p, int64(20+i), nil))
		}
		if materializes(f.b, target) {
			continue
		}
		probe := &received{base: f.b.base, chunks: map[Hash32]chunk.View{}, meta: storage.EditMeta(&f.b.meta.Metadata)}
		requireOK(t, probe.add(p, f.remote.Chunks[p], id))
		if !materializes(probe, target) {
			continue
		}
		for _, key := range []Hash32{h, x} {
			requireOK(t, probe.add(key, f.remote.Chunks[key], id))
		}
		if !materializes(probe, target) {
			continue
		}
		f.install(t, tip, goodHead)
		return f, p, h, x, goodHead
	}
	t.Fatal("management leaf fixture did not materialize")
	return nil, Hash32{}, Hash32{}, Hash32{}, Hash32{}
}
func TestFinalizationIsolationWithTriageParent(t *testing.T) {
	f, p, h, x, head := finalizationFixture(t)
	g := f.db.current.Load()
	id := f.remote.ID()
	c := &f.db.fetch
	requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, p}, f.remote.Chunks[p]))
	c.quarantinedEver = map[fetchKey]bool{{id, h}: true}
	requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, h}, f.remote.Chunks[h]))
	requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, x}, f.remote.Chunks[x]))
	if c.triage[fetchKey{id, h}] == nil || c.triage[fetchKey{id, x}] == nil {
		t.Fatal("valid subtree absent from triage")
	}
	before := f.fs.Image("db")
	f.remote.Before = func(string) error { return ErrRemoteUnavailable }
	wantErr(t, f.db.FlushCache(t.Context()), ErrCorruptChunk)
	if g != f.db.current.Load() || !bytes.Equal(before, f.fs.Image("db")) || !c.quarantined[fetchKey{id, p}] || len(c.pending) != 2 {
		t.Fatal("finalized corrupt candidates", len(c.pending), len(c.quarantined))
	}
	requireOK(t, f.db.FlushCache(t.Context()))
	e := f.db.admitPending(t.Context(), fetchKey{id, p}, f.remote.Chunks[p])
	wantErr(t, e, ErrCorruptChunk)
	requireOK(t, f.db.Close())
	db, e := Open("db", &Options{FS: f.fs})
	requireOK(t, e)
	defer db.Close()
	snap, e := db.SnapshotAt(head)
	requireOK(t, e)
	defer snap.Close()
	for _, k := range []Hash32{h, x} {
		if _, e = db.current.Load().store.Lookup(k); e != nil {
			t.Fatal("missing offline subtree", e)
		}
	}
}

func TestFlushPreservesReadThroughTriageAndWaitingParent(t *testing.T) {
	f := newCacheFixture(t)
	rows := TableSchema{TableID: 1, Name: "rows", Fields: []FieldSchema{{Name: "value", Type: FieldInt64}}}
	extra := TableSchema{TableID: 2, Name: "extra", Fields: rows.Fields}
	leaf := func(table TableSchema, key string, value int64) chunk.Item {
		t.Helper()
		raw, err := (RecordBuilder{Values: []any{value}}).Encode(&table)
		requireOK(t, err)
		k := primary(nil, table.TableID, []byte(key))
		h := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: k, Val: raw}}), false)
		return chunk.Item{Key: k, Hash: h, Count: 1}
	}
	node := func(level byte, children ...chunk.Item) chunk.Item {
		v := chunk.EncodeTree(level, children)
		return chunk.Item{Key: children[len(children)-1].Key, Hash: f.object(t, v, false), Count: v.Count()}
	}
	target := leaf(rows, "a", 42)
	shared := node(1, target, leaf(rows, "b", 23))
	sibling := node(1, leaf(extra, "c", 17))
	mainRoot := node(3, node(2, shared, sibling))
	sideRoot := node(2, shared, sibling, node(1, leaf(extra, "d", 7)))
	pull := func(branch string, root chunk.Item, tables ...TableSchema) {
		t.Helper()
		schema, err := chunk.EncodeSchema(Schema{Version: 1, Tables: tables})
		requireOK(t, err)
		head := f.object(t, chunk.EncodeCommitRoots(Hash32{}, root.Hash, f.object(t, schema, false), 1, nil), false)
		f.remote.Refs[branch] = RefState{Commit: &head, Version: fmt.Sprintf("%032x", 1), ETag: "\"v\""}
		_, err = f.db.Pull(t.Context(), f.remote, branch, SyncOptions{Mode: SyncPartial})
		requireOK(t, err)
	}
	checkRow := func(db *DB, branch string, table TableSchema, key string, want int64) {
		t.Helper()
		err := db.View(branch, func(s Snapshot) error {
			c, err := s.Table(table.TableID)
			if err != nil {
				return err
			}
			row, ok, err := c.Get([]byte(key))
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("missing row %q", key)
			}
			value, present, err := row.Int64(0)
			if err == nil && (!present || value != want) {
				return fmt.Errorf("row %q: value %d, present %t, want %d", key, value, present, want)
			}
			return err
		})
		requireOK(t, err)
	}

	pull("main", mainRoot, rows)
	pull("side", sideRoot, rows, extra)
	checkRow(f.db, "side", rows, "b", 23)
	checkRow(f.db, "side", extra, "c", 17)
	requireOK(t, f.db.DeleteBranch("side"))
	_, err := f.db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if f.remote.Gets[shared.Hash] != 1 || f.remote.Gets[target.Hash] != 0 {
		t.Fatal("expected only the shared parent to have been fetched on the target path")
	}
	checkRow(f.db, "main", rows, "a", 42)
	if f.remote.Gets[shared.Hash] != 1 || f.remote.Gets[target.Hash] != 1 {
		t.Fatal("expected the target to be fetched through the cached parent")
	}

	f.remote.Before = func(string) error { return ErrRemoteUnavailable }
	wantErr(t, f.db.FlushCache(t.Context()), ErrCorruptChunk)
	requireOK(t, f.db.FlushCache(t.Context()))
	requireOK(t, f.db.Close())
	offline, err := Open("db", &Options{FS: f.fs})
	requireOK(t, err)
	defer offline.Close()
	checkRow(offline, "main", rows, "a", 42)
}

func TestFlushSelectionBoundsAndResumption(t *testing.T) {
	for _, badCount := range []int{1, 3} {
		for _, interrupt := range []int{0, 2, 5} {
			f := newCacheFixture(t)
			const total = 32
			var nodes []chunk.Item
			bad := map[Hash32]bool{}
			for i := range total {
				key := []byte(fmt.Sprintf("%02d", i))
				v := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: key}}), false)
				count := uint64(1)
				if i%10 == 0 && len(bad) < badCount {
					bad[v] = true
					count++
				}
				nodes = append(nodes, chunk.Item{Key: key, Hash: v, Count: count})
			}
			root := f.object(t, chunk.EncodeTree(1, nodes), true)
			h := f.object(t, chunk.EncodeCommit(root, 1, nil), true)
			f.install(t, h)
			for _, node := range slices.Backward(nodes) {
				f.addPending(node.Hash)
			}
			g := f.db.current.Load()
			checks := 0
			g.store.OnBorrow = func(k Hash32) error {
				if k == h {
					checks++
					if checks == interrupt {
						return io.ErrClosedPipe
					}
				}
				return nil
			}
			before := f.fs.Image("db")
			err := f.db.FlushCache(t.Context())
			wantErr(t, err, ErrCorruptChunk)
			g.store.OnBorrow = nil
			if !bytes.Equal(before, f.fs.Image("db")) || f.db.current.Load() != g {
				t.Fatal("selection wrote storage")
			}
			if checks > 1+2*badCount*bits.Len(total-1) {
				t.Fatal(total, badCount, checks)
			}
			if interrupt == 0 {
				t.Logf("N=%d k=%d full head verifications=%d", total, badCount, checks)
			} else {
				wantErr(t, err, io.ErrClosedPipe)
				if len(f.db.fetch.triage) == 0 {
					t.Fatal("unprocessed candidates lost")
				}
				for key := range f.db.fetch.triage {
					if !bad[key.h] {
						requireOK(t, f.db.admitPending(t.Context(), key, f.remote.Chunks[key.h]))
						break
					}
				}
			}
			f.remote.Before = func(string) error { return ErrRemoteUnavailable }
			for attempt := 0; attempt < 3; attempt++ {
				e := f.db.FlushCache(t.Context())
				if e == nil {
					break
				}
				wantErr(t, e, ErrCorruptChunk)
			}
			requireOK(t, f.db.Close())
			db, e := Open("db", &Options{FS: f.fs})
			requireOK(t, e)
			for _, node := range nodes {
				_, e := db.current.Load().store.Lookup(node.Hash)
				if bad[node.Hash] {
					wantErr(t, e, ErrChunkNotFound)
				} else {
					requireOK(t, e)
				}
			}
			requireOK(t, db.Close())
		}
	}
}
func TestSharedStageRollbackAndContext(t *testing.T) {
	f := newCacheFixture(t)
	blob := f.object(t, chunk.EncodeBlob(blobValue), false)
	leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x"), Hash: blob}}), true)
	head := f.object(t, chunk.EncodeCommit(leaf, 1, nil), true)
	f.install(t, head)
	snap, e := f.db.SnapshotAt(head)
	requireOK(t, e)
	defer snap.Close()
	g := f.db.current.Load()
	refs := g.refs.Load()
	n := 0
	g.store.OnBorrow = func(h Hash32) error {
		if h == head {
			n++
			if n == 2 {
				return io.ErrClosedPipe
			}
		}
		return nil
	}
	_, _, e = snap.Get([]byte("x"))
	wantErr(t, e, io.ErrClosedPipe)
	g.store.OnBorrow = nil
	if g.refs.Load() != refs || len(f.db.fetch.pending) != 0 {
		t.Fatal("shared failure leaked")
	}
	v, ok, e := snap.Get([]byte("x"))
	if !ok || !bytes.Equal(v, blobValue) || e != nil {
		t.Fatal("retry", ok, e)
	}
	fresh, e := f.db.SnapshotAt(head)
	requireOK(t, e)
	defer fresh.Close()
	v2, ok, e := fresh.Get([]byte("x"))
	if !ok || !bytes.Equal(v2, v) || e != nil {
		t.Fatal("fresh", ok, e)
	}
	c := &f.db.fetch
	c.stageLock.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	ch := make(chan error, 1)
	go func() { ch <- f.db.admitPending(ctx, fetchKey{f.remote.ID(), blob}, f.remote.Chunks[blob]) }()
	cancel()
	e = await(t, ch)
	c.stageLock.Unlock()
	if !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

func TestSelectionRevisitsSharedBlob(t *testing.T) {
	f := newCacheFixture(t)
	var targets []Hash32
	for i := range 4 {
		targets = append(targets, f.object(t, chunk.EncodeBlob(bytes.Repeat([]byte{byte(i)}, 3000)), false))
	}
	a := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("a"), Hash: targets[0]}}), false)
	var items []chunk.Item
	for i, h := range targets {
		items = append(items, chunk.Item{Key: []byte{byte('a' + i)}, Hash: h})
	}
	d := f.object(t, chunk.EncodeTree(0, items), false)
	c := f.object(t, chunk.EncodeTree(1, []chunk.Item{{Key: []byte("d"), Count: 4, Hash: d}}), false)
	b := f.object(t, chunk.EncodeTree(2, []chunk.Item{{Key: []byte("d"), Count: 4, Hash: c}}), false)
	schema := f.schema(t, "rows", FieldString, true)
	left := f.object(t, chunk.EncodeCommitRoots(Hash32{}, a, schema, 1, nil), true)
	right := f.object(t, chunk.EncodeCommit(b, 2, nil), true)
	f.install(t, left, right)
	for _, h := range append(targets, a, b, c, d) {
		f.addPending(h)
	}
	wantErr(t, f.db.FlushCache(t.Context()), ErrCorruptChunk)
	if len(f.db.fetch.pending) != 7 || f.db.fetch.pending[fetchKey{f.remote.ID(), targets[0]}] == nil {
		t.Fatal("lost blob on the longer path")
	}
	requireOK(t, f.db.Close())
	db, e := Open("db", &Options{FS: f.fs})
	requireOK(t, e)
	defer db.Close()
	requireOK(t, db.View("branch0", func(s Snapshot) error {
		v, ok, e := s.Get([]byte("a"))
		if !ok || len(v) != 3000 {
			t.Fatal(ok, len(v))
		}
		return e
	}))
}
func TestCompactOverlayRejectsMaterializedCandidate(t *testing.T) {
	f, p, _, _, _ := finalizationFixture(t)
	g := f.db.current.Load()
	requireOK(t, f.db.admitPending(t.Context(), fetchKey{f.remote.ID(), p}, f.remote.Chunks[p]))
	before := f.fs.Image("db")
	_, e := f.db.Compact(t.Context(), RetentionPolicy{})
	wantErr(t, e, ErrCorruptChunk)
	if !bytes.Equal(before, f.fs.Image("db")) || f.db.current.Load() != g || f.db.recovery.Load() {
		t.Fatal("replaced incompatible candidate")
	}
	wantErr(t, f.db.FlushCache(t.Context()), ErrCorruptChunk)
	requireOK(t, f.db.Close())
}
func TestPartialPullChecksPendingOverlay(t *testing.T) {
	f := newCacheFixture(t)
	sh := f.schema(t, "a", FieldString, true)
	val, e := (RecordBuilder{Values: []any{string(bytes.Repeat([]byte("p"), 3000))}}).Encode(&TableSchema{Fields: []FieldSchema{{Type: FieldString}}})
	requireOK(t, e)
	blob := f.object(t, chunk.EncodeBlob(val), false)
	leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: primary(nil, 1, []byte("x")), Hash: blob}}), true)
	left := f.object(t, chunk.EncodeCommitRoots(Hash32{}, leaf, sh, 1, nil), true)
	right := f.object(t, chunk.EncodeCommitRoots(Hash32{}, leaf, f.schema(t, "b", FieldBool, false), 2, nil), false)
	f.install(t, left)
	g := f.db.current.Load()
	requireOK(t, f.db.View("main", func(s Snapshot) error {
		c, e := s.Table(1)
		if e != nil {
			return e
		}
		_, _, e = c.Get([]byte("x"))
		return e
	}))
	before := f.fs.Image("db")
	f.remote.Refs["other"] = RefState{Commit: &right, Version: fmt.Sprintf("%032x", 1), ETag: "\"v\""}
	_, e = f.db.Pull(t.Context(), f.remote, "other", SyncOptions{Mode: SyncPartial})
	wantErr(t, e, ErrCorruptChunk)
	if g != f.db.current.Load() || !bytes.Equal(before, f.fs.Image("db")) || len(f.db.fetch.pending) != 1 || !g.store.Meta.Target(blob) {
		t.Fatal("altered publication or original metadata")
	}
	requireOK(t, f.db.FlushCache(t.Context()))
	requireOK(t, f.db.Close())
}
