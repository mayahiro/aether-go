package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

type cacheFixture struct {
	db     *DB
	fs     *dst.FS
	remote *dst.Remote
	b      *received
}

func newCacheFixture(t *testing.T) *cacheFixture {
	t.Helper()
	fs := dst.New(55)
	r := dst.NewRemote()
	db, e := Open("db", &Options{FS: fs, Remote: r})
	requireOK(t, e)
	t.Cleanup(func() { db.Close() })
	return &cacheFixture{db, fs, r, newReceived(db.current.Load().store)}
}
func (f *cacheFixture) object(t *testing.T, p chunk.View, local bool) Hash32 {
	t.Helper()
	h := Hash32(blake3.Sum256(p))
	f.remote.Chunks[h] = p
	if local {
		requireOK(t, f.b.add(h, p, f.remote.ID()))
	}
	return h
}
func (f *cacheFixture) install(t *testing.T, heads ...Hash32) {
	t.Helper()
	g := f.db.current.Load()
	s, e := f.b.stage()
	requireOK(t, e)
	requireOK(t, f.db.publish(g, s, "main", heads[0]))
	for i, h := range heads[1:] {
		requireOK(t, f.db.BranchAt(fmt.Sprintf("branch%d", i), h))
	}
	g = f.db.current.Load()
	requireOK(t, g.store.Meta.VerifyHeads(g.store, g.names))
}
func (f *cacheFixture) addPending(h Hash32) {
	c := &f.db.fetch
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == nil {
		c.pending = map[fetchKey]chunk.View{}
	}
	c.pending[fetchKey{f.remote.ID(), h}] = f.remote.Chunks[h]
	c.epoch++
}
func (f *cacheFixture) schema(t *testing.T, name string, kind FieldType, local bool) Hash32 {
	s, e := chunk.EncodeSchema(Schema{Version: 1, Tables: []TableSchema{{TableID: 1, Name: name, Fields: []FieldSchema{{FieldID: 0, Name: "v", Type: kind}}}}})
	requireOK(t, e)
	return f.object(t, s, local)
}
func TestDiffPreflightAndDeferredEvolution(t *testing.T) {
	for _, table := range []bool{false, true} {
		for _, lateSchema := range []bool{false, true} {
			for _, closed := range []bool{false, true} {
				f := newCacheFixture(t)
				parentSchema := f.schema(t, "parent", FieldInt64, !lateSchema)
				parent := f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, parentSchema, 1, nil), false)
				grand := f.object(t, chunk.EncodeCommit(Hash32{}, -1, nil), false)
				unrecorded := f.object(t, chunk.EncodeCommit(Hash32{}, 1, []Hash32{grand}), false)
				sh := f.schema(t, "child", FieldInt64, true)
				blob := f.object(t, chunk.EncodeBlob(blobValue), false)
				leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x"), Hash: blob}}), true)
				child := f.object(t, chunk.EncodeCommitRoots(leaf, Hash32{}, sh, 2, []Hash32{parent}), true)
				q := f.object(t, chunk.EncodeCommit(leaf, 4, []Hash32{unrecorded}), true)
				f.install(t, child, q)
				read := func(a, b Hash32) error {
					if table {
						for _, e := range f.db.DiffTableCommits(t.Context(), 1, a, b) {
							if e != nil {
								return e
							}
						}
					} else {
						for _, e := range f.db.DiffCommits(a, b) {
							if e != nil {
								return e
							}
						}
					}
					return nil
				}
				for _, invalid := range []Hash32{{99}, blob, leaf, grand} {
					for _, pair := range [][2]Hash32{{unrecorded, invalid}, {invalid, unrecorded}} {
						wantErr(t, read(pair[0], pair[1]), ErrCommitNotFound)
					}
				}
				if len(f.remote.Gets) != 0 {
					t.Fatal("preflight contacted remote", f.remote.Gets)
				}
				if closed {
					var once sync.Once
					f.remote.Before = func(op string) error {
						if op == "get" {
							once.Do(func() { requireOK(t, f.db.Close()) })
						}
						return nil
					}
				}
				err := read(parent, q)
				if !lateSchema || table {
					wantErr(t, err, ErrCorruptChunk)
				} else {
					requireOK(t, err)
					if !closed {
						snap, e := f.db.SnapshotAt(parent)
						if snap != nil {
							snap.Close()
						}
						wantErr(t, e, ErrCorruptChunk)
					}
				}
				if f.db.fetch.pending[fetchKey{f.remote.ID(), parentSchema}] != nil {
					t.Fatal("invalid schema admitted")
				}
				requireOK(t, f.db.Close())
			}
		}
	}
}
func TestDiffCutAndDeclaredParent(t *testing.T) {
	for _, table := range []bool{false, true} {
		for _, declared := range []bool{false, true} {
			f := newCacheFixture(t)
			sh := f.schema(t, "rows", FieldInt64, true)
			parent := f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, sh, 1, nil), false)
			cut := chunk.EncodeCommitRoots(Hash32{}, Hash32{}, sh, 2, []Hash32{parent})
			cutHead := f.object(t, cut, false)
			f.b.meta.Set(storage.HistoryKey(cutHead, 0), string(parent[:]))
			f.object(t, cut, true)
			other := parent
			if !declared {
				other = f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, sh, 0, nil), false)
			}
			head := f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, sh, 3, []Hash32{other}), true)
			f.install(t, head, cutHead)
			diff := func() error {
				if table {
					for _, err := range f.db.DiffTableCommits(t.Context(), 1, parent, cutHead) {
						return err
					}
				} else {
					for _, err := range f.db.DiffCommits(parent, cutHead) {
						return err
					}
				}
				return nil
			}
			if !declared {
				wantErr(t, diff(), ErrCommitNotFound)
				if len(f.remote.Gets) != 0 {
					t.Fatal("cut-only endpoint triggered a fetch")
				}
			} else {
				f.remote.Before = func(string) error { return ErrRemoteUnavailable }
				wantErr(t, diff(), ErrRemoteUnavailable)
				f.remote.Before = nil
				valid := f.remote.Chunks[parent]
				f.remote.Chunks[parent] = cut
				wantErr(t, diff(), ErrCorruptChunk)
				f.remote.Chunks[parent] = valid
				requireOK(t, diff())
			}
			requireOK(t, f.db.Close())
		}
	}
}

func TestMergeParentsShareAdmission(t *testing.T) {
	for _, table := range []bool{false, true} {
		for _, parallel := range []bool{false, true} {
			f := newCacheFixture(t)
			s := f.schema(t, "rows", FieldInt64, true)
			var parents []Hash32
			for i := range 2 {
				parents = append(parents, f.object(t, chunk.EncodeCommitRoots(Hash32{}, Hash32{}, s, int64(i), nil), false))
			}
			head := f.object(t, chunk.EncodeCommit(Hash32{}, 4, parents), true)
			f.install(t, head)
			read := func(p Hash32) error {
				if table {
					for _, e := range f.db.DiffTableCommits(t.Context(), 1, head, p) {
						if e != nil {
							return e
						}
					}
				} else {
					for _, e := range f.db.DiffCommits(head, p) {
						if e != nil {
							return e
						}
					}
				}
				return nil
			}
			ch := make(chan error, 2)
			var results []error
			for _, p := range parents {
				if parallel {
					go func() { ch <- read(p) }()
				} else {
					results = append(results, read(p))
				}
			}
			if parallel {
				results = []error{await(t, ch), await(t, ch)}
			}
			if results[0] != nil && results[1] == nil {
				results[0], results[1] = results[1], results[0]
			}
			requireOK(t, results[0])
			wantErr(t, results[1], ErrCorruptChunk)
			if len(f.db.fetch.pending) != 1 {
				t.Fatal("lost first parent", len(f.db.fetch.pending))
			}
			requireOK(t, f.db.FlushCache(t.Context()))
			requireOK(t, f.db.Close())
		}
	}
}
func TestSharedLeafChecksAllSchemas(t *testing.T) {
	for _, closed := range []bool{false, true} {
		f := newCacheFixture(t)
		a := f.schema(t, "a", FieldString, true)
		b := f.schema(t, "b", FieldBool, true)
		raw, e := (RecordBuilder{Values: []any{string(bytes.Repeat([]byte("s"), 3000))}}).Encode(&TableSchema{Fields: []FieldSchema{{Type: FieldString}}})
		requireOK(t, e)
		blob := f.object(t, chunk.EncodeBlob(raw), false)
		leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: primary(nil, 1, []byte("x")), Hash: blob}}), true)
		left := f.object(t, chunk.EncodeCommitRoots(Hash32{}, leaf, a, 1, nil), true)
		right := f.object(t, chunk.EncodeCommitRoots(Hash32{}, leaf, b, 2, nil), true)
		f.install(t, left, right)
		snap, e := f.db.SnapshotAt(left)
		requireOK(t, e)
		c, e := snap.Table(1)
		requireOK(t, e)
		if closed {
			requireOK(t, f.db.Close())
		}
		_, _, e = c.Get([]byte("x"))
		wantErr(t, e, ErrCorruptChunk)
		if len(f.db.fetch.pending) != 0 {
			t.Fatal("invalid shared blob accepted")
		}
		requireOK(t, snap.Close())
		requireOK(t, f.db.Close())
	}
}
func TestWaitingAndTriageDescendants(t *testing.T) {
	f := newCacheFixture(t)
	bad := f.object(t, chunk.EncodeBlob(bytes.Repeat([]byte{2}, 3000)), false)
	x := f.object(t, chunk.EncodeBlob(blobValue), false)
	l := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("z"), Hash: x}}), false)
	parent := f.object(t, chunk.EncodeTree(1, []chunk.Item{{Key: []byte("a"), Hash: bad, Count: 1}, {Key: []byte("z"), Hash: l, Count: 1}}), false)
	h := f.object(t, chunk.EncodeCommit(parent, 1, nil), true)
	f.install(t, h)
	f.addPending(bad)
	snap, e := f.db.SnapshotAt(h)
	requireOK(t, e)
	v, ok, e := snap.Get([]byte("z"))
	requireOK(t, e)
	if !ok || !bytes.Equal(v, blobValue) {
		t.Fatal("value")
	}
	c := &f.db.fetch
	for _, k := range []Hash32{parent, l, x} {
		key := fetchKey{f.remote.ID(), k}
		if c.triage[key] == nil || c.pending[key] != nil || c.quarantined[key] {
			t.Fatal("lost or misclassified descendant", k)
		}
	}
	requireOK(t, snap.Close())
	f.remote.Before = func(string) error { return ErrRemoteUnavailable }
	before := f.fs.Image("db")
	g := f.db.current.Load()
	wantErr(t, f.db.FlushCache(t.Context()), ErrCorruptChunk)
	if f.db.current.Load() != g || !bytes.Equal(before, f.fs.Image("db")) || c.pubDone != nil || !c.quarantined[fetchKey{f.remote.ID(), bad}] {
		t.Fatal("triage published or lost quarantine")
	}
	_, _, e = f.db.tryAdmitPending(t.Context(), fetchKey{f.remote.ID(), bad}, f.remote.Chunks[bad])
	wantErr(t, e, ErrCorruptChunk)
	requireOK(t, f.db.FlushCache(t.Context()))
	requireOK(t, f.db.Close())
	db, e := Open("db", &Options{FS: f.fs})
	requireOK(t, e)
	defer db.Close()
	requireOK(t, db.View("main", func(s Snapshot) error {
		v, ok, e := s.Get([]byte("z"))
		if !ok || !bytes.Equal(v, blobValue) {
			t.Fatal("offline row")
		}
		return e
	}))
}
func TestCloseRescuesCandidatesAndAbortsOnIO(t *testing.T) {
	for _, fault := range []bool{false, true} {
		f := newCacheFixture(t)
		var leaves []chunk.Item
		for i := range 16 {
			key := fmt.Sprintf("%02d", i)
			v := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte(key)}}), false)
			count := uint64(1)
			if i == 0 {
				count = 2
			}
			leaves = append(leaves, chunk.Item{Key: []byte(key), Hash: v, Count: count})
			f.addPending(v)
		}
		root := f.object(t, chunk.EncodeTree(1, leaves), true)
		h := f.object(t, chunk.EncodeCommit(root, 1, nil), true)
		pending := f.db.fetch.pending
		f.db.fetch.pending = nil
		f.install(t, h)
		f.db.fetch.pending = pending
		if fault {
			calls := 0
			f.db.current.Load().store.OnBorrow = func(k Hash32) error {
				if k == h {
					calls++
					if calls > 1 {
						return io.ErrClosedPipe
					}
				}
				return nil
			}
		}
		e := f.db.Close()
		wantErr(t, e, ErrCorruptChunk)
		if fault {
			wantErr(t, e, io.ErrClosedPipe)
			continue
		}
		db, e := Open("db", &Options{FS: f.fs})
		requireOK(t, e)
		requireOK(t, db.View("main", func(s Snapshot) error {
			_, ok, e := s.Get([]byte("15"))
			if !ok {
				t.Fatal("lost good leaf")
			}
			return e
		}))
		requireOK(t, db.Close())
	}
}
func TestAbortedFlushRestoresWindow(t *testing.T) {
	f := newCacheFixture(t)
	v := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x")}}), false)
	head := f.object(t, chunk.EncodeCommit(v, 1, nil), true)
	f.install(t, head)
	f.addPending(v)
	c := &f.db.fetch
	g := f.db.current.Load()
	gen := g.store.Generation
	g.store.Generation = math.MaxUint64
	wantErr(t, f.db.FlushCache(t.Context()), ErrGenerationOverflow)
	g.store.Generation = gen
	if c.pubDone != nil || len(c.pending) != 1 {
		t.Fatal("lost pending at overflow")
	}
	g.store.OnBorrow = func(h Hash32) error {
		if h == v {
			return io.ErrClosedPipe
		}
		return nil
	}
	wantErr(t, f.db.FlushCache(t.Context()), io.ErrClosedPipe)
	g.store.OnBorrow = nil
	if len(c.pending) != 1 || len(c.quarantined) != 0 {
		t.Fatal("I/O quarantined candidates")
	}
	requireOK(t, f.db.FlushCache(t.Context()))
	requireOK(t, f.db.FlushCache(t.Context()))
}

type inspectLookup struct {
	lookupReader
	before func(Hash32)
}

func (r inspectLookup) Lookup(h Hash32) (chunk.View, error) {
	r.before(h)
	return r.lookupReader.Lookup(h)
}
func TestBeginPublishPanicReleasesWaiters(t *testing.T) {
	f := newCacheFixture(t)
	leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x")}}), false)
	head := f.object(t, chunk.EncodeCommit(leaf, 1, nil), true)
	f.install(t, head)
	f.addPending(leaf)
	g := f.db.current.Load()
	c := &f.db.fetch
	var ch chan struct{}
	count := 0
	before := f.fs.Image("db")
	if !stopped(func() {
		_, _ = f.db.beginPublish(t.Context(), inspectLookup{g.store, func(h Hash32) {
			if h == leaf {
				c.mu.Lock()
				c.epoch++
				ch = c.pubDone
				c.mu.Unlock()
				count++
				if ch != nil {
					panic(dst.ErrInjectedCrash)
				}
			}
		}}, g.store.Meta, g.names)
	}) {
		t.Fatal("no panic")
	}
	if count != 3 || ch == nil || c.pubDone != nil || !bytes.Equal(before, f.fs.Image("db")) {
		t.Fatal("publication window", count)
	}
	select {
	case <-ch:
	default:
		t.Fatal("waiters still blocked")
	}
	requireOK(t, f.db.FlushCache(t.Context()))
}
func TestFilterRemoteAndRestoreAfterCancellation(t *testing.T) {
	f := newCacheFixture(t)
	good := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x")}}), false)
	head := f.object(t, chunk.EncodeCommit(good, 1, nil), true)
	f.install(t, head)
	c := &f.db.fetch
	foreign := fetchKey{Hash32{3}, good}
	c.pending = map[fetchKey]chunk.View{foreign: chunk.EncodeBlob(blobValue)}
	f.addPending(good)
	before := maps.Clone(c.pending)
	g := f.db.current.Load()
	ctx, cancel := context.WithCancel(t.Context())
	g.store.OnBorrow = func(h Hash32) error {
		if h == good {
			cancel()
		}
		return nil
	}
	wantErr(t, f.db.FlushCache(ctx), context.Canceled)
	g.store.OnBorrow = nil
	if !maps.EqualFunc(before, c.pending, func(a, b chunk.View) bool { return slices.Equal(a, b) }) || c.pubDone != nil {
		t.Fatal("restore keys")
	}
	requireOK(t, f.db.FlushCache(t.Context()))
	requireOK(t, f.db.Close())
}

func TestReceivedChildReadRollback(t *testing.T) {
	f := newCacheFixture(t)
	id := f.remote.ID()
	a := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("a")}}), true)
	z := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("z")}}), true)
	owner := f.object(t, chunk.EncodeCommit(a, 1, nil), true)
	f.install(t, owner)
	g := f.db.current.Load()
	b := newReceived(g.store)
	previous := chunk.EncodeCommit(Hash32{33}, 2, []Hash32{owner})
	ph := Hash32(blake3.Sum256(previous))
	requireOK(t, b.add(ph, previous, id))
	raw := chunk.EncodeTree(1, []chunk.Item{{Key: []byte("a"), Count: 1, Hash: a}, {Key: []byte("z"), Count: 1, Hash: z}})
	h := Hash32(blake3.Sum256(raw))
	before := b.meta.Metadata
	for _, cancelRead := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		g.store.OnBorrow = func(target Hash32) error {
			if target == z {
				if cancelRead {
					cancel()
					return nil
				}
				return io.ErrClosedPipe
			}
			return nil
		}
		e := b.addContext(ctx, h, raw, id)
		cancel()
		expected := error(io.ErrClosedPipe)
		if cancelRead {
			expected = context.Canceled
		}
		wantErr(t, e, expected)
		g.store.OnBorrow = nil
		if b.meta.Metadata != before || b.chunks[h] != nil || len(b.chunks) != 1 {
			t.Fatal("failed add changed prior edit")
		}
	}
	stage, e := b.stage()
	requireOK(t, e)
	requireOK(t, f.db.persist(g, stage, g.store.Refs, g.names))
	if !f.db.current.Load().store.Meta.Target(Hash32{33}) {
		t.Fatal("lost earlier metadata mutation")
	}
}
func TestFlushMetadataReadErrorIsNotQuarantined(t *testing.T) {
	f := newCacheFixture(t)
	v := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("a")}}), false)
	head := f.object(t, chunk.EncodeCommit(v, 1, nil), true)
	f.install(t, head)
	f.addPending(v)
	g := f.db.current.Load()
	g.store.OnBorrow = func(h Hash32) error {
		if h == g.store.MetaRoot {
			return ErrCorrupt
		}
		return nil
	}
	e := f.db.FlushCache(t.Context())
	wantErr(t, e, ErrCorrupt)
	if errors.Is(e, ErrCorruptChunk) || len(f.db.fetch.quarantined) != 0 || len(f.db.fetch.pending) != 1 || g != f.db.current.Load() {
		t.Fatal("base read attributed to candidate", e)
	}
	g.store.OnBorrow = nil
	requireOK(t, f.db.FlushCache(t.Context()))
}
