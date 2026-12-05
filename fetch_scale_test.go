package aether

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
)

func scaleFixture(t *testing.T, n int) (*cacheFixture, Hash32, []Hash32, map[Hash32]bool) {
	t.Helper()
	f := newCacheFixture(t)
	var roots []chunk.Item
	var targets []Hash32
	var rows []chunk.Item
	for i := range n {
		key := []byte(fmt.Sprintf("%04d", i))
		body := bytes.Repeat([]byte("x"), 2050)
		copy(body, key)
		h := f.object(t, chunk.EncodeBlob(body), false)
		targets = append(targets, h)
		rows = append(rows, chunk.Item{Key: key, Hash: h})
		if len(rows) == 32 || i == n-1 {
			leaf := f.object(t, chunk.EncodeTree(0, rows), true)
			roots = append(roots, chunk.Item{Key: key, Hash: leaf, Count: uint64(len(rows))})
			rows = nil
		}
	}
	root := f.object(t, chunk.EncodeTree(1, roots), true)
	var parents []Hash32
	commits := map[Hash32]bool{}
	var head Hash32
	for i := range 32 {
		head = f.object(t, chunk.EncodeCommit(root, int64(i), parents), true)
		commits[head] = true
		parents = []Hash32{head}
	}
	f.install(t, head)
	return f, head, targets, commits
}
func TestIncrementalBlobReads(t *testing.T) {
	const n = 1000
	for _, fresh := range []bool{false, true} {
		f, head, targets, commits := scaleFixture(t, n)
		g := f.db.current.Load()
		reads := 0
		g.store.OnBorrow = func(k Hash32) error {
			if commits[k] {
				reads++
			}
			return nil
		}
		var l *lazy
		var shared *pendingStage
		init := 0
		reapplied := 0
		for i, h := range targets {
			if i == 0 || fresh {
				l = f.db.lazyReader(t.Context(), g, head)
				init++
			}
			prior := reads
			if _, e := l.Borrow(h); e != nil {
				t.Fatal(e)
			}
			if !fresh && i > 0 && reads != prior {
				t.Fatal("reread commits", i, reads-prior)
			}
			next := f.db.fetch.stage
			if next == nil || next.b.base != nil || len(next.b.chunks) != i+1 {
				t.Fatal("shared stage", i)
			}
			if next != shared {
				reapplied += i
				shared = next
			}
		}
		if reapplied != 0 || len(f.db.fetch.pending) != n {
			t.Fatal("shared candidate replay", reapplied)
		}
		t.Logf("fresh=%t lazy tracker builds=%d shared tracker builds=1 commit reads=%d shared admissions=%d replay=%d", fresh, init, reads, n, reapplied)
		g.store.OnBorrow = nil
		requireOK(t, f.db.Close())
	}
}
func TestDirectLeafOwnersDoNotRescanHistory(t *testing.T) {
	f := newCacheFixture(t)
	var roots, leaves []Hash32
	for i := range 3 {
		leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte{byte(i)}}}), false)
		h := f.object(t, chunk.EncodeCommit(leaf, int64(i), nil), true)
		roots = append(roots, h)
		leaves = append(leaves, leaf)
	}
	f.install(t, roots...)
	g := f.db.current.Load()
	r := f.db.lazyReader(t.Context(), g, roots[0])
	reads := 0
	g.store.OnBorrow = func(h Hash32) error {
		for _, p := range roots {
			if h == p {
				reads++
			}
		}
		return nil
	}
	for i, h := range leaves {
		before := reads
		_, e := r.Borrow(h)
		requireOK(t, e)
		if i > 0 && before != reads {
			t.Fatal("commit reread", before, reads)
		}
	}
	g.store.OnBorrow = nil
}
func TestRecoveryDuringAdmission(t *testing.T) {
	f, head, targets, _ := scaleFixture(t, 2)
	f.db.durability = DurabilityNormal
	requireOK(t, f.db.Branch("other", "main"))
	g := f.db.current.Load()
	refs := g.refs.Load()
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	g.store.OnBorrow = func(h Hash32) error {
		if h == head {
			once.Do(func() { close(entered); <-resume })
		}
		return nil
	}
	ch := make(chan error, 1)
	go func() {
		ch <- f.db.admitPending(context.Background(), fetchKey{f.remote.ID(), targets[0]}, f.remote.Chunks[targets[0]])
	}()
	await(t, entered)
	f.fs.Hook = func(p string) error {
		if p == "before-sync" {
			return io.ErrClosedPipe
		}
		return nil
	}
	wantErr(t, f.db.SyncToDisk(t.Context()), ErrCommitUnknown)
	f.fs.Hook = nil
	close(resume)
	requireOK(t, await(t, ch))
	g.store.OnBorrow = nil
	if len(f.db.fetch.pending) > 0 || g.refs.Load() != refs {
		t.Fatal("admitted after recovery or leaked reference")
	}
}
func TestFlushConcurrentChildAdmission(t *testing.T) {
	f := newCacheFixture(t)
	blob := f.object(t, chunk.EncodeBlob(blobValue), false)
	leaf := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("x"), Hash: blob}}), false)
	head := f.object(t, chunk.EncodeCommit(leaf, 1, nil), true)
	f.install(t, head)
	snap, e := f.db.SnapshotAt(head)
	requireOK(t, e)
	l := snap.(*snapshot).reader.(*lazy)
	_, e = l.Borrow(leaf)
	requireOK(t, e)
	entered, resume := make(chan struct{}), make(chan struct{})
	f.db.checkpoint = func(point string) {
		if point == "before-publish" {
			close(entered)
			<-resume
		}
	}
	flush := make(chan error, 1)
	go func() { flush <- f.db.FlushCache(t.Context()) }()
	await(t, entered)
	done := make(chan error, 1)
	go func() { _, e := l.Borrow(blob); done <- e }()
	close(resume)
	requireOK(t, await(t, flush))
	requireOK(t, await(t, done))
	f.db.checkpoint = nil
	requireOK(t, snap.Close())
	requireOK(t, f.db.Close())
}

func TestBoundedPublishWithNewAdmissions(t *testing.T) {
	f, _, targets, _ := scaleFixture(t, 5)
	g := f.db.current.Load()
	id := f.remote.ID()
	requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, targets[0]}, f.remote.Chunks[targets[0]]))
	attempts := 0
	candidate := inspectLookup{g.store, func(h Hash32) {
		if h != targets[0] {
			return
		}
		attempts++
		if attempts < 3 {
			key := targets[attempts]
			requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, key}, f.remote.Chunks[key]))
		}
	}}
	ch, e := f.db.beginPublish(t.Context(), candidate, g.store.Meta, g.names)
	requireOK(t, e)
	if attempts != 3 || ch == nil {
		t.Fatal("publication attempts", attempts)
	}
	f.db.releasePublish(ch)
	retries := 0
	f.db.checkpoint = func(point string) {
		if point == "compact-mark" && retries == 0 {
			requireOK(t, f.db.Branch("catchup", "main"))
			requireOK(t, f.db.admitPending(t.Context(), fetchKey{id, targets[3]}, f.remote.Chunks[targets[3]]))
		}
		if point == "compact-catchup" {
			retries++
		}
	}
	_, e = f.db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, e)
	f.db.checkpoint = nil
	if retries != 1 {
		t.Fatal("generation retries", retries)
	}
	t.Logf("publish verification attempts=%d compact candidate rebuilds=%d", attempts, retries)
}
