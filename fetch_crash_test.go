package aether

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestCachePublicationCrash(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	src := openNamed(t, dst.New(1), "s")
	tip := mustPut(t, src, "main", "blob", blobValue)
	_, e := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	fs := dst.New(1)
	d := openNamed(t, fs, "d")
	_, e = d.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	image := fs.Image("d")
	requireOK(t, d.Close())
	points := []string{"before-log", "mid-log", "after-log", "before-sync", "after-sync", "before-super", "mid-super", "after-super", "after-second-sync", "before-publish", "before-response"}
	for _, point := range points {
		for mode := range 4 {
			fs := dst.New(int64(mode))
			fs.Restore("d", image)
			db, e := Open("d", &Options{FS: fs, Remote: r})
			requireOK(t, e)
			requireOK(t, db.View("main", func(s Snapshot) error { _, _, e := s.Get([]byte("blob")); return e }))
			syncs := 0
			fs.Hook = func(p string) error {
				if p == "after-sync" {
					syncs++
					if syncs == 2 {
						p = "after-second-sync"
					}
				}
				if p == point {
					fs.Crash(dst.Mode(mode))
					return dst.ErrInjectedCrash
				}
				return nil
			}
			if !stopped(func() { _ = db.FlushCache(ctx) }) {
				t.Fatal("missed cache checkpoint", point, mode)
			}
			fs.Hook = nil
			reopened, e := Open("d", &Options{FS: fs})
			requireOK(t, e)
			head, _ := reopened.Head("main")
			if head != tip {
				t.Fatal("ref changed", point)
			}
			requireOK(t, reopened.View("main", func(s Snapshot) error {
				p, ok, e := s.Get([]byte("blob"))
				if reopened.current.Load().store.Flags&1 != 0 {
					wantErr(t, e, ErrRemoteUnavailable)
					if point == "after-second-sync" || point == "before-publish" || point == "before-response" {
						t.Fatal("lost durable read", point)
					}
				} else if e != nil || !ok || !bytes.Equal(p, blobValue) {
					t.Fatal("cache bytes", point, e)
				}
				return nil
			}))
			requireOK(t, reopened.Close())
		}
	}
}
func TestOfflineUpdateAndBoundaryPruning(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	src := openNamed(t, dst.New(2), "src")
	base := mustPut(t, src, "main", "a", blobValue)
	requireOK(t, src.Branch("side", "main"))
	other := bytes.Repeat([]byte{5}, 2050)
	mustPut(t, src, "side", "other", other)
	for _, name := range []string{"main", "side"} {
		_, e := src.Push(ctx, r, name, SyncOptions{})
		requireOK(t, e)
	}
	fs := dst.New(3)
	d := openNamed(t, fs, "db")
	for _, name := range []string{"main", "side"} {
		_, e := d.Pull(ctx, r, name, SyncOptions{Mode: SyncPartial})
		requireOK(t, e)
	}
	digest := Hash32(blake3.Sum256(chunk.EncodeBlob(blobValue)))
	count := func() int {
		n := 0
		for _, v := range d.current.Load().store.Meta.Entries("\x02") {
			if string(digest[:]) == v {
				n++
			}
		}
		return n
	}
	if count() != 2 {
		t.Fatal("shared edges", count())
	}
	snap, e := d.SnapshotAt(base)
	requireOK(t, e)
	defer snap.Close()
	mustPut(t, d, "main", "offline", []byte{9})
	if count() != 3 {
		t.Fatal("inherited edge", count())
	}
	requireOK(t, d.DeleteBranch("side"))
	_, e = d.Compact(ctx, RetentionPolicy{})
	requireOK(t, e)
	if count() != 2 {
		t.Fatal("unreachable owner retained", count())
	}
	fresh, e := d.SnapshotAt(base)
	requireOK(t, e)
	_, _, e = fresh.Get([]byte("a"))
	requireOK(t, e)
	requireOK(t, fresh.Close())
	requireOK(t, d.Close())
	reopened, e := Open("db", &Options{FS: fs})
	requireOK(t, e)
	defer reopened.Close()
	if reopened.current.Load().store.Flags != 0 {
		t.Fatal("unreachable deferred edges retained")
	}
	requireOK(t, reopened.View("main", func(s Snapshot) error {
		p, ok, e := s.Get([]byte("a"))
		if e != nil || !ok || !bytes.Equal(p, blobValue) {
			t.Fatal("offline", e)
		}
		return nil
	}))
}
func TestFetchSharesWaitersAndReportsMissing(t *testing.T) {
	ctx := context.Background()
	r := dst.NewRemote()
	src := openNamed(t, dst.New(1), "src")
	tip := mustPut(t, src, "main", "a", blobValue)
	_, e := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, e)
	d := openNamed(t, dst.New(2), "d")
	_, e = d.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	wait, release := make(chan struct{}, 1), make(chan struct{})
	r.Before = func(op string) error {
		if op == "get" {
			wait <- struct{}{}
			<-release
		}
		return nil
	}
	c, cancel := context.WithCancel(ctx)
	a, e := d.SnapshotAtContext(c, tip)
	requireOK(t, e)
	defer a.Close()
	b, e := d.SnapshotAt(tip)
	requireOK(t, e)
	defer b.Close()
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { _, _, e := a.Get([]byte("a")); first <- e }()
	await(t, wait)
	go func() { _, _, e := b.Get([]byte("a")); second <- e }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		d.fetch.mu.Lock()
		n := 0
		for _, f := range d.fetch.flights {
			n += f.waiters
		}
		d.fetch.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiters", n)
		}
		runtime.Gosched()
	}
	cancel()
	wantErr(t, await(t, first), context.Canceled)
	close(release)
	requireOK(t, await(t, second))
	r.Before = nil
	id := Hash32(blake3.Sum256(chunk.EncodeBlob(blobValue)))
	if r.Gets[id] != 1 {
		t.Fatal("duplicate GET", r.Gets[id])
	}
	offline := openNamed(t, dst.New(3), "missing")
	_, e = offline.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	delete(r.Chunks, id)
	e = offline.View("main", func(s Snapshot) error { _, _, e := s.Get([]byte("a")); return e })
	wantErr(t, e, ErrRemoteChunkMissing)
	r.Before = func(string) error { return errors.New("transport interruption") }
	e = offline.View("main", func(s Snapshot) error { _, _, e := s.Get([]byte("a")); return e })
	if e == nil || errors.Is(e, ErrRemoteChunkMissing) || errors.Is(e, ErrRemoteUnavailable) {
		t.Fatal("transport failure", e)
	}
}
