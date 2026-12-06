package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type transferMeter struct {
	Remote
	get          func(Hash32) bool
	put          bool
	active, peak atomic.Int64
	wait         func(context.Context, int64) error
}

func (m *transferMeter) enter(ctx context.Context) error {
	n := m.active.Add(1)
	for p := m.peak.Load(); n > p && !m.peak.CompareAndSwap(p, n); p = m.peak.Load() {
	}
	defer m.active.Add(-1)
	return m.wait(ctx, n)
}

func (m *transferMeter) GetChunk(ctx context.Context, h Hash32) ([]byte, error) {
	if m.get != nil && m.get(h) {
		if err := m.enter(ctx); err != nil {
			return nil, err
		}
	}
	return m.Remote.GetChunk(ctx, h)
}

func (m *transferMeter) PutChunk(ctx context.Context, h Hash32, p []byte) error {
	err := m.Remote.PutChunk(ctx, h, p)
	if err == nil && m.put {
		return m.enter(ctx)
	}
	return err
}

func transferBarrier(want int) func(context.Context, int64) error {
	open := make(chan struct{})
	var once sync.Once
	return func(ctx context.Context, n int64) error {
		if n == int64(want) {
			once.Do(func() { close(open) })
		}
		select {
		case <-open:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func putBlobs(t *testing.T, db *DB) Hash32 {
	t.Helper()
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := range 48 {
			if err := tx.Put(numberKey(i), bytes.Repeat([]byte{byte(i)}, 3000)); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(t, err)
	return h
}

func blobFilter(r *dst.Remote) func(Hash32) bool {
	blobs := make(map[Hash32]bool)
	for h, p := range r.Chunks {
		if chunk.View(p).Kind() == chunk.Blob {
			blobs[h] = true
		}
	}
	return func(h Hash32) bool { return blobs[h] }
}

func TestChunkTransferConcurrency(t *testing.T) {
	src := openNamed(t, dst.New(1), "src")
	tip := putBlobs(t, src)
	for _, concurrency := range []int{0, 4, 1} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			want := concurrency
			if want == 0 {
				want = 16
			}
			r := dst.NewRemote()
			up := &transferMeter{Remote: r, put: true, wait: transferBarrier(want)}
			opts := SyncOptions{Concurrency: concurrency}
			_, err := src.Push(ctx, up, "main", opts)
			requireOK(t, err)
			db := openNamed(t, dst.New(2), "db")
			down := &transferMeter{Remote: r, get: blobFilter(r), wait: transferBarrier(want)}
			result, err := db.Pull(ctx, down, "main", opts)
			requireOK(t, err)
			if result.LocalHead != tip || up.peak.Load() != int64(want) || down.peak.Load() != int64(want) {
				t.Fatal("transfer peaks", up.peak.Load(), down.peak.Load(), result)
			}
		})
	}
	_, err := src.Sync(t.Context(), dst.NewRemote(), "main", SyncOptions{Concurrency: -1})
	wantErr(t, err, protocol.ErrProtocol)
}

func TestChunkTransferStopsAllWorkers(t *testing.T) {
	for _, op := range []string{"push", "pull"} {
		for _, reason := range []string{"error", "cancel"} {
			t.Run(op+"/"+reason, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					src := openNamed(t, dst.New(1), "src")
					putBlobs(t, src)
					db, r := src, dst.NewRemote()
					m := &transferMeter{Remote: r}
					if op == "push" {
						m.put = true
					} else {
						_, err := src.Push(t.Context(), r, "main", SyncOptions{})
						requireOK(t, err)
						m.get = blobFilter(r)
						db = openNamed(t, dst.New(2), "db")
					}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					injected := errors.New("interrupted transfer")
					want := error(injected)
					if reason == "cancel" {
						want = context.Canceled
					}
					m.wait = func(ctx context.Context, n int64) error {
						if n == 4 {
							if reason == "error" {
								return injected
							}
							cancel()
						}
						<-ctx.Done()
						return ctx.Err()
					}
					before := runtime.NumGoroutine()
					gen, refs := db.current.Load(), maps.Clone(r.Refs)
					var err error
					if op == "push" {
						_, err = db.Push(ctx, m, "main", SyncOptions{Concurrency: 4})
					} else {
						_, err = db.Pull(ctx, m, "main", SyncOptions{Concurrency: 4})
					}
					wantErr(t, err, want)
					synctest.Wait()
					if n := runtime.NumGoroutine(); n > before || m.active.Load() != 0 || m.peak.Load() != 4 {
						t.Fatalf("goroutines %d -> %d, transfers %d, peak %d", before, n, m.active.Load(), m.peak.Load())
					}
					if db.current.Load() != gen || !maps.Equal(refs, r.Refs) {
						t.Fatal("failed transfer published state")
					}
					if op == "push" && len(r.Chunks) != 4 {
						t.Fatal("expected four unpublished chunks", len(r.Chunks))
					}
				})
			})
		}
	}
}

func TestPartialParallelFetchAndMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	src := openNamed(t, dst.New(1), "src")
	seedTable(t, src)
	origin, dest := dst.NewRemote(), dst.NewRemote()
	dest.Identity[0]++
	_, err := src.Push(ctx, dest, "main", SyncOptions{})
	requireOK(t, err)
	other := openNamed(t, dst.New(2), "other")
	_, err = other.Pull(ctx, dest, "main", SyncOptions{})
	requireOK(t, err)
	theirs := mustPut(t, other, "main", "remote", []byte("value"))
	_, err = other.Push(ctx, dest, "main", SyncOptions{})
	requireOK(t, err)
	ours := putBlobs(t, src)
	_, err = src.Push(ctx, origin, "main", SyncOptions{})
	requireOK(t, err)
	for _, concurrency := range []int{0, 4, 1} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			want := concurrency
			if want == 0 {
				want = 16
			}
			m := &transferMeter{Remote: origin, get: func(h Hash32) bool { return h != ours }, wait: transferBarrier(min(3, want))}
			db := openNamed(t, dst.New(3), "db")
			_, err = db.Pull(ctx, m, "main", SyncOptions{Mode: SyncPartial, Concurrency: concurrency})
			requireOK(t, err)
			if m.peak.Load() != int64(min(3, want)) || db.current.Load().store.Flags&1 == 0 {
				t.Fatal("partial tip", m.peak.Load())
			}
			m.peak.Store(0)
			m.get, m.wait = blobFilter(origin), transferBarrier(want)
			result, err := db.Pull(ctx, dest, "main", SyncOptions{Concurrency: concurrency})
			requireOK(t, err)
			g := db.current.Load()
			v, err := g.store.Borrow(result.LocalHead)
			requireOK(t, err)
			if m.peak.Load() != int64(want) || g.store.Flags != 0 || v.Len() != 2 || v.Parent(0) != ours || v.Parent(1) != theirs {
				t.Fatal("partial merge", m.peak.Load(), g.store.Flags, result)
			}
		})
	}
}

func TestSnapshotPreservesHistoryBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	path, copyPath := filepath.Join(dir, "a.aether"), filepath.Join(dir, "b.aether")
	src := openNamed(t, nil, path)
	old := mustPut(t, src, "main", "old", nil)
	tip := mustPut(t, src, "main", "tip", nil)
	r := dst.NewRemote()
	_, err := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = src.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	requireOK(t, src.Close())
	image, err := os.ReadFile(path)
	requireOK(t, err)
	requireOK(t, os.WriteFile(copyPath, image, 0600))
	db := openNamed(t, nil, copyPath)
	opts := SyncOptions{PreserveHistoryBoundaries: true, Concurrency: 4}
	result, err := db.Pull(ctx, r, "main", opts)
	requireOK(t, err)
	cut := chunk.Edge{Owner: tip, Role: chunk.ParentRole}
	if result.LocalHead != tip || len(r.Gets) != 0 || db.current.Load().store.Flags != 2 || !db.current.Load().store.Meta.Cut(cut, old) {
		t.Fatal("initial snapshot pull", result, r.Gets)
	}
	prior := maps.Clone(r.Chunks)
	src = openNamed(t, nil, path)
	next := putBlobs(t, src)
	_, err = src.Push(ctx, r, "main", opts)
	requireOK(t, err)
	m := &transferMeter{Remote: r, get: blobFilter(r), wait: transferBarrier(4)}
	result, err = db.Pull(ctx, m, "main", opts)
	requireOK(t, err)
	if result.LocalHead != next || m.peak.Load() != 4 || db.current.Load().store.Flags != 2 || !db.current.Load().store.Meta.Cut(cut, old) {
		t.Fatal("snapshot delta", result, m.peak.Load())
	}
	for h := range r.Chunks {
		want := 1
		if _, ok := prior[h]; ok {
			want = 0
		}
		if r.Gets[h] != want {
			t.Fatalf("chunk %s: %d GET, want %d", h, r.Gets[h], want)
		}
	}
	local := mustPut(t, db, "main", "local", nil)
	clear(r.Gets)
	result, err = db.Sync(ctx, r, "main", opts)
	requireOK(t, err)
	if result.Remote.Commit == nil || *result.Remote.Commit != local || len(r.Gets) != 0 || db.current.Load().store.Flags != 2 {
		t.Fatal("exchange with retention", result, r.Gets)
	}
	requireOK(t, db.Close())
	output, err := exec.CommandContext(t.Context(), "go", "run", "./cmd/aetherctl", "verify", "--strict", "--json", copyPath).CombinedOutput()
	if err != nil || !bytes.Contains(output, []byte(`"missing_count":0`)) || !bytes.Contains(output, []byte(`"history_cut_count":1`)) {
		t.Fatalf("verify --strict: %s %v", output, err)
	}
}

func TestPreservedCutBelowDivergence(t *testing.T) {
	ctx := t.Context()
	src := openNamed(t, dst.New(1), "src")
	mustPut(t, src, "main", "base", nil)
	r := dst.NewRemote()
	_, err := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	db := openNamed(t, dst.New(2), "db")
	_, err = db.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	local := mustPut(t, db, "main", "local", nil)
	_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	mustPut(t, src, "main", "remote", nil)
	_, err = src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = db.Pull(ctx, r, "main", SyncOptions{PreserveHistoryBoundaries: true})
	wantErr(t, err, ErrHistoryBoundary)
	if h, _ := db.Head("main"); h != local || db.current.Load().store.Flags != 2 {
		t.Fatal("lost local cut")
	}
	_, err = db.Pull(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	if db.current.Load().store.Flags != 0 {
		t.Fatal("full pull left a cut below divergence")
	}
}

func TestPreserveFillsMissingAboveCut(t *testing.T) {
	ctx := t.Context()
	src := openNamed(t, dst.New(1), "src")
	old := mustPut(t, src, "main", "old", nil)
	tip := putBlobs(t, src)
	r := dst.NewRemote()
	_, err := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	db := openNamed(t, dst.New(2), "db")
	_, err = db.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	if db.current.Load().store.Flags != 3 {
		t.Fatal("expected missing data and a retention cut")
	}
	mustPut(t, src, "main", "new", nil)
	_, err = src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	clear(r.Gets)
	_, err = db.Pull(ctx, r, "main", SyncOptions{PreserveHistoryBoundaries: true})
	requireOK(t, err)
	g := db.current.Load()
	if g.store.Flags != 2 || r.Gets[old] != 0 || !g.store.Meta.Cut(chunk.Edge{Owner: tip, Role: chunk.ParentRole}, old) {
		t.Fatal("mixed boundaries", g.store.Flags, r.Gets)
	}
}

type confirmingRemote struct {
	Remote
	store protocol.ChunkStore
}

func (r *confirmingRemote) PutChunk(ctx context.Context, h Hash32, p []byte) error {
	if err := r.Remote.PutChunk(ctx, h, p); err != nil {
		return err
	}
	protocol.ConfirmPut(ctx, h, &r.store)
	return nil
}

func TestCutPushReturnsLocalReadError(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprintf("cut=%t", cut), func(t *testing.T) {
			ctx := t.Context()
			db := openNamed(t, dst.New(1), "db")
			r := &confirmingRemote{Remote: dst.NewRemote()}
			mustPut(t, db, "main", "old", nil)
			previous := mustPut(t, db, "main", "previous", nil)
			_, err := db.Push(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			if cut {
				_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
				requireOK(t, err)
			}
			next := mustPut(t, db, "main", "next", nil)
			store := db.current.Load().store
			commit, err := store.Lookup(next)
			requireOK(t, err)
			store.OnBorrow = func(h Hash32) error {
				if h == commit.Root() {
					return ErrCorrupt
				}
				return nil
			}
			defer func() { store.OnBorrow = nil }()
			_, err = db.Push(ctx, r, "main", SyncOptions{})
			wantErr(t, err, ErrCorrupt)
			ref, err := r.GetRef(ctx, "main")
			requireOK(t, err)
			if ref.Commit == nil || *ref.Commit != previous {
				t.Fatal(ref)
			}
		})
	}
}

type gatedReadRemote struct {
	Remote
	wait func(context.Context, Hash32) error
}

func (r gatedReadRemote) GetChunk(ctx context.Context, h Hash32) ([]byte, error) {
	raw, err := r.Remote.GetChunk(ctx, h)
	if err == nil {
		err = r.wait(ctx, h)
	}
	return raw, err
}

func TestDownloadCommitsWhileBlobIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := openNamed(t, dst.New(1), "writer")
	var commits []Hash32
	for i := range 8 {
		commits = append(commits, mustPut(t, db, "main", "key", []byte{byte(i)}))
	}
	tip := mustPut(t, db, "main", "blob", bytes.Repeat([]byte{1}, 3000))
	r := dst.NewRemote()
	_, err := db.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	started, oldest := make(chan struct{}), make(chan struct{})
	remote := gatedReadRemote{r, func(ctx context.Context, h Hash32) error {
		var wait <-chan struct{}
		switch {
		case chunk.View(r.Chunks[h]).Kind() == chunk.Blob:
			close(started)
			wait = oldest
		case h == commits[4]:
			wait = started
		case h == commits[0]:
			close(oldest)
			return nil
		default:
			return nil
		}
		select {
		case <-wait:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	reader := openNamed(t, dst.New(2), "reader")
	res, err := reader.Pull(ctx, remote, "main", SyncOptions{Concurrency: 4})
	requireOK(t, err)
	if res.LocalHead != tip {
		t.Fatal(res)
	}
}
