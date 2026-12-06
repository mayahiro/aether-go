package s3remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

func bucketClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func sampleDB(t *testing.T) (*aether.DB, aether.Hash32) {
	t.Helper()
	db, err := aether.Open("db", &aether.Options{FS: dst.New(1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	_, err = db.Update("main", func(tx aether.WriteTx) error { return tx.Put([]byte("base"), nil) })
	if err != nil {
		t.Fatal(err)
	}
	tip, err := db.Update("main", func(tx aether.WriteTx) error {
		for i := range 8 {
			if err := tx.Put([]byte{byte(i)}, bytes.Repeat([]byte{byte(i)}, 3000)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return db, tip
}

func (b *testBucket) chunkPath(t *testing.T, h aether.Hash32) string {
	t.Helper()
	for key := range b.objects {
		if strings.HasSuffix(key, "/"+chunkKey(h)) {
			return key
		}
	}
	t.Fatalf("missing test object %s", h)
	return ""
}

func requireAbsent(t *testing.T, c *Client, name string) {
	t.Helper()
	if _, err := c.GetRef(t.Context(), name); !errors.Is(err, aether.ErrBranchNotFound) {
		t.Fatal("unexpected ref", name, err)
	}
}

type observedCAS struct {
	aether.Remote
	cas func(context.Context, string, aether.RefUpdate) (aether.RefState, error)
}

func (r observedCAS) CompareAndSwapRef(ctx context.Context, branch string, u aether.RefUpdate) (aether.RefState, error) {
	return r.cas(ctx, branch, u)
}

func TestPushRejectsCorruptOrphan(t *testing.T) {
	b := newTestBucket(t)
	c := bucketClient(t, b.config)
	db, tip := sampleDB(t)
	src := dst.NewRemote()
	if _, err := db.Push(t.Context(), src, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutChunk(t.Context(), tip, src.Chunks[tip]); err != nil {
		t.Fatal(err)
	}
	b.objects[b.chunkPath(t, tip)].p[0] ^= 1
	if _, err := db.Push(t.Context(), c, "main", aether.SyncOptions{}); !errors.Is(err, aether.ErrCorruptChunk) {
		t.Fatal(err)
	}
	requireAbsent(t, c, "main")
}

func TestReconcileS3Publication(t *testing.T) {
	for _, applied := range []bool{true, false} {
		t.Run(fmt.Sprintf("applied=%t", applied), func(t *testing.T) {
			b := newTestBucket(t)
			c := bucketClient(t, b.config)
			db, tip := sampleDB(t)
			calls := 0
			var saved context.Context
			r := observedCAS{Remote: c, cas: func(ctx context.Context, branch string, u aether.RefUpdate) (aether.RefState, error) {
				calls++
				_, matched := protocol.MatchVerifiedCAS(ctx, &c.store, c.ID(), branch, aether.RefState{}, u)
				if matched != (calls == 1) {
					t.Fatalf("CAS %d proof=%t", calls, matched)
				}
				if calls == 1 {
					saved = context.WithoutCancel(ctx)
					if applied {
						if _, err := c.CompareAndSwapRef(ctx, branch, u); err != nil {
							t.Fatal(err)
						}
					} else {
						b.objects[b.chunkPath(t, tip)].p[0] ^= 1
					}
					return aether.RefState{}, errors.New("lost response")
				}
				if _, ok := protocol.MatchVerifiedCAS(saved, &c.store, c.ID(), branch, aether.RefState{}, u); ok {
					t.Fatal("initial CAS proof survived return")
				}
				return bucketClient(t, b.config).CompareAndSwapRef(ctx, branch, u)
			}}
			res, err := db.Push(t.Context(), r, "main", aether.SyncOptions{MaxRetries: 1})
			if applied {
				if err != nil || calls != 1 || res.Remote.Commit == nil || *res.Remote.Commit != tip {
					t.Fatal(calls, res, err)
				}
			} else {
				if !errors.Is(err, aether.ErrSyncOutcomeUnknown) || !errors.Is(err, aether.ErrCorruptChunk) || calls != 3 {
					t.Fatal(calls, err)
				}
				requireAbsent(t, c, "main")
				var pending *aether.SyncOutcomeUnknownError
				if !errors.As(err, &pending) {
					t.Fatal(err)
				}
				b.objects[b.chunkPath(t, tip)].p[0] ^= 1
				res, err = db.Sync(t.Context(), r, "main", aether.SyncOptions{})
				if err != nil || calls != 4 || res.Remote.Version != pending.Version || res.Remote.Commit == nil || *res.Remote.Commit != tip {
					t.Fatal("resumed pending publication", calls, res, err)
				}
			}
		})
	}
}

func TestIncompletePushRequiresFullVerification(t *testing.T) {
	for _, mode := range []string{"cut", "partial"} {
		t.Run(mode, func(t *testing.T) {
			b := newTestBucket(t)
			c := bucketClient(t, b.config)
			ctx := t.Context()
			db, tip := sampleDB(t)
			if _, err := db.Push(ctx, c, "main", aether.SyncOptions{}); err != nil {
				t.Fatal(err)
			}
			var err error
			if mode == "partial" {
				db, err = aether.Open("partial", &aether.Options{FS: dst.New(2)})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				_, err = db.Pull(ctx, c, "main", aether.SyncOptions{Mode: aether.SyncPartial})
			} else {
				_, err = db.Compact(ctx, aether.RetentionPolicy{KeepLastCommits: 1})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = db.Branch("copy", "main"); err != nil {
				t.Fatal(err)
			}
			r := observedCAS{Remote: c, cas: func(ctx context.Context, branch string, u aether.RefUpdate) (aether.RefState, error) {
				if _, ok := protocol.MatchVerifiedCAS(ctx, &c.store, c.ID(), branch, aether.RefState{}, u); ok {
					t.Fatal("incomplete push carried proof")
				}
				delete(b.objects, b.chunkPath(t, tip))
				return bucketClient(t, b.config).CompareAndSwapRef(ctx, branch, u)
			}}
			if _, err = db.Push(ctx, r, "copy", aether.SyncOptions{}); !errors.Is(err, aether.ErrRemoteChunkMissing) {
				t.Fatal(err)
			}
			requireAbsent(t, c, "copy")
		})
	}
}

func TestVerifiedCASMismatch(t *testing.T) {
	b := newTestBucket(t)
	c := bucketClient(t, b.config)
	ctx := t.Context()
	raw := chunk.EncodeCommit(aether.Hash32{}, 1, nil)
	parent := aether.Hash32(blake3.Sum256(raw))
	if err := c.PutChunk(ctx, parent, raw); err != nil {
		t.Fatal(err)
	}
	cur, err := c.CompareAndSwapRef(ctx, "main", aether.RefUpdate{NextCommit: &parent, Version: fmt.Sprintf("%032x", 1)})
	if err != nil {
		t.Fatal(err)
	}
	raw = chunk.EncodeCommit(aether.Hash32{}, 2, nil)
	unrelated := aether.Hash32(blake3.Sum256(raw))
	if err = c.PutChunk(ctx, unrelated, raw); err != nil {
		t.Fatal(err)
	}
	u := aether.RefUpdate{ExpectedETag: cur.ETag, NextCommit: &unrelated, Version: fmt.Sprintf("%032x", 2)}
	for name, change := range map[string]func(*protocol.VerifiedCAS){
		"Branch":            func(v *protocol.VerifiedCAS) { v.Branch = "side" },
		"ExpectedETag":      func(v *protocol.VerifiedCAS) { v.ExpectedETag = "" },
		"ExpectedCommit":    func(v *protocol.VerifiedCAS) { v.ExpectedCommit = unrelated },
		"HasExpectedCommit": func(v *protocol.VerifiedCAS) { v.HasExpectedCommit = false },
		"NextCommit":        func(v *protocol.VerifiedCAS) { v.NextCommit = parent },
		"Version":           func(v *protocol.VerifiedCAS) { v.Version = cur.Version },
		"RemoteID":          func(v *protocol.VerifiedCAS) { v.RemoteID[0] ^= 1 },
		"Store":             func(v *protocol.VerifiedCAS) { v.Store = new(protocol.ChunkStore) },
	} {
		t.Run(name, func(t *testing.T) {
			v := protocol.VerifiedCAS{RemoteID: c.ID(), Branch: "main", ExpectedETag: cur.ETag, HasExpectedCommit: true, ExpectedCommit: parent, NextCommit: unrelated, Version: u.Version, Store: &c.store}
			change(&v)
			if _, err := c.CompareAndSwapRef(protocol.WithVerifiedCAS(ctx, &v), "main", u); !errors.Is(err, aether.ErrCorruptChunk) {
				t.Fatal("published non-ancestor", err)
			}
			now, err := c.GetRef(ctx, "main")
			if err != nil || now.ETag != cur.ETag {
				t.Fatal(now, err)
			}
		})
	}
}

func TestDirectCASReads(t *testing.T) {
	b := newTestBucket(t)
	cfg := b.config
	base := cfg.HTTPClient.Transport
	var gets, active, peak atomic.Int64
	var once sync.Once
	gate := make(chan struct{})
	waitForBlob := false
	blobs := map[string]bool{}
	cfg.HeadConcurrency = 4
	cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" && strings.Contains(r.URL.Path, "/chunks/") {
			gets.Add(1)
			if waitForBlob && blobs[r.URL.EscapedPath()] {
				n := active.Add(1)
				defer active.Add(-1)
				for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
				}
				if n == 4 {
					once.Do(func() { close(gate) })
				}
				select {
				case <-gate:
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
			}
		}
		return base.RoundTrip(r)
	})}
	c := bucketClient(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db, tip := sampleDB(t)
	objects := dst.NewRemote()
	if _, err := db.Push(ctx, objects, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	for h, raw := range objects.Chunks {
		if err := c.PutChunk(ctx, h, raw); err != nil {
			t.Fatal(err)
		}
		if chunk.View(raw).Kind() == chunk.Blob {
			blobs[b.chunkPath(t, h)] = true
		}
	}
	u := aether.RefUpdate{NextCommit: &tip, Version: fmt.Sprintf("%032x", 1)}
	if _, err := c.CompareAndSwapRef(ctx, "warm", u); err != nil || gets.Load() != 0 {
		t.Fatal("warm direct CAS", gets.Load(), err)
	}
	waitForBlob = true
	cold := bucketClient(t, cfg)
	if _, err := cold.CompareAndSwapRef(ctx, "cold", u); err != nil || peak.Load() != 4 || gets.Load() != int64(len(objects.Chunks)) {
		t.Fatal("cold direct CAS", gets.Load(), peak.Load(), err)
	}
	invalid := chunk.EncodeCommit(tip, 3, nil)
	h := aether.Hash32(blake3.Sum256(invalid))
	if err := c.PutChunk(ctx, h, invalid); err != nil {
		t.Fatal(err)
	}
	u.NextCommit = &h
	if _, err := bucketClient(t, cfg).CompareAndSwapRef(ctx, "invalid", u); !errors.Is(err, aether.ErrCorruptChunk) {
		t.Fatal("invalid tree root", err)
	}
	requireAbsent(t, c, "invalid")
}

func TestPutCacheBudgetAndOwnership(t *testing.T) {
	var cache chunkCache
	raw := make([]byte, maxCacheEntry)
	for i := byte(1); i <= 6; i++ {
		raw[0] = i
		cache.add(aether.Hash32{i}, raw)
		if cache.bytes > putCacheBytes {
			t.Fatal("cache budget", cache.bytes)
		}
	}
	cache.add(aether.Hash32{7}, make([]byte, maxCacheEntry+1))
	if cache.get(aether.Hash32{2}) != nil || cache.get(aether.Hash32{3})[0] != 3 || cache.get(aether.Hash32{7}) != nil || cache.bytes != putCacheBytes {
		t.Fatal("FIFO or ownership", cache.bytes)
	}
}

func TestPrefetchBudgetFallsBackToFullVerification(t *testing.T) {
	b := newTestBucket(t)
	db, head := sampleDB(t)
	if _, err := db.Push(t.Context(), bucketClient(t, b.config), "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	r := objectReader{t.Context(), bucketClient(t, b.config), make(map[aether.Hash32]chunk.View)}
	const limit = 4096
	if err := r.prefetch(head, limit); err != nil {
		t.Fatal(err)
	}
	var held int
	for _, p := range r.prefetched {
		held += len(p)
	}
	if held == 0 || held > limit {
		t.Fatal("prefetched bytes", held)
	}
	if err := r.c.verified.Verify(r, head, nil); err != nil {
		t.Fatal(err)
	}
}

type splitRemote struct {
	*Client
	upload *Client
}

func (r splitRemote) PutChunk(ctx context.Context, h aether.Hash32, raw []byte) error {
	return r.upload.PutChunk(ctx, h, raw)
}

func TestCASChecksUploadDestination(t *testing.T) {
	b := newTestBucket(t)
	dest := bucketClient(t, b.config)
	other := b.config
	other.Prefix += "/other"
	other.RemoteID = dest.ID()
	r := splitRemote{dest, bucketClient(t, other)}
	db, _ := sampleDB(t)
	if _, err := db.Push(t.Context(), r, "main", aether.SyncOptions{}); !errors.Is(err, aether.ErrRemoteChunkMissing) {
		t.Fatal(err)
	}
	requireAbsent(t, dest, "main")
}
