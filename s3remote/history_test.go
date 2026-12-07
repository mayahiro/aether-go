package s3remote

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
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
	"github.com/mayahiro/aether-go/internal/storage"
)

func historyDB(t *testing.T) *aether.DB {
	t.Helper()
	db, err := aether.Open("history", &aether.Options{FS: dst.New(1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func appendHistory(t *testing.T, db *aether.DB, history []aether.Hash32, count int) []aether.Hash32 {
	t.Helper()
	for range count {
		h, err := db.Update("main", func(tx aether.WriteTx) error {
			return tx.Put([]byte("key"), fmt.Appendf(nil, "revision-%d", len(history)))
		})
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, h)
	}
	return history
}

func pushHistory(t *testing.T, db *aether.DB, r aether.Remote) {
	t.Helper()
	if _, err := db.Push(t.Context(), r, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
}

func historyResponse(code int, p []byte) *http.Response {
	return &http.Response{StatusCode: code, ContentLength: int64(len(p)), Body: io.NopCloser(bytes.NewReader(p)), Header: make(http.Header)}
}

func historyPayload(head aether.Hash32, ancestors ...aether.Hash32) []byte {
	p := append([]byte("AHN1"), head[:]...)
	p = binary.BigEndian.AppendUint16(p, uint16(len(ancestors)))
	for _, h := range ancestors {
		p = append(p, h[:]...)
	}
	return p
}

func TestHistoryHintEncoding(t *testing.T) {
	head, a, b := aether.Hash32{1}, aether.Hash32{2}, aether.Hash32{3}
	good := historyPayload(head, a, b)
	got, ok := protocol.DecodeHint(good, head)
	if !ok || !slices.Equal(got, []aether.Hash32{a, b}) {
		t.Fatal(got, ok)
	}
	for _, bad := range [][]byte{nil, good[:37], good[:len(good)-1], append(bytes.Clone(good), 0), append([]byte("AHN2"), good[4:]...), historyPayload(a, b), historyPayload(head), historyPayload(head, head), historyPayload(head, a, a), historyPayload(head, aether.Hash32{}), historyPayload(head, make([]aether.Hash32, protocol.MaxHintAncestors+1)...)} {
		if _, ok := protocol.DecodeHint(bad, head); ok {
			t.Fatal("accepted invalid hint", len(bad))
		}
	}
}

func TestS3WeakTag(t *testing.T) {
	b := newTestBucket(t)
	cfg := b.config
	base := cfg.HTTPClient.Transport
	var puts int
	cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.Method == "PUT" {
			puts++
			if strings.HasPrefix(r.Header.Get("If-Match"), "W/") {
				t.Error("weak If-Match")
			}
		}
		resp, err := base.RoundTrip(r)
		if err == nil && resp.StatusCode == 200 && strings.Contains(r.URL.Path, "/refs/") {
			resp.Header.Set("ETag", `W/"weak"`)
		}
		return resp, err
	})}
	c := bucketClient(t, cfg)
	u := aether.RefUpdate{Version: fmt.Sprintf("%032x", 1)}
	if _, err := c.CompareAndSwapRef(t.Context(), "main", u); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal("weak CAS response", err)
	}
	if _, err := c.GetRef(t.Context(), "main"); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatal("weak GET response", err)
	}
	u.ExpectedETag = `W/"weak"`
	if _, err := c.CompareAndSwapRef(t.Context(), "main", u); !errors.Is(err, protocol.ErrProtocol) || puts != 1 {
		t.Fatal("weak expectation", puts, err)
	}
}

func TestHistoryHintPull(t *testing.T) {
	b := newTestBucket(t)
	cfg := b.config
	base := cfg.HTTPClient.Transport
	var writes int
	cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.Method == "PUT" && strings.Contains(r.URL.Path, "/hints/") {
			writes++
			if r.Header.Get("If-None-Match") != "*" || !strings.Contains(r.Header.Get("Authorization"), "if-none-match") {
				t.Error("unsigned hint creation")
			}
		}
		return base.RoundTrip(r)
	})}
	writer := bucketClient(t, cfg)
	dir := t.TempDir()
	source, err := aether.Open(filepath.Join(dir, "writer"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	history := appendHistory(t, source, nil, 10)
	pushHistory(t, source, writer)
	delta := historyDB(t)
	if _, err := delta.Pull(t.Context(), writer, "main", aether.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(dir, "release")
	if _, err := source.ExportSnapshot(t.Context(), release, aether.SnapshotExportOptions{Policy: aether.RetentionPolicy{KeepLastCommits: 1}}); err != nil {
		t.Fatal(err)
	}
	cut, err := aether.Open(release, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	history = appendHistory(t, source, history, 15)
	pushHistory(t, source, writer)
	if writes != 2 {
		t.Fatal("hint PUTs", writes)
	}
	ancestors, ok := writer.getHint(t.Context(), history[len(history)-1])
	want := slices.Clone(history[:len(history)-1])
	slices.Reverse(want)
	if !ok || !slices.Equal(ancestors, want) {
		t.Fatal("writer hint lost release history", len(ancestors), len(want))
	}
	pull := func(t *testing.T, db *aether.DB, first int, preserve, expectHint bool) {
		t.Helper()
		var hints, active, peak atomic.Int64
		ids := make(map[string]int)
		for i, h := range history {
			ids[protocol.Hex(h)] = i
		}
		gets := make([]atomic.Int64, len(history))
		var once sync.Once
		gate := make(chan struct{})
		readCfg := cfg
		readCfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			if r.Method == "GET" {
				path := r.URL.Path
				if strings.Contains(path, "/hints/") {
					hints.Add(1)
					if !strings.HasSuffix(path, protocol.HintKey(history[len(history)-1])) {
						t.Error("wrong hint key", path)
					}
				}
				i, ok := ids[path[strings.LastIndexByte(path, '/')+1:]]
				if ok && strings.Contains(path, "/chunks/") {
					gets[i].Add(1)
					n := active.Add(1)
					defer active.Add(-1)
					for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
					}
					if expectHint && hints.Load() > 0 {
						if n >= 2 {
							once.Do(func() { close(gate) })
						}
						select {
						case <-gate:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
				}
			}
			return base.RoundTrip(r)
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		r := observedCAS{Remote: bucketClient(t, readCfg)}
		res, err := db.Pull(ctx, r, "main", aether.SyncOptions{Concurrency: 4, PreserveHistoryBoundaries: preserve})
		if err != nil || res.LocalHead != history[len(history)-1] {
			t.Fatal(res, err)
		}
		t.Logf("delta=%d hint GET=%d peak Commit GET=%d", len(history)-first, hints.Load(), peak.Load())
		if expectHint && (hints.Load() != 1 || peak.Load() <= 1) || !expectHint && hints.Load() != 0 || peak.Load() > 4 {
			t.Fatal("unexpected hint or concurrency")
		}
		for i := range gets {
			want := int64(1)
			if i < first {
				want = 0
			}
			if n := gets[i].Load(); n != want {
				t.Fatalf("commit %d: GET %d want %d", i, n, want)
			}
		}
	}
	t.Run("cold", func(t *testing.T) { pull(t, historyDB(t), 0, false, true) })
	t.Run("delta", func(t *testing.T) { pull(t, delta, 10, false, true) })
	t.Run("retained", func(t *testing.T) { pull(t, cut, 10, true, true) })
	if snap, err := cut.SnapshotAt(history[8]); !errors.Is(err, aether.ErrCommitNotFound) {
		if snap != nil {
			snap.Close()
		}
		t.Fatal("release cut lost in delta pull", err)
	}
	for _, n := range []int{1, 2} {
		first := len(history)
		history = appendHistory(t, source, history, n)
		pushHistory(t, source, writer)
		t.Run(fmt.Sprintf("daily-%d", n), func(t *testing.T) { pull(t, delta, first, false, false) })
	}
}

func TestOptionalHistoryHintFailures(t *testing.T) {
	b := newTestBucket(t)
	cfg := b.config
	base := cfg.HTTPClient.Transport
	source := historyDB(t)
	var history []aether.Hash32
	for _, status := range []int{403, 409, 412, 503} {
		var puts int
		cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			if r.Method == "PUT" && strings.Contains(r.URL.Path, "/hints/") {
				puts++
				return historyResponse(status, nil), nil
			}
			return base.RoundTrip(r)
		})}
		history = appendHistory(t, source, history, 4)
		pushHistory(t, source, bucketClient(t, cfg))
		if puts != 1 {
			t.Fatal("hint PUT attempts", status, puts)
		}
	}
	head := history[len(history)-1]
	for _, status := range []int{404, 403, 200} {
		var gets atomic.Int64
		cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			if r.Method == "GET" && strings.Contains(r.URL.Path, "/hints/") {
				gets.Add(1)
				return historyResponse(status, []byte("bad hint")), nil
			}
			return base.RoundTrip(r)
		})}
		res, err := historyDB(t).Pull(t.Context(), bucketClient(t, cfg), "main", aether.SyncOptions{})
		if err != nil || res.LocalHead != head || gets.Load() != 1 {
			t.Fatal("hint fallback", status, gets.Load(), res, err)
		}
	}
}

func TestUnreachableHintObjectsStayOutOfStore(t *testing.T) {
	b := newTestBucket(t)
	writer := bucketClient(t, b.config)
	source := historyDB(t)
	history := appendHistory(t, source, nil, 12)
	pushHistory(t, source, writer)
	head := history[len(history)-1]
	missing := aether.Hash32{27}
	orphan := chunk.EncodeCommit(aether.Hash32{}, 17, nil)
	blob := chunk.EncodeBlob(bytes.Repeat([]byte{3}, 3000))
	unreachable := []aether.Hash32{missing}
	for _, raw := range []chunk.View{orphan, blob} {
		h := aether.Hash32(blake3.Sum256(raw))
		unreachable = append(unreachable, h)
		if err := writer.PutChunk(t.Context(), h, raw); err != nil {
			t.Fatal(err)
		}
	}
	cfg := b.config
	base := cfg.HTTPClient.Transport
	var fakeGets atomic.Int64
	all := make(chan struct{})
	cfg.HTTPClient = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		if r.Method == "GET" && strings.Contains(path, "/hints/") {
			return historyResponse(200, historyPayload(head, unreachable...)), nil
		}
		if r.Method == "GET" && strings.HasSuffix(path, protocol.ChunkKey(history[7])) {
			select {
			case <-all:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		resp, err := base.RoundTrip(r)
		if r.Method == "GET" {
			for _, h := range unreachable {
				if strings.HasSuffix(path, protocol.ChunkKey(h)) && fakeGets.Add(1) == 3 {
					close(all)
				}
			}
		}
		return resp, err
	})}
	path := filepath.Join(t.TempDir(), "reader")
	db, err := aether.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	res, err := db.Pull(ctx, bucketClient(t, cfg), "main", aether.SyncOptions{Concurrency: 4})
	if closeErr := db.Close(); err != nil || closeErr != nil || res.LocalHead != head || fakeGets.Load() != 3 {
		t.Fatal(res, err, closeErr, fakeGets.Load())
	}
	o, err := storage.Observe(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	for _, h := range unreachable {
		if _, err := o.Lookup(h); !errors.Is(err, storage.ErrChunkNotFound) {
			t.Fatal("unreachable hash in persisted index", h, err)
		}
	}
}
