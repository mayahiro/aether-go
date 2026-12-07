package protocol

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestBudgetReaderAccounting(t *testing.T) {
	raw := chunk.EncodeBlob(bytes.Repeat([]byte{7}, 128<<10))
	h := Hash(blake3.Sum256(raw))
	n := int64(len(raw))
	const limit = 16 + chunk.MaxBlobBytes
	injected := errors.New("interrupted body")
	for _, tc := range []struct {
		name           string
		length, budget int64
		body           io.Reader
		want           error
		held           int64
	}{
		{"chunked-exact", -1, n, bytes.NewReader(raw), nil, n},
		{"chunked-spare", -1, n + 500, bytes.NewReader(raw), nil, n},
		{"chunked-short", -1, n - 1, bytes.NewReader(raw), nil, 0},
		{"known-short", n, n - 1, bytes.NewReader(raw), nil, 0},
		{"known-io", n, n, iotest.ErrReader(injected), injected, 0},
		{"chunked-io", -1, n + 100, io.MultiReader(bytes.NewReader(raw), iotest.ErrReader(injected)), injected, 0},
		{"chunked-empty", -1, n, http.NoBody, ErrCorrupt, 0},
		{"known-empty", 0, n, http.NoBody, ErrCorrupt, 0},
		{"bad-digest", -1, n, bytes.NewReader(raw[:500]), ErrCorrupt, 0},
		{"known-oversize", limit + 1, limit, http.NoBody, ErrCorrupt, 0},
		{"chunked-oversize", -1, limit, bytes.NewReader(make([]byte, limit+1)), ErrCorrupt, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &PrefetchBudget{remaining: tc.budget}
			resp := &http.Response{Body: io.NopCloser(tc.body), ContentLength: tc.length}
			got, err := ReadChunk(t.Context(), resp, h, limit, b)
			if !errors.Is(err, tc.want) || int64(len(got)) != tc.held || b.remaining != tc.budget-tc.held {
				t.Fatal("read, returned bytes, remaining", err, len(got), b.remaining)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	budget := &PrefetchBudget{remaining: n}
	resp := &http.Response{ContentLength: -1, Body: io.NopCloser(bytes.NewReader(raw))}
	if _, err := ReadChunk(ctx, resp, h, limit, budget); !errors.Is(err, context.Canceled) || budget.remaining != n {
		t.Fatal("canceled body kept reservation", err, budget.remaining)
	}
}

func TestPutCacheBudgetAndOwnership(t *testing.T) {
	var cache ChunkCache
	raw := make([]byte, maxCacheEntry)
	for i := byte(1); i <= 6; i++ {
		raw[0] = i
		cache.Add(Hash{i}, raw)
		if cache.bytes > putCacheBytes {
			t.Fatal("cache budget", cache.bytes)
		}
	}
	cache.Add(Hash{7}, make([]byte, maxCacheEntry+1))
	if cache.get(Hash{2}) != nil || cache.get(Hash{3})[0] != 3 || cache.get(Hash{7}) != nil || cache.bytes != putCacheBytes {
		t.Fatal("FIFO or ownership", cache.bytes)
	}
}
