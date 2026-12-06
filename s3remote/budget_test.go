package s3remote

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestBudgetReaderAccounting(t *testing.T) {
	raw := chunk.EncodeBlob(bytes.Repeat([]byte{7}, 128<<10))
	h := aether.Hash32(blake3.Sum256(raw))
	n := int64(len(raw))
	const limit = 16 + aether.MaxBlobBytes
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
		{"chunked-empty", -1, n, http.NoBody, aether.ErrCorruptChunk, 0},
		{"known-empty", 0, n, http.NoBody, aether.ErrCorruptChunk, 0},
		{"bad-digest", -1, n, bytes.NewReader(raw[:500]), aether.ErrCorruptChunk, 0},
		{"known-oversize", limit + 1, limit, http.NoBody, aether.ErrCorruptChunk, 0},
		{"chunked-oversize", -1, limit, bytes.NewReader(make([]byte, limit+1)), aether.ErrCorruptChunk, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &prefetchBudget{remaining: tc.budget}
			resp := &http.Response{Body: io.NopCloser(tc.body), ContentLength: tc.length}
			got, err := readChunk(t.Context(), resp, h, limit, b)
			if !errors.Is(err, tc.want) || int64(len(got)) != tc.held || b.remaining != tc.budget-tc.held {
				t.Fatal("read, returned bytes, remaining", err, len(got), b.remaining)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	budget := &prefetchBudget{remaining: n}
	resp := &http.Response{ContentLength: -1, Body: io.NopCloser(bytes.NewReader(raw))}
	if _, err := readChunk(ctx, resp, h, limit, budget); !errors.Is(err, context.Canceled) || budget.remaining != n {
		t.Fatal("canceled body kept reservation", err, budget.remaining)
	}
	cfg := newTestBucket(t).config
	cfg.HTTPClient = &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		t.Fatal("zero budget sent a GET")
		return nil, nil
	})}
	if p, err := bucketClient(t, cfg).getChunk(t.Context(), h, &prefetchBudget{}); p != nil || err != nil {
		t.Fatal(p, err)
	}
}
