package s3remote

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/protocol"
)

const (
	putCacheBytes = 16 << 20
	maxCacheEntry = 4 << 20
	prefetchBytes = 32 << 20
)

type chunkCache struct {
	mu     sync.Mutex
	chunks map[aether.Hash32]chunk.View
	order  []aether.Hash32
	bytes  int
}

func (c *chunkCache) get(h aether.Hash32) chunk.View {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chunks[h]
}

func (c *chunkCache) add(h aether.Hash32, p []byte) {
	if len(p) > maxCacheEntry {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chunks[h] != nil {
		return
	}
	if c.chunks == nil {
		c.chunks = make(map[aether.Hash32]chunk.View)
	}
	for c.bytes+len(p) > putCacheBytes {
		old := c.order[0]
		c.order = c.order[1:]
		c.bytes -= len(c.chunks[old])
		delete(c.chunks, old)
	}
	c.chunks[h] = bytes.Clone(p)
	c.order = append(c.order, h)
	c.bytes += len(p)
}

type prefetchBudget struct {
	mu        sync.Mutex
	remaining int64
}

func (b *prefetchBudget) reserve(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.remaining {
		return false
	}
	b.remaining -= n
	return true
}

func (b *prefetchBudget) release(n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remaining += n
}

func (b *prefetchBudget) exhausted() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.remaining <= 0
}

func (b *prefetchBudget) takeStep() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := min(int64(64<<10), b.remaining)
	b.remaining -= n
	return n
}

var errPrefetchFull = errors.New("prefetch budget exhausted")

type budgetReader struct {
	body                  io.Reader
	budget                *prefetchBudget
	limit, reserved, used int64
}

func (r *budgetReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.used == r.reserved {
		r.reserved += r.budget.takeStep()
		if r.used == r.reserved {
			var probe [1]byte
			n, err := r.body.Read(probe[:])
			if n == 0 {
				return 0, err
			}
			if r.used == r.limit {
				return 0, protocol.ErrTooLarge
			}
			return 0, errPrefetchFull
		}
	}
	n, err := r.body.Read(p[:min(int64(len(p)), r.reserved-r.used)])
	r.used += int64(n)
	return n, err
}

func readChunk(ctx context.Context, resp *http.Response, h protocol.Hash, limit int64, budget *prefetchBudget) ([]byte, error) {
	if resp.ContentLength > limit {
		return nil, aether.ErrCorruptChunk
	}
	r := budgetReader{body: resp.Body, budget: budget, limit: limit}
	var body io.Reader = resp.Body
	var retained int64
	if budget != nil {
		defer func() { budget.release(r.reserved - retained) }()
		if resp.ContentLength > 0 {
			limit = resp.ContentLength
			if !budget.reserve(limit) {
				return nil, nil
			}
			r.reserved = limit
		} else {
			body = &r
		}
	}
	p, err := protocol.Body(body, limit)
	if errors.Is(err, errPrefetchFull) {
		return nil, nil
	}
	if errors.Is(err, protocol.ErrTooLarge) {
		return nil, aether.ErrCorruptChunk
	}
	if err != nil {
		return nil, err
	}
	if err := protocol.ValidateChunk(h, p); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	retained = int64(len(p))
	return p, nil
}

type objectReader struct {
	ctx        context.Context
	c          *Client
	prefetched map[aether.Hash32]chunk.View
}

func (r objectReader) Borrow(h aether.Hash32) (chunk.View, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if v := r.prefetched[h]; v != nil {
		return v, nil
	}
	if v := r.c.putCache.get(h); v != nil {
		return v, nil
	}
	return r.c.GetChunk(r.ctx, h)
}

func (c *Client) commitVerified(h aether.Hash32) bool {
	if !c.verifyMu.TryLock() {
		return false
	}
	defer c.verifyMu.Unlock()
	return c.verified.CommitVerified(h)
}

func (r objectReader) prefetch(head aether.Hash32, limit int64) error {
	if r.c.commitVerified(head) {
		return r.ctx.Err()
	}
	budget := &prefetchBudget{remaining: limit}
	frontier := []aether.Hash32{head}
	seen := map[aether.Hash32]bool{head: true}
	tableNodes := map[aether.Hash32]bool{}
	for len(frontier) > 0 {
		var next []aether.Hash32
		for batch := range slices.Chunk(frontier, r.c.cfg.HeadConcurrency) {
			out := make([]chunk.View, len(batch))
			err := protocol.Parallel(r.ctx, len(batch), r.c.cfg.HeadConcurrency, func(ctx context.Context, i int) error {
				h := batch[i]
				if p := r.c.putCache.get(h); p != nil {
					if budget.reserve(int64(len(p))) {
						out[i] = p
					}
					return nil
				}
				p, err := r.c.getChunk(ctx, h, budget)
				out[i] = p
				return err
			})
			if err != nil {
				return err
			}
			full := false
			for i, p := range out {
				if p == nil {
					full = true
					continue
				}
				h := batch[i]
				r.prefetched[h] = p
				for e, child := range p.Edges(h) {
					if e.Role == chunk.TableRole || e.Role == chunk.ChildRole && tableNodes[h] {
						tableNodes[child] = true
					}
					if e.Role == chunk.BlobRole && tableNodes[h] {
						if err := index.CheckStorage(p.Key(int(e.Slot)), true); err != nil {
							return err
						}
					}
					if seen[child] {
						continue
					}
					seen[child] = true
					if e.Role != chunk.ParentRole || !r.c.commitVerified(child) {
						next = append(next, child)
					}
				}
			}
			if full {
				return nil
			}
		}
		frontier = next
	}
	return nil
}

func (c *Client) verifyCandidate(ctx context.Context, expected *aether.Hash32, next aether.Hash32) error {
	r := objectReader{ctx, c, make(map[aether.Hash32]chunk.View)}
	if err := r.prefetch(next, prefetchBytes); err != nil {
		return err
	}
	c.verifyMu.Lock()
	err := c.verified.Verify(r, next, nil)
	c.verifyMu.Unlock()
	if err != nil || expected == nil {
		return err
	}
	ok, err := graph.Ancestor(r, *expected, next)
	if err == nil && !ok {
		return aether.ErrCorruptChunk
	}
	return err
}
