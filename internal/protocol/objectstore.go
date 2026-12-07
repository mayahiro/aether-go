package protocol

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/index"
)

const (
	putCacheBytes = 16 << 20
	maxCacheEntry = 4 << 20
	prefetchBytes = 32 << 20
)

type ChunkCache struct {
	mu     sync.Mutex
	chunks map[Hash]chunk.View
	order  []Hash
	bytes  int
}

func (c *ChunkCache) get(h Hash) chunk.View {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chunks[h]
}

func (c *ChunkCache) Add(h Hash, p []byte) {
	if len(p) > maxCacheEntry {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chunks[h] != nil {
		return
	}
	if c.chunks == nil {
		c.chunks = make(map[Hash]chunk.View)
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

type PrefetchBudget struct {
	mu        sync.Mutex
	remaining int64
}

func (b *PrefetchBudget) reserve(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.remaining {
		return false
	}
	b.remaining -= n
	return true
}

func (b *PrefetchBudget) release(n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remaining += n
}

func (b *PrefetchBudget) Exhausted() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.remaining <= 0
}

func (b *PrefetchBudget) takeStep() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := min(int64(64<<10), b.remaining)
	b.remaining -= n
	return n
}

var errPrefetchFull = errors.New("prefetch budget exhausted")

type BudgetReader struct {
	body                  io.Reader
	budget                *PrefetchBudget
	limit, reserved, used int64
}

func (r *BudgetReader) Read(p []byte) (int, error) {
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
				return 0, ErrTooLarge
			}
			return 0, errPrefetchFull
		}
	}
	n, err := r.body.Read(p[:min(int64(len(p)), r.reserved-r.used)])
	r.used += int64(n)
	return n, err
}

func ReadChunk(ctx context.Context, resp *http.Response, h Hash, limit int64, budget *PrefetchBudget) ([]byte, error) {
	if resp.ContentLength > limit {
		return nil, ErrCorrupt
	}
	r := BudgetReader{body: resp.Body, budget: budget, limit: limit}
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
	p, err := Body(body, limit)
	if errors.Is(err, errPrefetchFull) {
		return nil, nil
	}
	if errors.Is(err, ErrTooLarge) {
		return nil, ErrCorrupt
	}
	if err != nil {
		return nil, err
	}
	if err := ValidateChunk(h, p); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	retained = int64(len(p))
	return p, nil
}

type ObjectVerifier struct {
	Chunks      ChunkCache
	concurrency int
	read        func(context.Context, Hash, *PrefetchBudget) ([]byte, error)
	verifyMu    sync.Mutex
	verified    *graph.Cache
}

func NewObjectVerifier(concurrency int, read func(context.Context, Hash, *PrefetchBudget) ([]byte, error)) *ObjectVerifier {
	return &ObjectVerifier{concurrency: concurrency, read: read, verified: graph.NewCache()}
}

type objectReader struct {
	ctx        context.Context
	c          *ObjectVerifier
	Prefetched map[Hash]chunk.View
}

func (r objectReader) Borrow(h Hash) (chunk.View, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if v := r.Prefetched[h]; v != nil {
		return v, nil
	}
	if v := r.c.Chunks.get(h); v != nil {
		return v, nil
	}
	return r.c.read(r.ctx, h, nil)
}

func (c *ObjectVerifier) commitVerified(h Hash) bool {
	if !c.verifyMu.TryLock() {
		return false
	}
	defer c.verifyMu.Unlock()
	return c.verified.CommitVerified(h)
}

func (r objectReader) prefetch(head Hash, limit int64) error {
	if r.c.commitVerified(head) {
		return r.ctx.Err()
	}
	budget := &PrefetchBudget{remaining: limit}
	frontier := []Hash{head}
	seen := map[Hash]bool{head: true}
	tableNodes := map[Hash]bool{}
	for len(frontier) > 0 {
		var next []Hash
		for batch := range slices.Chunk(frontier, r.c.concurrency) {
			out := make([]chunk.View, len(batch))
			err := Parallel(r.ctx, len(batch), r.c.concurrency, func(ctx context.Context, i int) error {
				h := batch[i]
				if p := r.c.Chunks.get(h); p != nil {
					if budget.reserve(int64(len(p))) {
						out[i] = p
					}
					return nil
				}
				p, err := r.c.read(ctx, h, budget)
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
				r.Prefetched[h] = p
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

func (c *ObjectVerifier) Prefetch(ctx context.Context, next Hash, limit int64) (objectReader, error) {
	r := objectReader{ctx, c, make(map[Hash]chunk.View)}
	return r, r.prefetch(next, limit)
}

func (c *ObjectVerifier) VerifyCandidate(ctx context.Context, expected *Hash, next Hash) error {
	r, err := c.Prefetch(ctx, next, prefetchBytes)
	if err != nil {
		return err
	}
	c.verifyMu.Lock()
	err = c.verified.Verify(r, next, nil)
	c.verifyMu.Unlock()
	if err != nil || expected == nil {
		return err
	}
	ok, err := graph.Ancestor(r, *expected, next)
	if err == nil && !ok {
		return ErrCorrupt
	}
	return err
}

func ChunkKey(h Hash) string { s := Hex(h); return "chunks/" + s[:2] + "/" + s }

func (c *ObjectVerifier) VerifyUpdate(ctx context.Context, store *ChunkStore, id Hash, branch string, cur RefState, u RefUpdate) error {
	if u.NextCommit == nil {
		return nil
	}
	var err error
	if proof, ok := MatchVerifiedCAS(ctx, store, id, branch, cur, u); ok {
		err = Parallel(ctx, len(proof.VerifyOnly), c.concurrency, func(ctx context.Context, i int) error {
			_, err := c.read(ctx, proof.VerifyOnly[i], nil)
			return err
		})
	} else {
		err = c.VerifyCandidate(ctx, cur.Commit, *u.NextCommit)
	}
	if errors.Is(err, chunk.ErrCorrupt) {
		return errors.Join(ErrCorrupt, err)
	}
	return err
}
