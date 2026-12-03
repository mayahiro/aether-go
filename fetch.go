package aether

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

type received struct {
	base   *storage.Store
	chunks map[Hash32]chunk.View
	meta   *storage.MetaEdit
}

func newReceived(s *storage.Store) *received {
	return &received{s, make(map[Hash32]chunk.View), storage.EditMeta(s.Meta)}
}
func (b *received) Borrow(h Hash32) (chunk.View, error) {
	if p := b.chunks[h]; p != nil {
		return p, nil
	}
	v, err := b.base.Lookup(h)
	if err == ErrChunkNotFound {
		if b.meta.Target(h) {
			return nil, &MissingChunksError{Hashes: []Hash32{h}}
		}
		return nil, ErrCorrupt
	}
	return v, err
}
func (b *received) has(h Hash32) bool {
	if b.chunks[h] != nil {
		return true
	}
	_, err := b.base.Lookup(h)
	return err == nil
}
func (b *received) add(h Hash32, p chunk.View, id Hash32) error {
	if b.has(h) {
		return nil
	}
	b.chunks[h] = p
	b.meta.Resolve(h)
	for e, target := range p.Edges(h) {
		if !b.has(target) && !b.meta.Cut(e, target) {
			if b.meta.Flags()&1 != 0 && b.meta.Remote != id {
				return ErrRemoteMismatch
			}
			b.meta.Set("\x01", string(id[:]))
			b.meta.Set(storage.EdgeKey(e), string(target[:]))
		}
	}
	return nil
}
func (b *received) verify(head Hash32) error {
	if err := graph.NewCache().Verify(b, head, b.meta.Skip); err != nil {
		return errors.Join(ErrCorruptChunk, err)
	}
	return nil
}
func (b *received) stage() (*storage.Stage, error) {
	stage := &storage.Stage{Base: b.base, Meta: b.meta}
	for _, v := range b.chunks {
		if _, err := stage.Put(v); err != nil {
			return nil, err
		}
	}
	return stage, nil
}

type fetchKey struct{ id, h Hash32 }
type flight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	p       chunk.View
	err     error
}
type fetchCache struct {
	mu      sync.Mutex
	flights map[fetchKey]*flight
	pending map[fetchKey]chunk.View
}

func (db *DB) source() Remote { db.fetch.mu.Lock(); defer db.fetch.mu.Unlock(); return db.remote }
func (db *DB) bind(r Remote)  { db.fetch.mu.Lock(); db.remote = r; db.fetch.mu.Unlock() }
func (db *DB) fetchChunk(ctx context.Context, r Remote, h Hash32) (chunk.View, func(), error) {
	if r == nil {
		return nil, nil, ErrRemoteUnavailable
	}
	key := fetchKey{r.ID(), h}
	c := &db.fetch
	c.mu.Lock()
	if p := c.pending[key]; p != nil {
		c.mu.Unlock()
		return p, func() {}, nil
	}
	call := c.flights[key]
	if call == nil {
		if c.flights == nil {
			c.flights = map[fetchKey]*flight{}
		}
		fetchCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		call = &flight{done: make(chan struct{}), cancel: cancel}
		c.flights[key] = call
		go func() {
			p, err := r.GetChunk(fetchCtx, h)
			if err == nil {
				err = protocol.ValidateChunk(h, p)
			}
			c.mu.Lock()
			call.p, call.err = p, err
			close(call.done)
			c.mu.Unlock()
			cancel()
		}()
	}
	call.waiters++
	c.mu.Unlock()
	release := func() {
		c.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			call.cancel()
			if c.flights[key] == call {
				delete(c.flights, key)
			}
		}
		c.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		release()
		return nil, nil, ctx.Err()
	case <-call.done:
		if call.err != nil {
			release()
			return nil, nil, call.err
		}
		return call.p, release, nil
	}
}

type lazy struct {
	db          *DB
	ctx         context.Context
	remote      Remote
	head, other Hash32
	mu          sync.Mutex
	b           *received
}

func (db *DB) lazyReader(ctx context.Context, g *generation, h Hash32) *lazy {
	r := g.origin
	if r == nil {
		r = db.source()
	}
	if r != nil && r.ID() != g.store.Meta.Remote {
		r = nil
	}
	return &lazy{db: db, ctx: ctx, remote: r, head: h, b: newReceived(g.store)}
}
func (l *lazy) Borrow(h Hash32) (chunk.View, error) {
	if err := l.ctx.Err(); err != nil {
		return nil, err
	}
	if v, err := l.b.base.Lookup(h); err != ErrChunkNotFound {
		return v, err
	}
	l.mu.Lock()
	if v := l.b.chunks[h]; v != nil {
		l.mu.Unlock()
		return v, nil
	}
	allowed := l.b.meta.Target(h)
	l.mu.Unlock()
	if !allowed {
		return nil, ErrCorrupt
	}
	p, release, err := l.db.fetchChunk(l.ctx, l.remote, h)
	if err != nil {
		return nil, err
	}
	defer release()
	l.mu.Lock()
	defer l.mu.Unlock()
	if existing := l.b.chunks[h]; existing != nil {
		return existing, nil
	}
	before := l.b.meta.Metadata
	if err = l.b.add(h, p, l.remote.ID()); err == nil {
		for _, head := range [...]Hash32{l.head, l.other} {
			if head != (Hash32{}) && l.b.has(head) {
				if err = l.b.verify(head); err != nil {
					break
				}
			}
		}
	}
	if err != nil {
		delete(l.b.chunks, h)
		l.b.meta = storage.EditMeta(&before)
		return nil, err
	}
	c := &l.db.fetch
	c.mu.Lock()
	if !l.db.closing.Load() {
		if c.pending == nil {
			c.pending = map[fetchKey]chunk.View{}
		}
		c.pending[fetchKey{l.remote.ID(), h}] = p
	}
	c.mu.Unlock()
	return p, nil
}

func (l *lazy) count(root Hash32) (uint64, error) {
	if root == (Hash32{}) {
		return 0, nil
	}
	v, err := l.Borrow(root)
	if err != nil {
		return 0, err
	}
	switch v.Kind() {
	case chunk.Leaf:
		return uint64(v.Len()), nil
	case chunk.Internal:
		var n uint64
		for i := range v.Len() {
			count, err := l.count(v.Item(i).Hash)
			if err != nil {
				return 0, err
			}
			n += count
		}
		return n, nil
	default:
		return 0, ErrCorrupt
	}
}

// FlushCache durably stores completed lazy reads and their remaining boundaries.
func (db *DB) FlushCache(ctx context.Context) error {
	if err := db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return err
	}
	if g.store.Format != 2 {
		return ErrUpgradeRequired
	}
	if err := db.flushLocked(ctx, g); err != nil {
		return err
	}
	return db.syncLocked(db.current.Load())
}
func (db *DB) flushLocked(ctx context.Context, g *generation) error {
	c := &db.fetch
	c.mu.Lock()
	pending := c.pending
	c.pending = nil
	c.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	success := false
	defer func() {
		if !success {
			c.mu.Lock()
			if c.pending == nil {
				c.pending = pending
			} else {
				for k, v := range pending {
					c.pending[k] = v
				}
			}
			c.mu.Unlock()
		}
	}()
	b := newReceived(g.store)
	// A reader can finish several generations of dependencies before the writer flushes.
	waiting := make(map[Hash32]chunk.View, len(pending))
	for k, v := range pending {
		if k.id == b.meta.Remote {
			waiting[k.h] = v
		}
	}
	queue := make([]Hash32, 0, len(waiting))
	for h := range waiting {
		if b.meta.Target(h) {
			queue = append(queue, h)
		}
	}
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		h := queue[0]
		queue = queue[1:]
		v := waiting[h]
		if v == nil {
			continue
		}
		delete(waiting, h)
		if err := b.add(h, v, g.store.Meta.Remote); err != nil {
			return err
		}
		for _, child := range v.Edges(h) {
			if waiting[child] != nil && b.meta.Target(child) {
				queue = append(queue, child)
			}
		}
	}
	if len(b.chunks) > 0 {
		for _, head := range append(b.meta.Heads(), slices.Collect(maps.Values(g.names))...) {
			if err := b.verify(head); err != nil {
				return err
			}
		}
		stage, err := b.stage()
		if err != nil {
			return err
		}
		if err = db.persist(g, stage, g.store.Refs, g.names); err != nil {
			return err
		}
	}
	success = true
	return nil
}
func (b *received) receive(ctx context.Context, r Remote, h Hash32) (chunk.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.has(h) {
		return b.Borrow(h)
	}
	p, err := r.GetChunk(ctx, h)
	if err != nil {
		return nil, err
	}
	if err = protocol.ValidateChunk(h, p); err != nil {
		return nil, err
	}
	p = bytes.Clone(p)
	if err = b.add(h, p, r.ID()); err != nil {
		return nil, err
	}
	return p, nil
}

type fetchDepth byte

const (
	fetchTip fetchDepth = iota
	fetchGraph
	restoreGraph
)

func (b *received) download(ctx context.Context, r Remote, head Hash32, depth fetchDepth) error {
	seen := map[Hash32]bool{}
	stack := []Hash32{head}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		last := len(stack) - 1
		h := stack[last]
		stack = stack[:last]
		if seen[h] {
			continue
		}
		seen[h] = true
		var v chunk.View
		var err error
		if depth != fetchTip && !b.has(h) {
			var raw []byte
			raw, err = r.GetChunk(ctx, h)
			if err == nil {
				err = protocol.ValidateChunk(h, raw)
			}
			if err == nil {
				v = bytes.Clone(raw)
				b.chunks[h] = v
				b.meta.Resolve(h)
			}
		} else {
			v, err = b.receive(ctx, r, h)
		}
		if err != nil {
			return err
		}
		for e, child := range v.Edges(h) {
			if depth == fetchTip && (h != head || e.Role == chunk.ParentRole) {
				continue
			}
			if b.meta.Cut(e, child) {
				if depth != restoreGraph {
					continue
				}
				b.meta.Delete(storage.HistoryKey(h, e.Slot))
			}
			stack = append(stack, child)
		}
	}
	return b.verify(head)
}

type localReader struct{ l *lazy }

func (r localReader) Borrow(h Hash32) (chunk.View, error) {
	l := r.l
	if e := l.ctx.Err(); e != nil {
		return nil, e
	}
	if v, e := l.b.base.Lookup(h); e != ErrChunkNotFound {
		return v, e
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if raw := l.b.chunks[h]; raw != nil {
		return raw, nil
	}
	if l.b.meta.Target(h) {
		return nil, ErrRemoteUnavailable
	}
	return nil, ErrCorrupt
}
