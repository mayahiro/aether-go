package aether

import (
	"bytes"
	"context"
	"sync"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

type received struct {
	base    *storage.Store
	overlay interface {
		Lookup(Hash32) (chunk.View, error)
	}
	chunks map[Hash32]chunk.View
	meta   *storage.MetaEdit
}

func newReceived(s *storage.Store) *received {
	return &received{base: s, chunks: make(map[Hash32]chunk.View), meta: storage.EditMeta(s.Meta)}
}
func (b *received) lookupLocal(ctx context.Context, h Hash32) (chunk.View, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if p := b.chunks[h]; p != nil {
		return p, true, nil
	}
	var v chunk.View
	var err error
	if b.overlay != nil {
		v, err = b.overlay.Lookup(h)
	} else {
		v, err = b.base.Lookup(h)
	}
	if err == ErrChunkNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, &storage.BaseError{Err: err}
	}
	return v, true, nil
}
func (b *received) Borrow(h Hash32) (chunk.View, error) {
	v, ok, err := b.lookupLocal(context.Background(), h)
	if ok || err != nil {
		return v, err
	}
	if b.meta.Target(h) {
		return nil, &MissingChunksError{Hashes: []Hash32{h}}
	}
	return nil, ErrCorrupt
}
func (b *received) add(h Hash32, p chunk.View, id Hash32) error {
	return b.addContext(context.Background(), h, p, id)
}
func (b *received) addContext(ctx context.Context, h Hash32, p chunk.View, id Hash32) error {
	if _, exists, err := b.lookupLocal(ctx, h); err != nil || exists {
		return err
	}
	edit := storage.EditMeta(&b.meta.Metadata)
	edit.Resolve(h)
	for e, target := range p.Edges(h) {
		_, exists, err := b.lookupLocal(ctx, target)
		if err != nil {
			return err
		}
		if exists || edit.Cut(e, target) {
			continue
		}
		if edit.Flags()&1 != 0 && edit.Remote != id {
			return ErrRemoteMismatch
		}
		edit.Set("\x01", string(id[:]))
		edit.Set(storage.EdgeKey(e), string(target[:]))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.meta.Merge(edit)
	b.chunks[h] = p
	return nil
}
func (b *received) verify(head Hash32) error { return b.verifyContext(context.Background(), head) }
func (b *received) verifyContext(ctx context.Context, head Hash32) error {
	return graphError(graph.NewCache().Verify(contextReader{ctx, b}, head, b.meta.Skip))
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
	mu                           sync.Mutex
	flights                      map[fetchKey]*flight
	pending, flushing, triage    map[fetchKey]chunk.View
	quarantined, quarantinedEver map[fetchKey]bool
	epoch                        uint64
	pubDone                      chan struct{}
	stageLock                    writerLock
	stage                        *pendingStage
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
	p := c.pending[key]
	if p == nil {
		p = c.flushing[key]
	}
	if p != nil {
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
			if err == nil && len(p) > 16+chunk.MaxBlobBytes {
				err = ErrCorruptChunk
			}
			if err == nil {
				p = bytes.Clone(p)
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
	g           *generation
	tracker     *graph.Tracker
	extra       []Hash32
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
	return &lazy{db: db, ctx: ctx, remote: r, head: h, g: g, b: newReceived(g.store)}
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
	if l.tracker == nil {
		l.tracker = graph.NewTracker()
		roots := append(l.roots(), l.extra...)
		if err = l.tracker.AddRoots(l.ctx, contextReader{l.ctx, l.b}, l.b.meta, roots); err != nil {
			l.tracker = nil
			return nil, baseCause(graphError(err))
		}
	}
	before := l.b.meta
	l.b.meta = storage.EditMeta(&before.Metadata)
	owners, err := trackChunk(l.ctx, l.b, l.tracker, h, p, l.remote.ID())
	if err == nil {
		err = l.db.admitPending(l.ctx, fetchKey{l.remote.ID(), h}, p)
	}
	if err != nil {
		delete(l.b.chunks, h)
		l.b.meta = before
		l.tracker = nil
		return nil, baseCause(err)
	}
	before.Merge(l.b.meta)
	l.b.meta = before
	l.extra = append(l.extra, owners...)
	return p, nil
}
func (l *lazy) roots() []Hash32 {
	roots := heldHeads(l.g)
	return append(roots, l.head, l.other)
}
func heldHeads(g *generation) []Hash32 {
	roots := g.store.Meta.Heads()
	for _, h := range g.names {
		roots = append(roots, h)
	}
	return roots
}
func trackChunk(ctx context.Context, b *received, t *graph.Tracker, h Hash32, p chunk.View, id Hash32) ([]Hash32, error) {
	if !b.meta.AcceptsKind(h, p.Kind()) {
		return nil, graphError(ErrCorrupt)
	}
	r := contextReader{ctx, b}
	var extra []Hash32
	for _, owner := range b.meta.MissingCommitOwners(h) {
		if !t.Visited(owner) {
			extra = append(extra, owner)
		}
	}
	if len(extra) > 0 {
		if err := t.AddRoots(ctx, r, b.meta, extra); err != nil {
			return nil, graphError(err)
		}
	}
	if err := b.addContext(ctx, h, p, id); err != nil {
		return nil, err
	}
	return extra, graphError(t.VerifyAdded(ctx, r, b.meta, h, p))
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
	if err := db.flushLocked(ctx, g); err != nil {
		return err
	}
	return db.syncLocked(db.current.Load())
}
func (b *received) receive(ctx context.Context, r Remote, h Hash32) (chunk.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if v, exists, err := b.lookupLocal(ctx, h); exists || err != nil {
		return v, baseCause(err)
	}
	p, err := r.GetChunk(ctx, h)
	if err != nil {
		return nil, err
	}
	if err = protocol.ValidateChunk(h, p); err != nil {
		return nil, err
	}
	p = bytes.Clone(p)
	if err = b.addContext(ctx, h, p, r.ID()); err != nil {
		return nil, err
	}
	return p, nil
}

type fetchDepth byte

const (
	fetchTip fetchDepth = iota
	fetchGraph
	restoreGraph
	fillMissing
)

func readRemoteChunk(ctx context.Context, r Remote, h Hash32) (chunk.View, error) {
	raw, err := r.GetChunk(ctx, h)
	if err != nil {
		return nil, err
	}
	if protocol.IsHintChunk(ctx) && len(raw) > chunk.MaxCommitBytes {
		return nil, ErrCorruptChunk
	}
	if err := protocol.ValidateChunk(h, raw); err != nil {
		return nil, err
	}
	return bytes.Clone(raw), nil
}

type graphFetch struct {
	*received
	ctx    context.Context
	remote Remote
	head   Hash32
	depth  fetchDepth
	seen   map[Hash32]bool
}

func (f *graphFetch) expand(h Hash32, v chunk.View, enqueue func(Hash32, bool)) {
	for e, child := range v.Edges(h) {
		parent := e.Role == chunk.ParentRole
		if f.depth == fetchTip && (h != f.head || parent) {
			continue
		}
		if f.meta.Cut(e, child) {
			if f.depth != restoreGraph {
				continue
			}
			f.meta.Delete(storage.HistoryKey(h, e.Slot))
		}
		if !f.seen[child] {
			f.seen[child] = true
			enqueue(child, parent)
		}
	}
}

func (f *graphFetch) store(h Hash32, v chunk.View) error {
	if f.depth == fetchTip || f.depth == fillMissing {
		return f.addContext(f.ctx, h, v, f.remote.ID())
	}
	f.chunks[h] = v
	f.meta.Resolve(h)
	return nil
}

func (f *graphFetch) local(h Hash32) (chunk.View, error) {
	v, local, err := f.lookupLocal(f.ctx, h)
	if err != nil || local {
		return v, baseCause(err)
	}
	if f.depth == fillMissing && !f.meta.Target(h) {
		return nil, ErrCorrupt
	}
	if f.remote == nil {
		return nil, ErrRemoteUnavailable
	}
	return nil, nil
}

func (b *received) download(ctx context.Context, r Remote, head Hash32, depth fetchDepth, concurrency int, hint protocol.HistoryHint) error {
	f := graphFetch{b, ctx, r, head, depth, map[Hash32]bool{head: true}}
	if concurrency == 0 {
		concurrency = protocol.DefaultConcurrency
	}
	var err error
	if depth == fetchTip || concurrency == 1 {
		err = f.fetchBatches(concurrency)
	} else {
		err = f.fetchParallel(concurrency, hint)
	}
	if err != nil {
		return err
	}
	return b.verifyContext(ctx, head)
}

func (f *graphFetch) fetchBatches(concurrency int) error {
	frontier := []Hash32{f.head}
	enqueue := func(h Hash32, _ bool) { frontier = append(frontier, h) }
	for len(frontier) > 0 {
		var missing []Hash32
		for i := 0; i < len(frontier); i++ {
			h := frontier[i]
			v, err := f.local(h)
			if err != nil {
				return err
			}
			if v == nil {
				missing = append(missing, h)
			} else {
				f.expand(h, v, enqueue)
			}
		}
		frontier = frontier[:0]
		out := make([]chunk.View, len(missing))
		err := protocol.Parallel(f.ctx, len(missing), concurrency, func(ctx context.Context, i int) error {
			v, err := readRemoteChunk(ctx, f.remote, missing[i])
			out[i] = v
			return err
		})
		if err != nil {
			return err
		}
		for i, h := range missing {
			if err := f.store(h, out[i]); err != nil {
				return err
			}
			f.expand(h, out[i], enqueue)
		}
	}
	return nil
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
