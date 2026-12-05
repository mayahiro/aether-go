package aether

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/storage"
)

type candidateFailure struct{ error }

func (e candidateFailure) Unwrap() error { return e.error }
func graphError(err error) error {
	var base *storage.BaseError
	if errors.As(err, &base) {
		return err
	}
	if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrMissingLocalChunks) {
		return candidateFailure{errors.Join(ErrCorruptChunk, err)}
	}
	return err
}
func corruptCandidate(err error) bool { var cause candidateFailure; return errors.As(err, &cause) }
func baseCause(err error) error {
	var base *storage.BaseError
	if errors.As(err, &base) {
		return base.Err
	}
	return err
}

type lookupReader interface {
	Lookup(Hash32) (chunk.View, error)
}
type stageReader struct{ stage *storage.Stage }

func (s stageReader) Borrow(h Hash32) (chunk.View, error) { return s.stage.VerifyBorrow(h) }

func verifyStage(ctx context.Context, s *storage.Stage, names map[string]Hash32, head Hash32, flush bool) (*storage.Metadata, error) {
	if err := s.FinalizeMetadataContext(ctx); err != nil {
		if flush {
			err = graphError(err)
		}
		return nil, err
	}
	m := s.Base.Meta
	if s.Meta != nil {
		m = &s.Meta.Metadata
	}
	r := contextReader{ctx, stageReader{s}}
	var err error
	if flush || s.ResolvedMissing() {
		err = m.VerifyHeads(r, names)
	} else if head != (Hash32{}) {
		err = graph.NewCache().Verify(r, head, m.Skip)
	}
	if err != nil {
		if flush {
			return nil, graphError(err)
		}
		return nil, publicationGraphError(baseCause(err))
	}
	return m, ctx.Err()
}
func matching(m map[fetchKey]chunk.View, id Hash32) map[Hash32]chunk.View {
	out := make(map[Hash32]chunk.View)
	for k, v := range m {
		if k.id == id {
			out[k.h] = v
		}
	}
	return out
}
func byHash(a, b Hash32) int { return bytes.Compare(a[:], b[:]) }

func expand(ctx context.Context, b *received, id Hash32, all map[Hash32]chunk.View) ([]Hash32, error) {
	var frontier []Hash32
	for h := range all {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b.meta.Target(h) {
			frontier = append(frontier, h)
		}
	}
	var order []Hash32
	for len(frontier) > 0 {
		slices.SortFunc(frontier, byHash)
		var next []Hash32
		for _, h := range frontier {
			if !b.meta.Target(h) {
				continue
			}
			p := all[h]
			if err := b.addContext(ctx, h, p, id); err != nil {
				return nil, err
			}
			order = append(order, h)
			for _, child := range p.Edges(h) {
				if all[child] != nil && b.meta.Target(child) {
					next = append(next, child)
				}
			}
		}
		frontier = next
	}
	return order, ctx.Err()
}

func (c *fetchCache) openPublish() chan struct{} { c.pubDone = make(chan struct{}); return c.pubDone }
func (c *fetchCache) endPublish(ch chan struct{}) {
	if ch != nil && c.pubDone == ch {
		close(ch)
		c.pubDone = nil
	}
}
func (db *DB) releasePublish(ch chan struct{}) {
	c := &db.fetch
	c.mu.Lock()
	c.endPublish(ch)
	c.mu.Unlock()
}
func (db *DB) markRecovery(ch chan struct{}) {
	c := &db.fetch
	c.mu.Lock()
	defer c.mu.Unlock()
	db.recovery.Store(true)
	c.flushing = nil
	c.epoch++
	c.endPublish(ch)
}
func (db *DB) beginPublish(ctx context.Context, candidate lookupReader, m *storage.Metadata, names map[string]Hash32) (chan struct{}, error) {
	if m.Flags()&1 == 0 {
		return nil, ctx.Err()
	}
	c := &db.fetch
	var held chan struct{}
	transferred := false
	defer func() {
		if held != nil && !transferred {
			db.releasePublish(held)
		}
	}()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		epoch := c.epoch
		if attempt == 2 {
			held = c.openPublish()
		}
		pending := matching(c.pending, m.Remote)
		c.mu.Unlock()
		if len(pending) > 0 {
			b := &received{overlay: candidate, chunks: map[Hash32]chunk.View{}, meta: storage.EditMeta(m)}
			if _, err := expand(ctx, b, m.Remote, pending); err != nil {
				return nil, err
			}
			if err := b.meta.VerifyHeads(contextReader{ctx, b}, names); err != nil {
				return nil, graphError(err)
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if held == nil {
			c.mu.Lock()
			if epoch == c.epoch {
				held = c.openPublish()
			}
			c.mu.Unlock()
		}
		if held != nil {
			transferred = true
			return held, nil
		}
	}
}

type pendingStage struct {
	gen, epoch uint64
	remote     Hash32
	b          *received
	waiting    map[Hash32]chunk.View
	tracker    *graph.Tracker
}

func buildPending(ctx context.Context, g *generation, id Hash32, epoch uint64, seed map[Hash32]chunk.View) (*pendingStage, error) {
	s := &pendingStage{gen: g.store.Generation, epoch: epoch, remote: id, b: newReceived(g.store), waiting: seed, tracker: graph.NewTracker()}
	order, err := expand(ctx, s.b, id, seed)
	if err != nil {
		return nil, err
	}
	for _, h := range order {
		delete(seed, h)
	}
	for h := range seed {
		_, exists, e := s.b.lookupLocal(ctx, h)
		if e != nil {
			return nil, e
		}
		if exists {
			delete(seed, h)
		}
	}
	if err = s.tracker.AddRoots(ctx, contextReader{ctx, s.b}, s.b.meta, heldHeads(g)); err != nil {
		return nil, graphError(err)
	}
	return s, nil
}
func (s *pendingStage) apply(ctx context.Context, h Hash32, p chunk.View) (Hash32, error) {
	queue := []Hash32{h}
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		v := p
		if key != h {
			v = s.waiting[key]
			if v == nil {
				continue
			}
			delete(s.waiting, key)
		}
		if _, err := trackChunk(ctx, s.b, s.tracker, key, v, s.remote); err != nil {
			return key, err
		}
		for _, child := range v.Edges(key) {
			if s.waiting[child] != nil && s.b.meta.Target(child) {
				queue = append(queue, child)
			}
		}
	}
	return h, nil
}

func (db *DB) admitPending(ctx context.Context, key fetchKey, p chunk.View) error {
	for {
		done, ch, err := db.tryAdmitPending(ctx, key, p)
		if done || err != nil {
			return err
		}
		if ch != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
func (db *DB) tryAdmitPending(ctx context.Context, key fetchKey, p chunk.View) (bool, <-chan struct{}, error) {
	c := &db.fetch
	if err := ctx.Err(); err != nil {
		return true, nil, err
	}
	if err := c.stageLock.lockContext(ctx); err != nil {
		return true, nil, err
	}
	defer c.stageLock.Unlock()
	if err := ctx.Err(); err != nil {
		return true, nil, err
	}
	c.mu.Lock()
	if db.closing.Load() || db.recovery.Load() || db.readOnly {
		c.mu.Unlock()
		return true, nil, nil
	}
	if ch := c.pubDone; ch != nil {
		c.mu.Unlock()
		return false, ch, nil
	}
	g := db.current.Load()
	if g == nil {
		c.mu.Unlock()
		return true, nil, nil
	}
	g.refs.Add(1)
	defer g.release()
	if c.quarantined[key] {
		c.mu.Unlock()
		return true, nil, ErrCorruptChunk
	}
	if c.pending[key] != nil {
		c.mu.Unlock()
		return true, nil, nil
	}
	epoch := c.epoch
	inTriage := c.triage[key] != nil
	check := inTriage || c.quarantinedEver[key]
	s := c.stage
	var seed map[Hash32]chunk.View
	eligible := g.store.Flags&1 != 0 && g.store.Meta.Remote == key.id
	if eligible && (s == nil || s.gen != g.store.Generation || s.epoch != epoch || s.remote != key.id) {
		s = nil
		seed = matching(c.pending, key.id)
	}
	c.mu.Unlock()
	outcome := admissionSkip
	var err error
	if eligible {
		if s == nil {
			s, err = buildPending(ctx, g, key.id, epoch, seed)
			if err != nil {
				return true, nil, err
			}
			c.stage = s
		}
		s.b.base = g.store
		defer func() { s.b.base = nil }()
		_, exists, e := s.b.lookupLocal(ctx, key.h)
		if e != nil {
			return true, nil, e
		}
		if !exists && s.b.meta.Target(key.h) {
			c.stage = nil
			outcome, err = assessAdmission(ctx, g, s, key, p, check)
		} else if !exists && !inTriage {
			c.mu.Lock()
			triage := matching(c.triage, key.id)
			c.mu.Unlock()
			if len(triage) > 0 {
				maps.Copy(triage, s.b.chunks)
				maps.Copy(triage, s.waiting)
				tmp := newReceived(g.store)
				_, err = expand(ctx, tmp, key.id, triage)
				if err == nil && tmp.meta.Target(key.h) {
					outcome = admissionTriage
				}
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil {
		return true, nil, ctx.Err()
	}
	if db.closing.Load() || db.recovery.Load() {
		return true, nil, err
	}
	if c.pubDone != nil || db.current.Load() != g || c.epoch != epoch {
		return false, c.pubDone, nil
	}
	if err != nil && outcome != admissionQuarantine {
		return true, nil, err
	}
	switch outcome {
	case admissionAccept:
		delete(c.triage, key)
		delete(c.quarantinedEver, key)
		if c.pending == nil {
			c.pending = map[fetchKey]chunk.View{}
		}
		c.pending[key] = p
		c.epoch++
		s.epoch = c.epoch
		c.stage = s
	case admissionQuarantine:
		c.quarantine(key)
		c.epoch++
	case admissionTriage:
		if !inTriage {
			if c.triage == nil {
				c.triage = map[fetchKey]chunk.View{}
			}
			c.triage[key] = p
			c.epoch++
		}
	}
	return true, nil, err
}
func (c *fetchCache) quarantine(k fetchKey) {
	delete(c.triage, k)
	delete(c.pending, k)
	if c.quarantined == nil {
		c.quarantined = map[fetchKey]bool{}
	}
	if c.quarantinedEver == nil {
		c.quarantinedEver = map[fetchKey]bool{}
	}
	c.quarantined[k] = true
	c.quarantinedEver[k] = true
}

type admission byte

const (
	admissionSkip admission = iota
	admissionAccept
	admissionTriage
	admissionQuarantine
)

func assessAdmission(ctx context.Context, g *generation, s *pendingStage, key fetchKey, p chunk.View, check bool) (admission, error) {
	var pre map[Hash32]chunk.View
	if check || len(s.waiting) > 0 {
		pre = maps.Clone(s.b.chunks)
	}
	failed, err := s.apply(ctx, key.h, p)
	if err == nil && !check {
		return admissionAccept, nil
	}
	if err != nil {
		if !corruptCandidate(err) {
			return admissionSkip, err
		}
		if failed == key.h {
			if check && len(pre) == 0 {
				return admissionQuarantine, err
			}
			return admissionSkip, err
		}
	} else {
		_, err = testBatch(ctx, g, s.b.chunks, nil)
		if err == nil {
			return admissionAccept, nil
		}
		if !corruptCandidate(err) {
			return admissionSkip, err
		}
	}
	if failed != key.h || len(s.b.chunks) > len(pre)+1 {
		alone := maps.Clone(pre)
		alone[key.h] = p
		_, e := testBatch(ctx, g, alone, nil)
		if e == nil {
			return admissionTriage, nil
		}
		if !corruptCandidate(e) {
			return admissionSkip, e
		}
	}
	_, prior := testBatch(ctx, g, pre, nil)
	if prior == nil {
		if check {
			return admissionQuarantine, err
		}
		return admissionSkip, err
	}
	if !corruptCandidate(prior) {
		return admissionSkip, prior
	}
	if g.store.Meta.Target(key.h) {
		_, e := testBatch(ctx, g, map[Hash32]chunk.View{key.h: p}, nil)
		if corruptCandidate(e) {
			return admissionQuarantine, e
		}
		if e != nil {
			return admissionSkip, e
		}
	}
	return admissionTriage, nil
}

func testBatch(ctx context.Context, g *generation, all map[Hash32]chunk.View, safe map[Hash32]chunk.View) (map[Hash32]chunk.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b := newReceived(g.store)
	if _, err := expand(ctx, b, g.store.Meta.Remote, all); err != nil {
		return nil, err
	}
	if len(b.chunks) > len(safe) {
		stage, err := b.stage()
		if err != nil {
			return nil, err
		}
		if _, err = verifyStage(ctx, stage, g.names, Hash32{}, true); err != nil {
			return nil, err
		}
	}
	return b.chunks, ctx.Err()
}
