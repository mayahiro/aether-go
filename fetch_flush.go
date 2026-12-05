package aether

import (
	"context"
	"errors"
	"maps"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type flushOutcome struct {
	corruptErr, abortErr error
	progressed           bool
}

func (db *DB) flushLocked(ctx context.Context, g *generation) error {
	out := db.flushOnce(ctx, g)
	return errors.Join(out.corruptErr, baseCause(out.abortErr))
}
func (db *DB) flushOnce(ctx context.Context, g *generation) (out flushOutcome) {
	c := &db.fetch
	c.mu.Lock()
	if len(c.pending)+len(c.triage) == 0 {
		c.mu.Unlock()
		return out
	}
	pending, triage := c.pending, c.triage
	c.pending = nil
	c.triage = nil
	c.flushing = pending
	ch := c.openPublish()
	c.epoch++
	c.mu.Unlock()
	handled, published := false, false
	defer func() {
		if published || db.recovery.Load() {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if !handled {
			c.pending = pending
			c.triage = triage
		}
		c.flushing = nil
		c.endPublish(ch)
		c.epoch++
	}()
	var order []Hash32
	var all map[Hash32]chunk.View
	var err error
	b := newReceived(g.store)
	if g.store.Flags&1 != 0 {
		id := g.store.Meta.Remote
		all = matching(pending, id)
		maps.Copy(all, matching(triage, id))
		order, err = expand(ctx, b, id, all)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return flushOutcome{abortErr: err}
	}
	if len(order) == 0 {
		handled = true
		return flushOutcome{progressed: true}
	}
	stage, err := b.stage()
	if err != nil {
		return flushOutcome{abortErr: err}
	}
	err = db.persistMode(ctx, g, stage, g.store.Refs, g.names, DurabilityFull, Hash32{}, ch, &published)
	if err == nil {
		return flushOutcome{progressed: true}
	}
	if db.recovery.Load() || !corruptCandidate(err) {
		return flushOutcome{abortErr: err}
	}
	safe, bad, undecided, abort := triageBatch(ctx, g, order, all)
	id := g.store.Meta.Remote
	c.mu.Lock()
	for h := range bad {
		c.quarantine(fetchKey{id, h})
	}
	c.pending = keyed(id, safe)
	c.triage = keyed(id, undecided)
	c.flushing = nil
	out.progressed = len(safe)+len(undecided) < len(pending)+len(triage) || len(undecided) < len(triage)
	handled = true
	c.mu.Unlock()
	out.corruptErr = err
	out.abortErr = abort
	return out
}
func keyed(id Hash32, m map[Hash32]chunk.View) map[fetchKey]chunk.View {
	out := make(map[fetchKey]chunk.View, len(m))
	for h, p := range m {
		out[fetchKey{id, h}] = p
	}
	return out
}
func triageBatch(ctx context.Context, g *generation, order []Hash32, all map[Hash32]chunk.View) (safe, bad, undecided map[Hash32]chunk.View, abort error) {
	safe = map[Hash32]chunk.View{}
	bad = map[Hash32]chunk.View{}
	undecided = map[Hash32]chunk.View{}
	for _, h := range order {
		undecided[h] = all[h]
	}
	var deferred []Hash32
	var selectGroup func([]Hash32, bool) error
	selectGroup = func(group []Hash32, knownBad bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !knownBad {
			trial := maps.Clone(safe)
			for _, h := range group {
				trial[h] = all[h]
			}
			reached, err := testBatch(ctx, g, trial, safe)
			if err == nil {
				for _, h := range group {
					if reached[h] == nil {
						deferred = append(deferred, h)
					} else {
						safe[h] = all[h]
						delete(undecided, h)
					}
				}
				return nil
			}
			if !corruptCandidate(err) {
				return err
			}
		}
		if len(group) == 1 {
			if err := ctx.Err(); err != nil {
				return err
			}
			h := group[0]
			bad[h] = all[h]
			delete(undecided, h)
			return nil
		}
		mid := len(group) / 2
		if err := selectGroup(group[:mid], false); err != nil {
			return err
		}
		return selectGroup(group[mid:], false)
	}
	knownBad := true
	for len(order) > 0 {
		previous := len(safe)
		deferred = nil
		if abort = selectGroup(order, knownBad); abort != nil {
			return
		}
		if len(deferred) == 0 || len(safe) == previous {
			break
		}
		trial := maps.Clone(safe)
		for _, h := range deferred {
			trial[h] = all[h]
		}
		expanded, err := expand(ctx, newReceived(g.store), g.store.Meta.Remote, trial)
		if err != nil {
			abort = err
			return
		}
		order = nil
		for _, h := range expanded {
			if undecided[h] != nil {
				order = append(order, h)
			}
		}
		if len(order) > 0 {
			queued := make(map[Hash32]bool, len(order))
			for _, h := range order {
				queued[h] = true
			}
			for _, h := range deferred {
				if !queued[h] {
					order = append(order, h)
				}
			}
		}
		knownBad = false
	}
	clear(undecided)
	return
}
