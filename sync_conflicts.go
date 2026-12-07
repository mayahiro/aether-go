package aether

import (
	"context"
	"errors"
	"iter"
	"slices"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/storage"
)

func branchConflicts(meta *storage.Metadata, branch string) iter.Seq[ConflictHeads] {
	return func(yield func(ConflictHeads) bool) {
		for k := range meta.Entries("\x04") {
			end := len(k) - 64
			if k[35:end] == branch {
				c := ConflictHeads{Hash32([]byte(k[1:33])), branch, Hash32([]byte(k[end:])), Hash32([]byte(k[end+32:]))}
				if !yield(c) {
					return
				}
			}
		}
	}
}

func pruneResolvedConflicts(ctx context.Context, stage *storage.Stage, branch string, head Hash32) error {
	if head == (Hash32{}) {
		return ctx.Err()
	}
	candidates := slices.Collect(branchConflicts(&stage.Meta.Metadata, branch))
	if len(candidates) == 0 {
		return ctx.Err()
	}
	targets := make(map[Hash32]bool)
	for _, c := range candidates {
		targets[c.LocalHead], targets[c.RemoteHead] = false, false
	}
	remaining := len(targets)
	seen := make(map[Hash32]bool)
	stack := []Hash32{head}
	for len(stack) > 0 && remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		h := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[h] {
			continue
		}
		seen[h] = true
		v, err := stage.Lookup(h)
		if errors.Is(err, ErrChunkNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if v.Kind() != chunk.Commit {
			continue
		}
		if _, want := targets[h]; want {
			targets[h] = true
			remaining--
		}
		for i := range v.Len() {
			p := v.Parent(i)
			if !stage.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
				stack = append(stack, p)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, c := range candidates {
		if targets[c.LocalHead] && targets[c.RemoteHead] {
			stage.Meta.Delete(c.key())
		}
	}
	return nil
}

func (s syncRun) pruneConflictsIfNeeded(ctx context.Context, g *generation, head Hash32, bind bool) error {
	stage := &storage.Stage{Base: g.store, Meta: storage.EditMeta(g.store.Meta)}
	if err := pruneResolvedConflicts(ctx, stage, s.branch, head); err != nil {
		return err
	}
	if !stage.Meta.Changed() && !bind {
		return nil
	}
	if err := s.db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer s.db.writer.Unlock()
	if err := s.current(g); err != nil {
		return err
	}
	if bind {
		s.db.bind(s.r)
	}
	if !stage.Meta.Changed() {
		return nil
	}
	return baseCause(s.db.persistMode(ctx, g, stage, g.store.Refs, g.names, DurabilityFull, Hash32{}, nil, nil))
}
