package aether

import (
	"context"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

func writeHistoryHint(ctx context.Context, store *storage.Store, head Hash32, put func(context.Context, Hash32, []Hash32)) {
	ctx, cancel := context.WithTimeout(ctx, protocol.HintTimeout)
	defer cancel()
	seen := map[Hash32]bool{head: true}
	queue := []Hash32{head}
	var ancestors []Hash32
	for i := 0; i < len(queue) && len(ancestors) < protocol.MaxHintAncestors; i++ {
		if ctx.Err() != nil {
			return
		}
		h := queue[i]
		v, err := store.Lookup(h)
		if err == ErrChunkNotFound {
			continue
		}
		if err != nil || v.Kind() != chunk.Commit {
			return
		}
		if i != 0 {
			ancestors = append(ancestors, h)
		}
		for slot := range v.Len() {
			p := v.Parent(slot)
			e := chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(slot)}
			if !seen[p] && !store.Meta.Cut(e, p) {
				seen[p] = true
				queue = append(queue, p)
			}
		}
	}
	if len(ancestors) >= protocol.MinHintAncestors {
		put(ctx, head, ancestors)
	}
}
