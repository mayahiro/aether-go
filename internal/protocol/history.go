package protocol

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	MinHintAncestors = 3
	MaxHintAncestors = 1024
	HintTimeout      = 2 * time.Second
)

type HistoryHint struct {
	Get func(context.Context, Hash) ([]Hash, bool)
	Put func(context.Context, Hash, []Hash)
}

type hintKey struct{}
type hintSlot struct {
	id     Hash
	branch string
	hint   atomic.Pointer[HistoryHint]
}

func DiscoverHistory(ctx context.Context, id Hash, branch string) (context.Context, func() HistoryHint) {
	slot := &hintSlot{id: id, branch: branch}
	return context.WithValue(ctx, hintKey{}, slot), func() HistoryHint {
		if hint := slot.hint.Load(); hint != nil {
			return *hint
		}
		return HistoryHint{}
	}
}

func OfferHistory(ctx context.Context, id Hash, branch string, hint HistoryHint) {
	if slot, _ := ctx.Value(hintKey{}).(*hintSlot); slot != nil && slot.id == id && slot.branch == branch {
		slot.hint.Store(&hint)
	}
}

type hintChunkKey struct{}

func HintChunkContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, hintChunkKey{}, true), HintTimeout)
}

func IsHintChunk(ctx context.Context) bool {
	return ctx.Value(hintChunkKey{}) == true
}
