package protocol

import (
	"context"
	"encoding/binary"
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

func HintChunkContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, hintChunkKey{}, true)
}

func IsHintChunk(ctx context.Context) bool {
	return ctx.Value(hintChunkKey{}) == true
}

const HintHeaderBytes = 38

func HintKey(head Hash) string {
	h := Hex(head)
	return "hints/" + h[:2] + "/" + h
}

func EncodeHint(head Hash, ancestors []Hash) []byte {
	if len(ancestors) < MinHintAncestors || len(ancestors) > MaxHintAncestors {
		return nil
	}
	p := make([]byte, HintHeaderBytes, HintHeaderBytes+32*len(ancestors))
	copy(p, "AHN1")
	copy(p[4:], head[:])
	binary.BigEndian.PutUint16(p[36:], uint16(len(ancestors)))
	for _, h := range ancestors {
		p = append(p, h[:]...)
	}
	return p
}

func DecodeHint(p []byte, head Hash) ([]Hash, bool) {
	if len(p) < HintHeaderBytes || string(p[:4]) != "AHN1" || Hash(p[4:36]) != head {
		return nil, false
	}
	n := int(binary.BigEndian.Uint16(p[36:]))
	if n == 0 || n > MaxHintAncestors || len(p) != HintHeaderBytes+32*n {
		return nil, false
	}
	seen := map[Hash]bool{head: true, {}: true}
	out := make([]Hash, 0, n)
	for i := range n {
		h := Hash(p[HintHeaderBytes+32*i:])
		if seen[h] {
			return nil, false
		}
		seen[h] = true
		out = append(out, h)
	}
	return out, true
}
