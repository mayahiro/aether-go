package aether

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

func remoteCommitChain(n int) (*dst.Remote, []Hash32) {
	r := dst.NewRemote()
	var history, parent []Hash32
	for i := range n {
		v := chunk.EncodeCommit(Hash32{}, int64(i), parent)
		h := Hash32(blake3.Sum256(v))
		r.Chunks[h] = v
		history = append(history, h)
		parent = []Hash32{h}
	}
	slices.Reverse(history)
	return r, history
}

func TestHistoryHintCallLimit(t *testing.T) {
	const stride = protocol.MaxHintAncestors + hintTriggerDepth
	r, chain := remoteCommitChain((maxHintCalls + 1) * stride)
	db := openNamed(t, dst.New(1), "reader")
	calls := 0
	hint := protocol.HistoryHint{Get: func(ctx context.Context, h Hash32) ([]Hash32, bool) {
		i := slices.Index(chain, h)
		if i != calls*stride {
			t.Errorf("hint %d key at depth %d", calls, i)
			return nil, false
		}
		calls++
		return chain[i+1 : i+1+protocol.MaxHintAncestors], true
	}}
	b := newReceived(db.current.Load().store)
	requireOK(t, b.download(t.Context(), r, chain[0], restoreGraph, 4, hint))
	if calls != maxHintCalls || len(b.chunks) != len(chain) {
		t.Fatal(calls, len(b.chunks))
	}
	for _, h := range chain {
		if r.Gets[h] != 1 {
			t.Fatal("duplicate or missing GET", h, r.Gets[h])
		}
	}
}

func TestHistorySpeculationRetriesReachableErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		final error
	}{
		{"recovered", nil}, {"missing", ErrRemoteChunkMissing}, {"corrupt", ErrCorruptChunk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			remote, chain := remoteCommitChain(10)
			started := make(chan struct{})
			var normal atomic.Int64
			r := gatedReadRemote{remote, func(ctx context.Context, h Hash32) error {
				switch h {
				case chain[4]:
					select {
					case <-started:
					case <-ctx.Done():
						return ctx.Err()
					}
				case chain[5]:
					if protocol.IsHintChunk(ctx) {
						close(started)
						return ErrCorruptChunk
					}
					normal.Add(1)
					return tc.final
				}
				return nil
			}}
			hint := protocol.HistoryHint{Get: func(context.Context, Hash32) ([]Hash32, bool) { return chain[5:6], true }}
			db := openNamed(t, dst.New(1), "reader")
			b := newReceived(db.current.Load().store)
			err := b.download(ctx, r, chain[0], fetchGraph, 2, hint)
			if !errors.Is(err, tc.final) || normal.Load() != 1 {
				t.Fatal("regular GET after speculative failure", normal.Load(), err)
			}
		})
	}
}

func TestHistorySpeculationJoinedAtGraphEnd(t *testing.T) {
	remote, chain := remoteCommitChain(8)
	unreachable := Hash32{137}
	remote.Chunks[unreachable] = []byte("unused")
	started, stopped := make(chan struct{}), make(chan error, 1)
	r := gatedReadRemote{remote, func(ctx context.Context, h Hash32) error {
		switch h {
		case chain[4]:
			select {
			case <-started:
			case <-ctx.Done():
				return ctx.Err()
			}
		case unreachable:
			close(started)
			<-ctx.Done()
			stopped <- ctx.Err()
			return ctx.Err()
		}
		return nil
	}}
	hint := protocol.HistoryHint{Get: func(context.Context, Hash32) ([]Hash32, bool) { return []Hash32{unreachable}, true }}
	db := openNamed(t, dst.New(1), "reader")
	b := newReceived(db.current.Load().store)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requireOK(t, b.download(ctx, r, chain[0], fetchGraph, 2, hint))
	select {
	case err := <-stopped:
		wantErr(t, err, context.Canceled)
	default:
		t.Fatal("unreachable GET survived download")
	}
}

func TestSlowReachableSpeculation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		remote, chain := remoteCommitChain(10)
		started := make(chan struct{})
		var speculative atomic.Int64
		r := gatedReadRemote{remote, func(ctx context.Context, h Hash32) error {
			switch h {
			case chain[4]:
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
			case chain[5]:
				if protocol.IsHintChunk(ctx) {
					speculative.Add(1)
					close(started)
					select {
					case <-time.After(3 * time.Second):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
			return nil
		}}
		hint := protocol.HistoryHint{Get: func(context.Context, Hash32) ([]Hash32, bool) { return chain[5:6], true }}
		db := openNamed(t, dst.New(1), "reader")
		b := newReceived(db.current.Load().store)
		requireOK(t, b.download(t.Context(), r, chain[0], fetchGraph, 2, hint))
		if speculative.Load() != 1 || remote.Gets[chain[5]] != 1 || len(b.chunks) != len(chain) {
			t.Fatal(speculative.Load(), remote.Gets[chain[5]], len(b.chunks))
		}
	})
}

func TestBlockedHistoryHintJoinedAtGraphEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := openNamed(t, dst.New(1), "writer")
		var chain []Hash32
		for i := range 8 {
			chain = append(chain, mustPut(t, db, "main", "key", []byte{byte(i)}))
		}
		remote := dst.NewRemote()
		_, err := db.Push(t.Context(), remote, "main", SyncOptions{})
		requireOK(t, err)
		started := make(chan struct{})
		stopped := make(chan error, 1)
		hint := protocol.HistoryHint{Get: func(ctx context.Context, _ Hash32) ([]Hash32, bool) {
			close(started)
			<-ctx.Done()
			stopped <- ctx.Err()
			return nil, false
		}}
		oldest := chain[0]
		root := chunk.View(remote.Chunks[oldest]).Root()
		r := gatedReadRemote{remote, func(ctx context.Context, h Hash32) error {
			if h == oldest || h == root {
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}}
		reader := openNamed(t, dst.New(2), "reader")
		b := newReceived(reader.current.Load().store)
		begin := time.Now()
		requireOK(t, b.download(t.Context(), r, chain[len(chain)-1], fetchGraph, 2, hint))
		if elapsed := time.Since(begin); elapsed != 0 || b.chunks[oldest] == nil || b.chunks[root] == nil {
			t.Fatal("regular graph waited for hint", elapsed)
		}
		select {
		case err := <-stopped:
			wantErr(t, err, context.Canceled)
		default:
			t.Fatal("hint worker survived download")
		}
	})
}

func TestLateHistoryHintPage(t *testing.T) {
	const tail = protocol.MaxHintAncestors
	for _, lag := range []int{1, hintTriggerDepth + 2} {
		remote, chain := remoteCommitChain(tail + 10)
		passed, continued := make(chan struct{}), make(chan struct{})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		r := gatedReadRemote{remote, func(ctx context.Context, h Hash32) error {
			if h == chain[tail+lag] {
				close(passed)
			}
			if h == chain[tail+6] {
				select {
				case <-continued:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}}
		var keys []Hash32
		hint := protocol.HistoryHint{Get: func(ctx context.Context, h Hash32) ([]Hash32, bool) {
			keys = append(keys, h)
			if len(keys) == 1 {
				select {
				case <-passed:
				case <-ctx.Done():
					return nil, false
				}
				return chain[1 : tail+1], true
			}
			close(continued)
			return nil, false
		}}
		db := openNamed(t, dst.New(1), "reader")
		b := newReceived(db.current.Load().store)
		err := b.download(ctx, r, chain[0], restoreGraph, 2, hint)
		cancel()
		requireOK(t, err)
		if !slices.Equal(keys, []Hash32{chain[0], chain[tail+hintTriggerDepth]}) {
			t.Fatal("late page continuation", lag, keys)
		}
	}
}
