package dst

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// Remote models atomic object creation and reference CAS for transport tests.
type Remote struct {
	mu         sync.Mutex
	Identity   chunk.Hash32
	Chunks     map[chunk.Hash32][]byte
	Refs       map[string]protocol.RefState
	Gets, Puts map[chunk.Hash32]int
	Before     func(string) error
	AfterCAS   func() error
	serial     int
}

func NewRemote() *Remote {
	return &Remote{Identity: chunk.Hash32{1}, Chunks: map[chunk.Hash32][]byte{}, Refs: map[string]protocol.RefState{}, Gets: map[chunk.Hash32]int{}, Puts: map[chunk.Hash32]int{}}
}
func (r *Remote) ID() chunk.Hash32 { return r.Identity }
func (r *Remote) before(ctx context.Context, op string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Before != nil {
		return r.Before(op)
	}
	return nil
}
func (r *Remote) HasChunk(ctx context.Context, h chunk.Hash32) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.Chunks[h]
	return ok, nil
}
func (r *Remote) MissingChunks(ctx context.Context, ids []chunk.Hash32) ([]chunk.Hash32, error) {
	if err := r.before(ctx, "missing"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []chunk.Hash32
	for _, h := range ids {
		if r.Chunks[h] == nil {
			out = append(out, h)
		}
	}
	return out, nil
}
func (r *Remote) GetChunk(ctx context.Context, h chunk.Hash32) ([]byte, error) {
	if err := r.before(ctx, "get"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Gets[h]++
	p, ok := r.Chunks[h]
	if !ok {
		return nil, protocol.ErrMissing
	}
	return bytes.Clone(p), nil
}
func (r *Remote) add(ctx context.Context, h chunk.Hash32, p []byte) (bool, error) {
	if err := r.before(ctx, "put"); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Puts[h]++
	if r.Chunks[h] != nil {
		return false, nil
	}
	r.Chunks[h] = bytes.Clone(p)
	return true, nil
}
func (r *Remote) PutChunk(ctx context.Context, h chunk.Hash32, p []byte) error {
	_, err := r.add(ctx, h, p)
	return err
}
func (r *Remote) GetRef(ctx context.Context, name string) (protocol.RefState, error) {
	if err := r.before(ctx, "ref"); err != nil {
		return protocol.RefState{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.Refs[name]
	if !ok {
		return cur, protocol.ErrBranch
	}
	return cur, nil
}
func (r *Remote) CompareAndSwapRef(ctx context.Context, name string, u protocol.RefUpdate) (protocol.RefState, error) {
	if err := r.before(ctx, "cas"); err != nil {
		return protocol.RefState{}, err
	}
	r.mu.Lock()
	cur := r.Refs[name]
	if cur.Version == u.Version && protocol.Equal(cur.Commit, u.NextCommit) {
		r.mu.Unlock()
		return cur, nil
	}
	if cur.ETag != u.ExpectedETag {
		r.mu.Unlock()
		return cur, &protocol.RefConflictError{Current: cur}
	}
	r.serial++
	cur = protocol.RefState{Commit: u.NextCommit, Version: u.Version, ETag: fmt.Sprintf("\"%x\"", r.serial)}
	r.Refs[name] = cur
	r.mu.Unlock()
	if r.AfterCAS != nil {
		if err := r.AfterCAS(); err != nil {
			return protocol.RefState{}, err
		}
	}
	return cur, nil
}

// Sink adapts the remote to the handler's durable store contract.
type Sink struct{ *Remote }

func (s Sink) PutChunk(ctx context.Context, h chunk.Hash32, p []byte) (bool, error) {
	return s.add(ctx, h, p)
}
