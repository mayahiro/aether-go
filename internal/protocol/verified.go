package protocol

import (
	"context"
	"sync/atomic"
)

type ChunkStore struct{ identity byte }

type receiptKey struct{}
type PutReceipt struct {
	hash  Hash
	store atomic.Pointer[ChunkStore]
}

func (r *PutReceipt) Context(ctx context.Context, h Hash) context.Context {
	r.hash = h
	return context.WithValue(ctx, receiptKey{}, r)
}

func ConfirmPut(ctx context.Context, h Hash, store *ChunkStore) {
	if r, _ := ctx.Value(receiptKey{}).(*PutReceipt); r != nil && r.hash == h {
		r.store.Store(store)
	}
}

type VerifiedCAS struct {
	RemoteID                   Hash
	Branch, ExpectedETag       string
	HasExpectedCommit          bool
	ExpectedCommit, NextCommit Hash
	Version                    string
	VerifyOnly                 []Hash
	Store                      *ChunkStore
}

func (v *VerifiedCAS) Accept(r *PutReceipt) bool {
	store := r.store.Load()
	if store == nil || v.Store != nil && store != v.Store {
		return false
	}
	v.Store = store
	return true
}

type proofKey struct{}

type scopedProof struct {
	ctx   context.Context
	proof *VerifiedCAS
}

func WithVerifiedCAS(ctx context.Context, v *VerifiedCAS) context.Context {
	return context.WithValue(ctx, proofKey{}, scopedProof{ctx, v})
}

func MatchVerifiedCAS(ctx context.Context, store *ChunkStore, id Hash, branch string, cur RefState, u RefUpdate) (*VerifiedCAS, bool) {
	scope, _ := ctx.Value(proofKey{}).(scopedProof)
	v := scope.proof
	if v == nil || scope.ctx.Err() != nil || v.Store != nil && v.Store != store || v.RemoteID != id || v.Branch != branch ||
		v.ExpectedETag != cur.ETag || v.ExpectedETag != u.ExpectedETag || v.Version != u.Version ||
		u.NextCommit == nil || v.NextCommit == (Hash{}) || v.NextCommit != *u.NextCommit ||
		v.HasExpectedCommit != (cur.Commit != nil) || cur.Commit != nil && v.ExpectedCommit != *cur.Commit {
		return nil, false
	}
	return v, true
}
