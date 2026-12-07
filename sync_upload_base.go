package aether

import (
	"context"
	"errors"
	"slices"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/storage"
)

const maxUploadBoundaries = 16

type uploadBase struct {
	known map[Hash32]bool
	roots []Hash32
}

func (b *uploadBase) addRoots(commit chunk.View) {
	for _, root := range [2]Hash32{commit.Root(), commit.TableRoot()} {
		if root != (Hash32{}) && !slices.Contains(b.roots, root) {
			b.roots = append(b.roots, root)
		}
	}
}

func singleParentPath(ctx context.Context, store *storage.Store, tip, head Hash32) (bool, error) {
	seen := make(map[Hash32]bool)
	for tip != head {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if seen[tip] {
			return false, nil
		}
		seen[tip] = true
		v, err := store.Lookup(tip)
		if errors.Is(err, ErrChunkNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if v.Kind() != chunk.Commit || v.Len() != 1 || store.Meta.Skip(chunk.Edge{Owner: tip, Role: chunk.ParentRole}, v.Parent(0)) {
			return false, nil
		}
		tip = v.Parent(0)
	}
	return true, nil
}

func (b *uploadBase) prepare(ctx context.Context, store *storage.Store, head, tip Hash32) error {
	b.known[head] = true
	v, err := store.Lookup(head)
	if errors.Is(err, ErrChunkNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if v.Kind() != chunk.Commit {
		return ErrCorruptChunk
	}
	b.addRoots(v)
	parents := b.recordCommit(store, nil, head, v)
	if linear, err := singleParentPath(ctx, store, tip, head); linear || err != nil {
		return err
	}

	visited := map[Hash32]bool{head: true}
	for len(parents) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		h := parents[len(parents)-1]
		parents = parents[:len(parents)-1]
		if visited[h] {
			continue
		}
		visited[h] = true
		v, err := store.Lookup(h)
		if errors.Is(err, ErrChunkNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if v.Kind() != chunk.Commit {
			return ErrCorruptChunk
		}
		parents = b.recordCommit(store, parents, h, v)
	}

	return b.collectBoundaryRoots(ctx, store, head, tip)
}

func (b *uploadBase) recordCommit(store *storage.Store, parents []Hash32, h Hash32, v chunk.View) []Hash32 {
	for e, child := range v.Edges(h) {
		b.known[child] = true
		if e.Role == chunk.ParentRole && !store.Meta.Skip(e, child) {
			parents = append(parents, child)
		}
	}
	return parents
}

func (b *uploadBase) collectBoundaryRoots(ctx context.Context, store *storage.Store, head, tip Hash32) error {
	visited := map[Hash32]bool{head: true}
	stack := []Hash32{tip}
	for boundaries := 0; len(stack) > 0 && boundaries < maxUploadBoundaries; {
		if err := ctx.Err(); err != nil {
			return err
		}
		h := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if visited[h] {
			continue
		}
		visited[h] = true
		v, err := store.Lookup(h)
		if errors.Is(err, ErrChunkNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if v.Kind() != chunk.Commit {
			continue
		}
		if b.known[h] {
			b.addRoots(v)
			boundaries++
			continue
		}
		for i := range v.Len() {
			p := v.Parent(i)
			if !store.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
				stack = append(stack, p)
			}
		}
	}
	return ctx.Err()
}
