package graph

import (
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

type graphReader map[Hash]chunk.View

func (r graphReader) Borrow(h Hash) (chunk.View, error) {
	if v := r[h]; v != nil {
		return v, nil
	}
	return nil, chunk.ErrCorrupt
}

func TestCommitTraversal(t *testing.T) {
	a, b, c, d := Hash{1}, Hash{2}, Hash{3}, Hash{4}
	node := func(parents ...Hash) chunk.View { return chunk.EncodeCommit(Hash{}, 1, parents) }
	for _, tc := range []struct {
		name  string
		graph graphReader
		want  error
	}{
		{"self", graphReader{a: node(a)}, chunk.ErrCorrupt},
		{"cycle", graphReader{a: node(b), b: node(a)}, chunk.ErrCorrupt},
		{"diamond", graphReader{a: node(b, c), b: node(d), c: node(d), d: node()}, nil},
		{"duplicate", graphReader{a: node(b, b), b: node()}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := NewCache().Verify(tc.graph, a, nil); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}

func TestMergeBaseSchemaWithDeferredBlob(t *testing.T) {
	r := graphReader{}
	base, left, middle, right, tip := Hash{1}, Hash{2}, Hash{3}, Hash{4}, Hash{5}
	blob, leaf := Hash{6}, Hash{7}
	schema := func(version byte) Hash {
		h := Hash{8, version}
		v, err := chunk.EncodeSchema(record.Schema{Version: uint32(version)})
		if err != nil {
			t.Fatal(err)
		}
		r[h] = v
		return h
	}
	s1, s2, s3 := schema(1), schema(2), schema(3)
	r[base] = chunk.EncodeCommitRoots(Hash{}, Hash{}, s1, 0, nil)
	r[left] = chunk.EncodeCommitRoots(leaf, Hash{}, s2, 1, []Hash{base})
	r[middle] = chunk.EncodeCommitRoots(Hash{}, Hash{}, s2, 2, []Hash{base})
	r[right] = chunk.EncodeCommitRoots(Hash{}, Hash{}, s3, 3, []Hash{middle})
	r[tip] = chunk.EncodeCommitRoots(Hash{}, Hash{}, s3, 4, []Hash{left, right})
	r[leaf] = chunk.EncodeTree(0, []chunk.Item{{Key: []byte("blob"), Hash: blob}})
	skip := func(e chunk.Edge, h Hash) bool { return e.Owner == leaf && e.Role == chunk.BlobRole && h == blob }
	cache := NewCache()
	if err := cache.Verify(r, left, skip); err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.commits[left]; ok {
		t.Fatal("cached incomplete data")
	}
	if err := cache.Verify(r, tip, skip); !errors.Is(err, chunk.ErrCorrupt) {
		t.Fatal("deferred blob", err)
	}
	r[blob] = chunk.EncodeBlob(make([]byte, 2049))
	if err := cache.Verify(r, tip, nil); !errors.Is(err, chunk.ErrCorrupt) {
		t.Fatal("complete data", err)
	}
}
