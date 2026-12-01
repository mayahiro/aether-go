// Package merge finds merge bases in version-one commit graphs.
package merge

import (
	"bytes"
	"errors"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
)

// ErrNoCommonAncestor indicates disjoint commit histories.
var ErrNoCommonAncestor = errors.New("aether: no common ancestor")

// Base selects a maximal common ancestor, breaking ties by timestamp then address.
func Base(r prolly.Reader, a, b chunk.Hash32) (chunk.Hash32, error) {
	type visit struct {
		raw       chunk.View
		sides     uint8
		dominated bool
	}
	nodes := make(map[chunk.Hash32]*visit)
	var boundary error
	for i, head := range [...]chunk.Hash32{a, b} {
		side := uint8(1 << i)
		stack := []chunk.Hash32{head}
		for len(stack) > 0 {
			last := len(stack) - 1
			h := stack[last]
			stack = stack[:last]
			n := nodes[h]
			if n == nil {
				c, err := r.Borrow(h)
				if err != nil {
					return chunk.Hash32{}, err
				}
				if c.Kind() != chunk.Commit {
					return chunk.Hash32{}, chunk.ErrCorrupt
				}
				n = &visit{raw: c}
				nodes[h] = n
			}
			if n.sides&side != 0 {
				continue
			}
			n.sides |= side
			for j := range n.raw.Len() {
				parent := n.raw.Parent(j)
				if pr, ok := r.(interface {
					Parent(chunk.Hash32, chunk.View, int) (chunk.Hash32, error)
				}); ok {
					var err error
					parent, err = pr.Parent(h, n.raw, j)
					if errors.Is(err, chunk.ErrHistoryBoundary) {
						boundary = err
						continue
					}
					if err != nil {
						return chunk.Hash32{}, err
					}
				}
				stack = append(stack, parent)
			}
		}
	}
	for _, h := range [...]chunk.Hash32{b, a} {
		if nodes[h].sides == 3 {
			return h, nil
		}
	}
	if boundary != nil {
		return chunk.Hash32{}, boundary
	}
	for _, n := range nodes {
		if n.sides == 3 {
			for j := range n.raw.Len() {
				nodes[n.raw.Parent(j)].dominated = true
			}
		}
	}
	var best chunk.Hash32
	var stamp int64
	for h, n := range nodes {
		if n.sides != 3 || n.dominated {
			continue
		}
		t := n.raw.TimestampNS()
		if best == (chunk.Hash32{}) || t > stamp || (t == stamp && bytes.Compare(h[:], best[:]) < 0) {
			best, stamp = h, t
		}
	}
	if best == (chunk.Hash32{}) {
		return best, ErrNoCommonAncestor
	}
	return best, nil
}
