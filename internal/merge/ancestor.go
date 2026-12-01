// Package merge finds merge bases in commit graphs.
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
		cut       uint8
		dominated bool
		inPast    bool
	}
	nodes := make(map[chunk.Hash32]*visit)
	cutOwners := 0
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
						if n.cut == 0 {
							cutOwners++
						}
						n.cut |= 1 << j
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
	for _, n := range nodes {
		if n.sides == 3 {
			for j := range n.raw.Len() {
				if n.cut&(1<<j) == 0 {
					nodes[n.raw.Parent(j)].dominated = true
				}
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
		if cutOwners > 0 {
			return best, chunk.ErrHistoryBoundary
		}
		return best, ErrNoCommonAncestor
	}
	// Hidden paths can only add ancestors of best if every cut starts in its known past.
	stack := []chunk.Hash32{best}
	for cutOwners > 0 && len(stack) > 0 {
		last := len(stack) - 1
		n := nodes[stack[last]]
		stack = stack[:last]
		if n.inPast {
			continue
		}
		n.inPast = true
		if n.cut != 0 {
			cutOwners--
		}
		for i := range n.raw.Len() {
			if n.cut&(1<<i) == 0 {
				stack = append(stack, n.raw.Parent(i))
			}
		}
	}
	if cutOwners > 0 {
		return chunk.Hash32{}, chunk.ErrHistoryBoundary
	}
	return best, nil
}
