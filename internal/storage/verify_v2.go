package storage

import (
	"encoding/binary"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/prolly"
)

func (m *Metadata) Skip(e chunk.Edge, h Hash) bool { return m.Missing(e, h) || m.Cut(e, h) }
func (m *Metadata) Heads() []Hash {
	var heads []Hash
	for k := range m.Entries("\x04") {
		heads = append(heads, Hash([]byte(k[len(k)-64:])), Hash([]byte(k[len(k)-32:])))
	}
	for _, v := range m.Entries("\x05") {
		h := Hash([]byte(v))
		if h != (Hash{}) {
			heads = append(heads, h)
		}
	}
	return heads
}
func verifyV2(s *Store) (map[string]Hash, error) {
	m := &Metadata{}
	names := map[string]Hash{}
	// Management trees always require their complete local structure.
	for _, root := range []Hash{s.MetaRoot, s.Refs} {
		if root != (Hash{}) {
			v := verifier{store: s, data: map[Hash]summary{}}
			if _, err := v.tree(root, false, -1); err != nil {
				return nil, err
			}
		}
	}
	valid := true
	err := prolly.Scan(s, s.MetaRoot, nil, nil, func(k, v []byte) bool {
		valid = validEntry(string(k), string(v))
		if valid {
			m.set(string(k), string(v), true)
		}
		return valid
	})
	if err != nil || !valid || m.Flags() != s.Flags || (m.Remote != (Hash{})) != (m.missing > 0) {
		return nil, chunk.ErrCorrupt
	}
	for _, kind := range []byte{2, 3} {
		for k, val := range m.Entries(string([]byte{kind})) {
			owner := Hash([]byte(k[1:33]))
			raw, err := s.Borrow(owner)
			if err != nil {
				return nil, chunk.ErrCorrupt
			}
			var role byte
			var slot uint16
			if kind == 2 {
				role = k[33]
				slot = binary.LittleEndian.Uint16([]byte(k[34:]))
				if _, err := s.Lookup(Hash([]byte(val))); err != ErrChunkNotFound {
					return nil, chunk.ErrCorrupt
				}
			} else {
				role = chunk.ParentRole
				slot = binary.LittleEndian.Uint16([]byte(k[33:]))
			}
			matched := false
			for e, h := range raw.Edges(owner) {
				if e.Role == role && e.Slot == slot && string(h[:]) == val {
					matched = true
					if kind == 2 && m.Cut(e, h) {
						return nil, chunk.ErrCorrupt
					}
					break
				}
			}
			if !matched {
				return nil, chunk.ErrCorrupt
			}
		}
	}
	err = prolly.Scan(s, s.Refs, nil, nil, func(k, v []byte) bool {
		valid = chunk.ValidName(k) && len(v) == 32
		if valid {
			names[string(k)] = Hash(v)
		}
		return valid
	})
	if err != nil || !valid || (len(names) > 0 && names["main"] == (Hash{})) {
		return nil, chunk.ErrCorrupt
	}
	cache := graph.NewCache()
	for _, h := range names {
		if err = cache.Verify(s, h, m.Skip); err != nil {
			return nil, err
		}
	}
	for _, h := range m.Heads() {
		if err = cache.Verify(s, h, m.Skip); err != nil {
			return nil, err
		}
	}
	s.Meta = m
	return names, nil
}
