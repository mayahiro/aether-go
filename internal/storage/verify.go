package storage

import (
	"bytes"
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
func verify(s *Store, lazy bool) (map[string]Hash, error) {
	m := &Metadata{}
	names := map[string]Hash{}
	// Management trees always require their complete local structure.
	for _, root := range []Hash{s.MetaRoot, s.Refs} {
		if root != (Hash{}) {
			v := verifier{store: s, data: map[Hash]summary{}}
			if _, err := v.tree(root, -1); err != nil {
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
	if err != nil {
		return nil, err
	}
	if !valid || m.Flags() != s.Flags || (m.Remote != (Hash{})) != (m.missing > 0) {
		return nil, chunk.ErrCorrupt
	}
	for _, kind := range []byte{2, 3} {
		for k, val := range m.Entries(string([]byte{kind})) {
			owner := Hash([]byte(k[1:33]))
			raw, err := s.Borrow(owner)
			if err != nil {
				return nil, err
			}
			var role byte
			var slot uint16
			if kind == 2 {
				role = k[33]
				slot = binary.LittleEndian.Uint16([]byte(k[34:]))
				if _, err := s.Lookup(Hash([]byte(val))); err != ErrChunkNotFound {
					if err != nil {
						return nil, err
					}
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
	if err != nil {
		return nil, err
	}
	if !valid || (len(names) > 0 && names["main"] == (Hash{})) {
		return nil, chunk.ErrCorrupt
	}
	if lazy {
		check := func(h Hash) error {
			raw, err := s.Borrow(h)
			if err != nil {
				return err
			}
			if raw.Kind() != chunk.Commit {
				return chunk.ErrCorrupt
			}
			return nil
		}
		for _, h := range names {
			if err := check(h); err != nil {
				return nil, err
			}
		}
		for _, h := range m.Heads() {
			if err := check(h); err != nil {
				return nil, err
			}
		}
	} else if err := m.VerifyHeads(s, names); err != nil {
		return nil, err
	}
	s.Meta = m
	return names, nil
}

func (m *Metadata) VerifyHeads(r prolly.Reader, names map[string]Hash) error {
	cache := graph.NewCache()
	for _, h := range names {
		if err := cache.Verify(r, h, m.Skip); err != nil {
			return err
		}
	}
	for _, h := range m.Heads() {
		if err := cache.Verify(r, h, m.Skip); err != nil {
			return err
		}
	}
	return nil
}

type summary struct {
	min, max []byte
	count    uint64
	level    byte
}

type verifier struct {
	store *Store
	data  map[Hash]summary
}

func (v *verifier) tree(h Hash, level int) (summary, error) {
	var result summary
	if known, ok := v.data[h]; ok {
		if level >= 0 && level != int(known.level) {
			return result, chunk.ErrCorrupt
		}
		return known, nil
	}
	raw, err := v.store.Borrow(h)
	if err != nil {
		return result, err
	}
	if (raw.Kind() != chunk.Leaf && raw.Kind() != chunk.Internal) || (level >= 0 && int(raw.Level()) != level) {
		return result, chunk.ErrCorrupt
	}
	result = summary{raw.Key(0), raw.Key(raw.Len() - 1), raw.Count(), raw.Level()}
	var prev []byte
	for i := 0; i < raw.Len(); i++ {
		e := raw.Item(i)
		if raw.Level() > 0 {
			sub, err := v.tree(e.Hash, int(raw.Level())-1)
			if err != nil {
				return result, err
			}
			if sub.count != e.Count || !bytes.Equal(sub.max, e.Key) || (i > 0 && bytes.Compare(prev, sub.min) >= 0) {
				return result, chunk.ErrCorrupt
			}
			if i == 0 {
				result.min = sub.min
			}
			prev = sub.max
		} else if e.Hash != (Hash{}) {
			blob, err := v.store.Borrow(e.Hash)
			if err != nil {
				return result, err
			}
			if blob.Kind() != chunk.Blob {
				return result, chunk.ErrCorrupt
			}
		}
	}
	v.data[h] = result
	return result, nil
}
