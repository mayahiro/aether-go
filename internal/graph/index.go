package graph

import (
	"encoding/binary"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/record"
)

type indexDefinitions struct {
	byID    map[index.ID]index.Definition
	pending bool
}

func (v verifier) taggedRange(root Hash, tag byte, visit func(chunk.Item) error) (bool, error) {
	complete := true
	var scan func(Hash, int) error
	scan = func(h Hash, level int) error {
		node, err := v.r.Borrow(h)
		if err != nil {
			return err
		}
		if node.Kind() != chunk.Leaf && node.Kind() != chunk.Internal || level >= 0 && int(node.Level()) != level {
			return chunk.ErrCorrupt
		}
		for i := node.LowerBound([]byte{tag}); i < node.Len(); i++ {
			e := node.Item(i)
			if node.Kind() == chunk.Internal {
				edge := chunk.Edge{Owner: h, Role: chunk.ChildRole, Slot: uint16(i)}
				if v.skips(edge, e.Hash) {
					complete = false
				} else if err := scan(e.Hash, int(node.Level())-1); err != nil {
					return err
				}
			} else if e.Key[0] == tag {
				if err := visit(e); err != nil {
					return err
				}
			}
			if e.Key[0] > tag {
				break
			}
		}
		return nil
	}
	err := scan(root, -1)
	return complete, err
}
func (v verifier) definitions(root Hash, s *record.Schema) (indexDefinitions, Hash, error) {
	var defs indexDefinitions
	var canonical []byte
	complete, err := v.taggedRange(root, 3, func(e chunk.Item) error {
		if e.Hash != (Hash{}) {
			return chunk.ErrCorrupt
		}
		d, err := index.ParseDefinition(s, e.Key, e.Val)
		if err != nil {
			return err
		}
		if defs.byID == nil {
			defs.byID = make(map[index.ID]index.Definition)
		}
		defs.byID[index.IDOf(d)] = d
		canonical = append(canonical, e.Key...)
		canonical = append(canonical, e.Val...)
		return nil
	})
	defs.pending = !complete
	if err != nil || len(canonical) == 0 {
		return defs, Hash{}, err
	}
	return defs, blake3.Sum256(canonical), nil
}
func (defs indexDefinitions) leaf(s *record.Schema, e chunk.Item) (*record.TableSchema, error) {
	k := e.Key
	if err := index.CheckStorage(k, e.Hash != (Hash{})); err != nil {
		return nil, err
	}
	id := binary.BigEndian.Uint32(k[1:])
	t := s.Table(id)
	if s != nil && t == nil {
		return nil, chunk.ErrCorrupt
	}
	switch k[0] {
	case 1:
		return t, nil
	case 2:
		d, ok := defs.byID[index.ReadID(k)]
		if !ok && !defs.pending {
			return nil, chunk.ErrCorrupt
		}
		if ok && t != nil {
			_, err := index.DecodeEntry(d, t, k, e.Val)
			return nil, err
		}
	case 3:
		_, err := index.ParseDefinition(s, k, e.Val)
		return nil, err
	default:
		return nil, chunk.ErrCorrupt
	}
	return nil, nil
}
func (v verifier) tableTree(k treeKey, s *record.Schema) (summary, error) {
	defs, digest, err := v.definitions(k.h, s)
	if err != nil {
		return summary{}, err
	}
	k.indexDefsHash = digest
	if defs.pending {
		k.pendingRoot = k.h
	}
	v.defs = defs
	return v.tree(k, s, -1)
}
