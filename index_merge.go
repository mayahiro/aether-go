package aether

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"

	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/storage"
)

type mergeIndex struct {
	def     IndexDefinition
	present [3]bool
}

func mergeTableIndexes(s *storage.Stage, roots [3]Hash32, schemas [3]*Schema, final *Schema, rr ConflictResolver) (Hash32, error) {
	catalog := map[index.ID]*mergeIndex{}
	for side, root := range roots {
		for e, err := range prolly.DiffRange(s, s, Hash32{}, root, []byte{3}, []byte{4}) {
			if err != nil {
				return Hash32{}, err
			}
			if e.NewIsBlob || schemas[side] == nil {
				return Hash32{}, ErrCorrupt
			}
			d, err := index.ParseDefinition(schemas[side], e.Key, e.NewVal)
			if err != nil {
				return Hash32{}, err
			}
			item := catalog[index.IDOf(d)]
			if item == nil {
				item = &mergeIndex{def: d}
				catalog[index.IDOf(d)] = item
			} else if !index.Equal(item.def, d) {
				return Hash32{}, ErrIncompatibleIndex
			}
			item.present[side] = true
		}
	}
	if len(catalog) == 0 {
		return mergeTrees(s, roots[0], roots[1], roots[2], rr)
	}
	shared := map[uint32][]IndexDefinition{}
	added := map[uint32][]IndexDefinition{}
	var removed []IndexDefinition
	for _, item := range catalog {
		d, p := item.def, item.present
		keep := p[1] && p[2] || !p[0] && (p[1] || p[2])
		if !keep {
			if p[1] {
				removed = append(removed, d)
			}
			continue
		}
		if !index.Valid(d, final.Table(d.TableID)) {
			return Hash32{}, ErrIncompatibleIndex
		}
		if p[1] {
			shared[d.TableID] = append(shared[d.TableID], d)
		} else {
			added[d.TableID] = append(added[d.TableID], d)
		}
	}
	rows, err := mergeTreeRange(s, roots[0], roots[1], roots[2], []byte{1}, []byte{2}, rr)
	if err != nil {
		return Hash32{}, err
	}
	edits := map[string]prolly.Mutation{}
	for _, d := range removed {
		k := index.IDOf(d).Prefix(3)
		edits[string(k)] = prolly.Mutation{Key: k, Delete: true}
		lo, hi := index.IDOf(d).Bounds()
		for e, err := range prolly.DiffRange(s, s, Hash32{}, roots[1], lo, hi) {
			if err != nil {
				return Hash32{}, err
			}
			edits[string(e.Key)] = prolly.Mutation{Key: e.Key, Delete: true}
		}
	}
	type claim struct {
		mutation prolly.Mutation
		check    bool
	}
	claims := map[string]claim{}
	claimEntry := func(m prolly.Mutation, existing bool) error {
		k := string(m.Key)
		if prev, ok := claims[k]; ok && !bytes.Equal(prev.mutation.Val, m.Val) {
			return ErrUniqueConflict
		}
		claims[k] = claim{m, existing && len(m.Val) > 0}
		return nil
	}
	addEntries := func(id uint32, pk, raw []byte) error {
		entries, err := encodeEntries(final.Table(id), pk, raw, added[id])
		if err != nil {
			return err
		}
		for _, m := range entries {
			if err := claimEntry(m, false); err != nil {
				return err
			}
		}
		return nil
	}
	changed := map[string]bool{}
	for _, m := range rows {
		if len(m.Key) < 6 {
			return Hash32{}, ErrCorrupt
		}
		id := binary.BigEndian.Uint32(m.Key[1:])
		pk := m.Key[5:]
		if len(added[id]) > 0 {
			changed[string(m.Key)] = true
		}
		if len(shared[id]) == 0 && len(added[id]) == 0 {
			continue
		}
		raw, err := mergeValue(s, m.Val, m.Blob)
		if err != nil {
			return Hash32{}, err
		}
		if m.Delete {
			raw = nil
		}
		if defs := shared[id]; len(defs) > 0 {
			old, _, err := prolly.Get(s, roots[1], m.Key)
			if err != nil {
				return Hash32{}, err
			}
			before, err := encodeEntries(schemas[1].Table(id), pk, old, defs)
			if err != nil {
				return Hash32{}, err
			}
			after, err := encodeEntries(final.Table(id), pk, raw, defs)
			if err != nil {
				return Hash32{}, err
			}
			for i := range defs {
				if before != nil && after != nil && bytes.Equal(before[i].Key, after[i].Key) {
					continue
				}
				if before != nil {
					k := before[i].Key
					edits[string(k)] = prolly.Mutation{Key: k, Delete: true}
				}
				if after != nil {
					if err := claimEntry(after[i], true); err != nil {
						return Hash32{}, err
					}
				}
			}
		}
		if len(added[id]) > 0 {
			if err := addEntries(id, pk, raw); err != nil {
				return Hash32{}, err
			}
		}
	}
	for id, defs := range added {
		for _, d := range defs {
			k := index.IDOf(d).Prefix(3)
			edits[string(k)] = prolly.Mutation{Key: k, Val: index.DefinitionValue(d)}
		}
		lo := primary(nil, id, nil)
		for e, err := range prolly.DiffRange(s, s, Hash32{}, roots[1], lo, index.NextPrefix(lo)) {
			if err != nil {
				return Hash32{}, err
			}
			if changed[string(e.Key)] {
				continue
			}
			raw, err := mergeValue(s, e.NewVal, e.NewIsBlob)
			if err != nil {
				return Hash32{}, err
			}
			if err = addEntries(id, e.Key[5:], raw); err != nil {
				return Hash32{}, err
			}
		}
	}
	for k, c := range claims {
		if freed := edits[k].Delete; c.check && !freed {
			pk, ok, err := prolly.Get(s, roots[1], c.mutation.Key)
			if err != nil {
				return Hash32{}, err
			}
			if ok && !bytes.Equal(pk, c.mutation.Val) {
				return Hash32{}, ErrUniqueConflict
			}
		}
		edits[k] = c.mutation
	}
	for _, m := range rows {
		edits[string(m.Key)] = m
	}
	ms := slices.Collect(maps.Values(edits))
	slices.SortFunc(ms, func(a, b prolly.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	return prolly.Apply(s, roots[1], ms)
}
