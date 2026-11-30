package storage

import (
	"bytes"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type summary struct {
	min, max []byte
	count    uint64
	level    byte
}

type verifier struct {
	store   *Store
	data    map[Hash]summary
	commits map[Hash]bool
	names   map[string]Hash
}

func verify(s *Store) (map[string]Hash, error) {
	v := verifier{s, make(map[Hash]summary), make(map[Hash]bool), make(map[string]Hash)}
	if s.Refs != (Hash{}) {
		if _, err := v.tree(s.Refs, true, -1); err != nil {
			return nil, err
		}
		if _, ok := v.names["main"]; !ok {
			return nil, chunk.ErrCorrupt
		}
	}
	return v.names, nil
}

func (v *verifier) commit(head Hash) error {
	type visit struct {
		hash     Hash
		finished bool
	}
	stack := []visit{{hash: head}}
	for len(stack) > 0 {
		last := len(stack) - 1
		current := stack[last]
		stack = stack[:last]
		if current.finished {
			v.commits[current.hash] = true
			continue
		}
		if done, seen := v.commits[current.hash]; seen {
			if !done {
				return chunk.ErrCorrupt
			}
			continue
		}
		c, err := v.store.Borrow(current.hash)
		if err != nil || c.Kind() != chunk.Commit {
			return chunk.ErrCorrupt
		}
		v.commits[current.hash] = false
		if root := c.Root(); root != (Hash{}) {
			if _, err = v.tree(root, false, -1); err != nil {
				return err
			}
		}
		stack = append(stack, visit{current.hash, true})
		for i := c.Len() - 1; i >= 0; i-- {
			stack = append(stack, visit{hash: c.Parent(i)})
		}
	}
	return nil
}

func (v *verifier) tree(h Hash, refs bool, level int) (summary, error) {
	var result summary
	if !refs {
		if known, ok := v.data[h]; ok {
			if level >= 0 && level != int(known.level) {
				return result, chunk.ErrCorrupt
			}
			return known, nil
		}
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
			sub, err := v.tree(e.Hash, refs, int(raw.Level())-1)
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
		} else if refs {
			if !chunk.ValidName(e.Key) || e.Hash != (Hash{}) || len(e.Val) != 32 {
				return result, chunk.ErrCorrupt
			}
			head := Hash(e.Val)
			if err := v.commit(head); err != nil {
				return result, err
			}
			v.names[string(e.Key)] = head
		} else if e.Hash != (Hash{}) {
			blob, err := v.store.Borrow(e.Hash)
			if err != nil || blob.Kind() != chunk.Blob {
				return result, chunk.ErrCorrupt
			}
		}
	}
	if !refs {
		v.data[h] = result
	}
	return result, nil
}
