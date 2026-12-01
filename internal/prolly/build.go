package prolly

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

var ErrMaxTreeDepth = errors.New("aether: maximum tree depth exceeded")

type Mutation struct {
	Key, Val []byte
	Delete   bool
	Blob     bool
}

type edit struct {
	item   chunk.Item
	remove bool
}

type builder struct {
	store        Store
	level        byte
	size         int
	group, nodes []chunk.Item
}

func boundary(level byte, k []byte, size int) bool {
	var input [chunk.MaxKeyBytes + 1]byte
	input[0] = level
	copy(input[1:], k)
	digest := blake3.Sum256(input[:1+len(k)])
	return uint64(binary.LittleEndian.Uint32(digest[:4])) < uint64(size)<<20
}

func (b *builder) flush() error {
	if len(b.group) == 0 {
		return nil
	}
	data := chunk.EncodeTree(b.level, b.group)
	h, err := b.store.Put(data)
	if err != nil {
		return err
	}
	b.nodes = append(b.nodes, chunk.Item{Key: b.group[len(b.group)-1].Key, Hash: h, Count: data.Count()})
	b.group = b.group[:0]
	b.size = 0
	return nil
}

func (b *builder) add(e chunk.Item) error {
	s := e.Size(b.level)
	if b.size+s+16 > chunk.MaxChunkBytes {
		if err := b.flush(); err != nil {
			return err
		}
	}
	b.group = append(b.group, e)
	b.size += s
	if boundary(b.level, e.Key, s) {
		return b.flush()
	}
	return nil
}

func entries(s Store, mutations []Mutation) ([]edit, error) {
	changes := make([]edit, len(mutations))
	for i, m := range mutations {
		if len(m.Key) > chunk.MaxKeyBytes {
			return nil, chunk.ErrKeyTooLarge
		}
		if len(m.Val) > chunk.MaxBlobBytes {
			return nil, chunk.ErrValueTooLarge
		}
		if i > 0 && bytes.Compare(mutations[i-1].Key, m.Key) >= 0 {
			return nil, chunk.ErrCorrupt
		}
		e := chunk.Item{Key: m.Key, Val: m.Val, Count: 1}
		if m.Blob {
			if m.Delete || len(m.Val) != 32 || Hash(m.Val) == (Hash{}) {
				return nil, chunk.ErrCorrupt
			}
			e.Hash, e.Val = Hash(m.Val), nil
		} else if !m.Delete && len(m.Val) > chunk.MaxInlineValueBytes {
			h, err := s.Put(chunk.EncodeBlob(m.Val))
			if err != nil {
				return nil, err
			}
			e.Hash = h
			e.Val = nil
		}
		changes[i] = edit{e, m.Delete}
	}
	return changes, nil
}

func buildRoot(s Store, level int, items []chunk.Item) (Hash, error) {
	for len(items) > 0 {
		if level > 0 && len(items) == 1 {
			h := items[0].Hash
			for level > 1 {
				v, err := node(s, h, level-1)
				if err != nil {
					return Hash{}, err
				}
				if v.Len() != 1 {
					break
				}
				h = v.Item(0).Hash
				level--
			}
			return h, nil
		}
		if level > 255 {
			return Hash{}, ErrMaxTreeDepth
		}
		var parents []chunk.Item
		for len(items) > 0 {
			n := firstChunk(byte(level), items)
			data := chunk.EncodeTree(byte(level), items[:n])
			h, err := s.Put(data)
			if err != nil {
				return Hash{}, err
			}
			if n == len(items) && len(parents) == 0 {
				return h, nil
			}
			parents = append(parents, chunk.Item{Key: items[n-1].Key, Hash: h, Count: data.Count()})
			items = items[n:]
		}
		items = parents
		level++
	}
	return Hash{}, nil
}

func firstChunk(level byte, items []chunk.Item) int {
	size := 16
	for i, e := range items {
		s := e.Size(level)
		if size+s > chunk.MaxChunkBytes {
			return i
		}
		size += s
		if i+1 == len(items) || boundary(level, e.Key, s) {
			return i + 1
		}
	}
	return len(items)
}

// Build constructs a tree from an ordered, unique sequence without consulting a previous tree.
func Build(s Store, mutations []Mutation) (Hash, error) {
	changes, err := entries(s, mutations)
	if err != nil {
		return Hash{}, err
	}
	items := make([]chunk.Item, 0, len(changes))
	for _, m := range changes {
		if !m.remove {
			items = append(items, m.item)
		}
	}
	return buildRoot(s, 0, items)
}

func merge(v chunk.View, changes []edit, emit func(chunk.Item) error) error {
	i, j := 0, 0
	for i < v.Len() || j < len(changes) {
		if j == len(changes) || (i < v.Len() && bytes.Compare(v.Key(i), changes[j].item.Key) < 0) {
			if err := emit(v.Item(i)); err != nil {
				return err
			}
			i++
			continue
		}
		m := changes[j]
		j++
		if i < v.Len() && bytes.Equal(v.Key(i), m.item.Key) {
			i++
		}
		if !m.remove {
			if err := emit(m.item); err != nil {
				return err
			}
		}
	}
	return nil
}

func diff(old, next []chunk.Item) []edit {
	var result []edit
	for len(old) > 0 || len(next) > 0 {
		if len(next) == 0 || (len(old) > 0 && bytes.Compare(old[0].Key, next[0].Key) < 0) {
			result = append(result, edit{old[0], true})
			old = old[1:]
			continue
		}
		n := next[0]
		next = next[1:]
		if len(old) > 0 && bytes.Equal(old[0].Key, n.Key) {
			same := old[0].Hash == n.Hash
			old = old[1:]
			if same {
				continue
			}
		}
		result = append(result, edit{item: n})
	}
	return result
}

// Apply replaces only affected runs of nodes at each level.
func Apply(s Store, root Hash, mutations []Mutation) (Hash, error) {
	if len(mutations) == 0 {
		return root, nil
	}
	if root == (Hash{}) {
		return Build(s, mutations)
	}
	v, err := node(s, root, -1)
	if err != nil {
		return Hash{}, err
	}
	changes, err := entries(s, mutations)
	if err != nil {
		return Hash{}, err
	}
	for level := 0; level < int(v.Level()); level++ {
		changes, err = rewrite(s, v, level, changes)
		if err != nil {
			return Hash{}, err
		}
		if len(changes) == 0 {
			return root, nil
		}
	}
	items := make([]chunk.Item, 0, v.Len()+len(changes))
	err = merge(v, changes, func(e chunk.Item) error { items = append(items, e); return nil })
	if err != nil {
		return Hash{}, err
	}
	return buildRoot(s, int(v.Level()), items)
}
