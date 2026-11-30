package storage

import (
	"encoding/binary"
	"math/bits"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type Hash = chunk.Hash32
type slot struct {
	hash          Hash
	offset        uint64
	length, flags uint32
}

type table struct {
	slots []slot
	used  int
}

func (t *table) probe(h Hash) int {
	mask := len(t.slots) - 1
	i := int(binary.LittleEndian.Uint64(h[:8])) & mask
	for t.slots[i].hash != (Hash{}) && t.slots[i].hash != h {
		i = (i + 1) & mask
	}
	return i
}

func (t *table) get(h Hash) (slot, bool) {
	if t.used == 0 || h == (Hash{}) {
		return slot{}, false
	}
	s := t.slots[t.probe(h)]
	return s, s.hash == h
}

func (t *table) insert(s slot) {
	if 10*(t.used+1) > 7*len(t.slots) {
		old := t.slots
		t.slots = make([]slot, max(4, 2*len(old)))
		for _, e := range old {
			if e.hash != (Hash{}) {
				t.slots[t.probe(e.hash)] = e
			}
		}
	}
	t.slots[t.probe(s.hash)] = s
	t.used++
}

type Index struct {
	top   table
	older *Index
}

func (x *Index) get(h Hash) (slot, bool) {
	for ; x != nil; x = x.older {
		if s, ok := x.top.get(h); ok {
			return s, true
		}
	}
	return slot{}, false
}

func publishTable(base *Index, delta table) *Index {
	if delta.used == 0 {
		return base
	}
	for base != nil && bits.Len(uint(base.top.used)) <= bits.Len(uint(delta.used)) {
		for _, s := range base.top.slots {
			if s.hash != (Hash{}) {
				delta.insert(s)
			}
		}
		base = base.older
	}
	return &Index{delta, base}
}
