package aether

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"

	"github.com/mayahiro/aether-go/internal/blake3"
)

type oracle map[Hash32][]byte

func (o oracle) save(p []byte) Hash32 {
	h := Hash32(blake3.Sum256(p))
	o[h] = p
	return h
}

type refItem struct {
	k, v  []byte
	hash  Hash32
	count uint64
}

var little = binary.LittleEndian

func refHeader(kind, level byte, n, size int) []byte {
	p := make([]byte, size)
	copy(p, []byte{0x7b, 0xae, 1, kind, level})
	little.PutUint16(p[6:], uint16(n))
	little.PutUint32(p[8:], uint32(size-16))
	return p
}

func (o oracle) commit(root, parent Hash32, time int64) Hash32 {
	n := 0
	if parent != (Hash32{}) {
		n = 1
	}
	p := refHeader(3, 0, n, 120+32*n)
	copy(p[16:], root[:])
	little.PutUint64(p[80:], uint64(time))
	copy(p[120:], parent[:])
	return o.save(p)
}

func (o oracle) tree(rows []Entry) Hash32 {
	refs := make([]refItem, len(rows))
	for i, e := range rows {
		item := refItem{k: e.Key, v: e.Value, count: 1}
		if len(e.Value) > 2048 {
			p := refHeader(4, 0, 0, 16+len(e.Value))
			copy(p[16:], e.Value)
			item.hash = o.save(p)
			item.v = item.hash[:]
		}
		refs[i] = item
	}
	for level := byte(0); len(refs) > 0; level++ {
		var parents []refItem
		stride := 8
		kind := byte(1)
		if level > 0 {
			stride = 48
			kind = 2
		}
		for start := 0; start < len(refs); {
			end, size := start, 16
			for end < len(refs) {
				e := refs[end]
				s := stride + len(e.k)
				if level == 0 {
					s += len(e.v)
				}
				if end > start && size+s > 16384 {
					break
				}
				size += s
				end++
				input := append([]byte{level}, e.k...)
				sum := blake3.Sum256(input)
				if uint64(little.Uint32(sum[:])) < uint64(s)*(1<<20) {
					break
				}
			}
			p := refHeader(kind, level, end-start, size)
			pos := 16 + stride*(end-start)
			var count uint64
			for j, e := range refs[start:end] {
				slot := p[16+j*stride:]
				little.PutUint16(slot, uint16(pos))
				little.PutUint16(slot[2:], uint16(len(e.k)))
				pos += copy(p[pos:], e.k)
				if level == 0 {
					little.PutUint16(slot[4:], uint16(pos))
					tag := uint16(len(e.v))
					if e.hash != (Hash32{}) {
						tag |= 0x8000
					}
					little.PutUint16(slot[6:], tag)
					pos += copy(p[pos:], e.v)
				} else {
					little.PutUint64(slot[8:], e.count)
					copy(slot[16:], e.hash[:])
				}
				count += e.count
			}
			parents = append(parents, refItem{k: refs[end-1].k, hash: o.save(p), count: count})
			start = end
		}
		if len(parents) == 1 {
			return parents[0].hash
		}
		refs = parents
	}
	return Hash32{}
}

func orderedRows(kv map[string][]byte) []Entry {
	rows := make([]Entry, 0, len(kv))
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		rows = append(rows, Entry{[]byte(k), kv[k]})
	}
	return rows
}

func refSuper(gen uint64, refs Hash32, tail uint64) []byte {
	b := make([]byte, 4096)
	copy(b, "AETHERDB")
	little.PutUint32(b[8:], 1)
	little.PutUint64(b[16:], gen)
	copy(b[24:], refs[:])
	little.PutUint64(b[56:], tail)
	h := blake3.Sum256(b[:104])
	copy(b[104:], h[:])
	return b
}

func refLog(records ...[]byte) []byte {
	var out []byte
	for _, p := range records {
		out = append(out, p...)
		out = append(out, make([]byte, (-len(p))&7)...)
	}
	return out
}

func sameRow(a, b Entry) bool { return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) }
