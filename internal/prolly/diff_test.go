package prolly

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

type countingStore struct {
	raw                  map[Hash]chunk.View
	reads, leaves, blobs int
	failAt               int
}

func (s *countingStore) Put(raw []byte) (Hash, error) {
	h := Hash(blake3.Sum256(raw))
	s.raw[h] = raw
	return h, nil
}
func (s *countingStore) Borrow(h Hash) (chunk.View, error) {
	s.reads++
	v := s.raw[h]
	if v == nil || s.failAt == s.reads {
		return nil, chunk.ErrCorrupt
	}
	if v.Kind() == chunk.Leaf {
		s.leaves++
	}
	if v.Kind() == chunk.Blob {
		s.blobs++
	}
	return v, nil
}

func TestDiffReadBudget(t *testing.T) {
	const n = 1000000
	s := &countingStore{raw: map[Hash]chunk.View{}}
	keys := make([]byte, 4*n)
	m := make([]Mutation, n)
	zero, one := []byte{0}, []byte{1}
	for i := range m {
		key := keys[i*4 : i*4+4]
		binary.BigEndian.PutUint32(key, uint32(i))
		m[i] = Mutation{Key: key, Val: zero}
	}
	build := func() Hash {
		h, err := Build(s, m)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	a := build()
	var leaves []chunk.View
	var walk func(Hash)
	walk = func(h Hash) {
		v := s.raw[h]
		if v.Level() == 0 {
			leaves = append(leaves, v)
			return
		}
		for i := range v.Len() {
			walk(v.Item(i).Hash)
		}
	}
	walk(a)
	if len(s.raw) != 3328 || len(leaves) != 3274 {
		t.Fatal(len(s.raw), len(leaves))
	}
	for e, err := range Diff(s, a, a) {
		t.Fatal(e, err)
	}
	if s.reads != 0 {
		t.Fatal("equal roots", s.reads)
	}
	base := make(map[Hash]chunk.View, len(s.raw))
	for h, v := range s.raw {
		base[h] = v
	}
	for _, spread := range []bool{false, true} {
		var changed [100]int
		for i := range changed {
			k := 500000 + i
			if spread {
				leaf := leaves[i*len(leaves)/len(changed)]
				k = int(binary.BigEndian.Uint32(leaf.Key(leaf.Len() / 2)))
			}
			changed[i] = k
			m[k].Val = one
		}
		b := build()
		den := len(s.raw)
		want := 3332
		if spread {
			want = 3474
		}
		if den != want {
			t.Fatal("union", spread, den)
		}
		run := func() {
			s.reads, s.leaves, s.blobs = 0, 0, 0
			n := 0
			for e, err := range Diff(s, a, b) {
				if err != nil || n >= len(changed) || e.Op != DiffModify || e.OldIsBlob || e.NewIsBlob || !bytes.Equal(e.OldVal, zero) || !bytes.Equal(e.NewVal, one) || int(binary.BigEndian.Uint32(e.Key)) != changed[n] {
					t.Fatal(n, e, err)
				}
				n++
			}
			if n != len(changed) || s.blobs != 0 {
				t.Fatal(n, s.blobs)
			}
		}
		allocs := testing.AllocsPerRun(5, run)
		expectedLeaves := 2
		if spread {
			expectedLeaves = 200
		}
		if allocs != 0 || s.leaves != expectedLeaves || (!spread && 100*s.reads >= den) || (spread && (s.reads < 200 || s.reads >= den)) {
			t.Fatal(spread, allocs, s.reads, den)
		}
		t.Logf("spread=%t reads=%d/%d (%.4f%%), leaves=%d blob=%d, allocs/op=%.0f", spread, s.reads, den, 100*float64(s.reads)/float64(den), s.leaves, s.blobs, allocs)
		for _, k := range changed {
			m[k].Val = zero
		}
		for h := range s.raw {
			if base[h] == nil {
				delete(s.raw, h)
			}
		}
	}
}

func TestDiffDepthStopAndFailure(t *testing.T) {
	s := &countingStore{raw: map[Hash]chunk.View{}}
	blob, _ := s.Put(chunk.EncodeBlob(bytes.Repeat([]byte{9}, 2049)))
	v := chunk.EncodeTree(0, []chunk.Item{{Key: []byte{}, Hash: blob}, {Key: []byte{1}, Val: []byte{}}})
	h, _ := s.Put(v)
	for i := 1; i <= 255; i++ {
		h, _ = s.Put(chunk.EncodeTree(byte(i), []chunk.Item{{Key: []byte{1}, Hash: h, Count: 2}}))
	}
	for _, reverse := range []bool{false, true} {
		a, b := Hash{}, h
		if reverse {
			a, b = b, a
		}
		n := 0
		for e, err := range Diff(s, a, b) {
			n++
			if err != nil || (reverse && (!e.OldIsBlob || e.Op != DiffDelete)) || (!reverse && (!e.NewIsBlob || e.Op != DiffAdd)) {
				t.Fatal(e, err)
			}
			break
		}
		if n != 1 || s.blobs != 0 {
			t.Fatal(n, s.blobs)
		}
	}
	s.reads = 0
	s.failAt = 225
	count := 0
	for _, err := range Diff(s, Hash{}, h) {
		if !errors.Is(err, chunk.ErrCorrupt) {
			t.Fatal(err)
		}
		count++
	}
	if count != 1 || s.reads != 225 {
		t.Fatal(count, s.reads)
	}
}

func TestReadRejectsTraversedSeparatorMismatch(t *testing.T) {
	for _, mode := range []string{"max", "previous", "ancestor"} {
		s := &countingStore{raw: map[Hash]chunk.View{}}
		put := func(level byte, items ...chunk.Item) Hash { h, _ := s.Put(chunk.EncodeTree(level, items)); return h }
		left := put(0, chunk.Item{Key: []byte("b")})
		lo := []byte("c")
		if mode != "max" {
			lo = []byte("a")
		}
		right := put(0, chunk.Item{Key: lo}, chunk.Item{Key: []byte("e")})
		edge := func(key string, h Hash, n uint64) chunk.Item { return chunk.Item{Key: []byte(key), Hash: h, Count: n} }
		sep := "e"
		if mode == "max" {
			sep = "f"
		}
		level := byte(1)
		if mode == "ancestor" {
			left = put(1, edge("b", left, 1))
			right = put(1, edge("e", right, 2))
			level++
		}
		root := put(level, edge("b", left, 1), edge(sep, right, 2))
		_, _, err := Get(s, root, []byte("e"))
		yield := func([]byte, []byte) bool { return true }
		for _, err := range []error{err, Scan(s, root, []byte("d"), nil, yield), ReverseScan(s, root, nil, nil, yield)} {
			if !errors.Is(err, chunk.ErrCorrupt) {
				t.Fatal(mode, err)
			}
		}
		var got error
		for _, e := range DiffRange(s, s, Hash{}, root, []byte("d"), nil) {
			got = e
		}
		if !errors.Is(got, chunk.ErrCorrupt) {
			t.Fatal(mode, "diff", got)
		}
	}
}
