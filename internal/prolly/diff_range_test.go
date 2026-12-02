package prolly

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestDiffRangeSkipsMissingUnrelatedLeaves(t *testing.T) {
	left := &countingStore{raw: map[Hash]chunk.View{}}
	right := &countingStore{raw: map[Hash]chunk.View{}}
	var rows []Mutation
	for i := range 10000 {
		rows = append(rows, Mutation{Key: binary.BigEndian.AppendUint32(nil, uint32(i)), Val: []byte{0}})
	}
	a, e := Build(left, rows)
	if e != nil {
		t.Fatal(e)
	}
	for i := range rows {
		rows[i].Val = []byte{1}
	}
	b, e := Build(right, rows)
	if e != nil {
		t.Fatal(e)
	}
	lo, hi := rows[4444].Key, rows[4555].Key
	for _, r := range []*countingStore{left, right} {
		for h, v := range r.raw {
			if v.Kind() == chunk.Leaf && (bytes.Compare(v.Key(v.Len()-1), lo) < 0 || bytes.Compare(v.Key(0), hi) >= 0) {
				delete(r.raw, h)
			}
		}
	}
	n := 0
	for d, e := range DiffRange(left, right, a, b, lo, hi) {
		if e != nil || d.Op != DiffModify || !bytes.Equal(d.Key, rows[4444+n].Key) {
			t.Fatal(n, d, e)
		}
		n++
	}
	if n != 111 {
		t.Fatal(n)
	}
}
