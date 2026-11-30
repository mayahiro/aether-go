package storage

import (
	"encoding/binary"
	"reflect"
	"testing"
	"unsafe"
)

func collision(i int) Hash {
	var h Hash
	binary.LittleEndian.PutUint64(h[8:], uint64(i+1))
	return h
}

func TestIndexCollisionsAndSnapshots(t *testing.T) {
	if unsafe.Sizeof(slot{}) != 48 || reflect.TypeOf(slot{}).Field(0).Type.Kind() != reflect.Array {
		t.Fatal("slot layout")
	}
	var entries table
	for i := 0; i < 129; i++ {
		entries.insert(slot{hash: collision(i), offset: uint64(i), length: 16})
		if entries.used*10 > len(entries.slots)*7 {
			t.Fatal("load factor")
		}
	}
	base := publishTable(nil, entries)
	before := append([]slot(nil), base.top.slots...)
	var next *Index = base
	for i := 129; i < 520; i++ {
		var delta table
		delta.insert(slot{hash: collision(i), offset: uint64(i), length: 16})
		next = publishTable(next, delta)
	}
	if !reflect.DeepEqual(before, base.top.slots) {
		t.Fatal("mutated published slots")
	}
	for i := 0; i < 520; i++ {
		loc, ok := next.get(collision(i))
		if !ok || loc.offset != uint64(i) {
			t.Fatal(i, loc, ok)
		}
		_, old := base.get(collision(i))
		if old != (i < 129) {
			t.Fatal("old index", i)
		}
	}
}
