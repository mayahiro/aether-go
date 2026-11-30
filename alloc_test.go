package aether

import (
	"bytes"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

func TestSnapshotReadAllocations(t *testing.T) {
	db := openTest(t, dst.New(2))
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := range 100000 {
			if err := tx.Put(numberKey(i), benchValue(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := db.SnapshotAt(h)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	lo, hi := numberKey(512), numberKey(1024)
	n := 0
	consume := func(e Entry) bool {
		if !bytes.Equal(e.Value, benchValue(512+n)) {
			t.Fatal("scan value")
		}
		n++
		return true
	}
	if a := testing.AllocsPerRun(100, func() {
		v, ok, err := s.Get(lo)
		if err != nil || !ok || !bytes.Equal(v, blobValue) {
			t.Fatal("get", err)
		}
	}); a != 0 {
		t.Fatal("Get allocations", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		n = 0
		if err := s.Scan(lo, hi, consume); err != nil || n != 512 {
			t.Fatal(n, err)
		}
	}); a != 0 {
		t.Fatal("Scan allocations", a)
	}
}
