package aether

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

type forwardOnly struct{ Snapshot }
type reverseForwarder struct{ Snapshot }

func (s reverseForwarder) ReverseScan(lo, hi []byte, fn func(Entry) bool) error {
	return s.Snapshot.(ReverseScanner).ReverseScan(lo, hi, fn)
}

type scratchReader struct{ Reader }

func (scratchReader) Scan(_, _ []byte, fn func(Entry) bool) error {
	k, v := []byte{0}, []byte{0}
	for i := range byte(3) {
		k[0] = i
		v[0] = i + 3
		if !fn(Entry{k, v}) {
			break
		}
	}
	return nil
}

func TestReverseReaders(t *testing.T) {
	var got []byte
	for e, err := range ReverseScanSeq(scratchReader{}, nil, nil) {
		requireOK(t, err)
		got = append(got, e.Key[0], e.Value[0])
	}
	if !bytes.Equal(got, []byte{2, 5, 1, 4, 0, 3}) {
		t.Fatal(got)
	}
	db := openNamed(t, dst.New(1), "db")
	check := func(r Reader) {
		t.Helper()
		bounds := [][]byte{nil, {}, numberKey(0), numberKey(50), numberKey(1025), numberKey(3500), bytes.Repeat([]byte{255}, MaxKeyBytes)}
		for _, lo := range bounds {
			for _, hi := range bounds {
				var asc, desc []string
				err := r.Scan(lo, hi, func(e Entry) bool { asc = append(asc, string(e.Key)+string(e.Value)); return true })
				requireOK(t, err)
				err = ReverseScan(r, lo, hi, func(e Entry) bool { desc = append(desc, string(e.Key)+string(e.Value)); return true })
				requireOK(t, err)
				slices.Reverse(asc)
				if !slices.Equal(asc, desc) {
					t.Fatalf("bounds %x %x, lengths %d %d", lo, hi, len(asc), len(desc))
				}
			}
		}
	}
	requireOK(t, db.View("main", func(s Snapshot) error { check(s); return nil }))
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := range 3072 {
			if err := tx.Put(numberKey(i), benchValue(i)); err != nil {
				return err
			}
		}
		return tx.Put(bytes.Repeat([]byte{255}, MaxKeyBytes), nil)
	})
	requireOK(t, err)
	s, err := db.SnapshotAt(h)
	requireOK(t, err)
	defer s.Close()
	check(s)
	for _, r := range []Reader{s, reverseForwarder{s}, forwardOnly{s}} {
		calls := 0
		err := ReverseScan(r, nil, nil, func(Entry) bool { calls++; return false })
		if err != nil || calls != 1 {
			t.Fatal(err, calls)
		}
		_, native := r.(ReverseScanner)
		if _, embedded := r.(forwardOnly); native == embedded {
			t.Fatal("method promotion", native)
		}
	}
	_, err = db.Update("main", func(tx WriteTx) error {
		requireOK(t, tx.Delete(numberKey(19)))
		requireOK(t, tx.Put(numberKey(20), []byte("changed")))
		requireOK(t, tx.Put(numberKey(4000), nil))
		check(tx)
		return ReverseScan(tx, nil, nil, func(Entry) bool {
			for _, err := range []error{tx.Put(nil, nil), tx.Delete(nil), tx.SetSchema(typedSchema())} {
				if !errors.Is(err, ErrTxMutateDuringScan) {
					t.Fatal(err)
				}
			}
			return false
		})
	})
	requireOK(t, err)
}

func BenchmarkReverseScan(b *testing.B) {
	db, h := populate(b, 100000, nil)
	s, err := db.SnapshotAt(h)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	for _, tc := range []struct {
		name string
		r    Reader
	}{{"Native", s}, {"Forwarder", reverseForwarder{s}}} {
		b.Run(tc.name, func(b *testing.B) {
			lo, hi := numberKey(1024), numberKey(1536)
			pos := 0
			consume := func(e Entry) bool { pos--; return bytes.Equal(e.Value, benchValue(pos)) }
			for b.Loop() {
				pos = 1536
				if err := ReverseScan(tc.r, lo, hi, consume); err != nil || pos != 1024 {
					b.Fatal(pos, err)
				}
			}
		})
	}
}
