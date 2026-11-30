package aether

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestHistoryIndependence(t *testing.T) {
	const n = 100000
	for _, order := range []string{"ascending", "descending", "shuffled"} {
		t.Run(order, func(t *testing.T) {
			db := openTest(t, dst.New(4))
			orderIDs := make([]int, n)
			for i := range orderIDs {
				orderIDs[i] = i
			}
			if order == "descending" {
				slices.Reverse(orderIDs)
			}
			if order == "shuffled" {
				rand.New(rand.NewSource(137)).Shuffle(n, func(i, j int) { orderIDs[i], orderIDs[j] = orderIDs[j], orderIDs[i] })
			}
			present := make([]bool, n)
			update := func(ids []int, remove bool) {
				t.Helper()
				h, err := db.Update("main", func(tx WriteTx) error {
					for _, i := range ids {
						present[i] = !remove
						var err error
						if remove {
							err = tx.Delete(numberKey(i))
						} else {
							err = tx.Put(numberKey(i), benchValue(i))
						}
						if err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				rows := make([]Entry, 0, n)
				for i, yes := range present {
					if yes {
						rows = append(rows, Entry{numberKey(i), benchValue(i)})
					}
				}
				o := oracle{}
				want := o.tree(rows)
				g := db.current.Load()
				got, err := g.root(h)
				if err != nil || want != got {
					t.Fatalf("root at %d: got %x want %x, %v", len(rows), got, want, err)
				}
				raw, err := g.store.Borrow(got)
				if err != nil || !bytes.Equal(raw, o[want]) {
					t.Fatal("root bytes", err)
				}
				checkView(t, db, "main", len(rows), func(i int) Entry { return rows[i] })
			}
			if order != "shuffled" {
				update(orderIDs, false)
				return
			}
			for batch := range slices.Chunk(orderIDs, 25000) {
				update(batch, false)
			}
			update(orderIDs[:3200], true)
			update(orderIDs[:3200], false)
		})
	}
}

func TestHardLimitEdits(t *testing.T) {
	rows := make([]Entry, 0, 9)
	for i, n := range []int{2, 4, 5, 6, 7, 63, 65, 127, 128} {
		key := make([]byte, n-1)
		for j := range key {
			key[j] = byte((j + 1) % 251)
		}
		value := make([]byte, 2048)
		if i == 8 {
			value = nil
		}
		rows = append(rows, Entry{key, value})
	}
	for _, op := range []string{"delete", "insert", "resize", "exact", "append", "remove-all"} {
		t.Run(op, func(t *testing.T) {
			db := openTest(t, dst.New(1))
			kv := map[string][]byte{}
			if op == "exact" {
				rows = slices.Clone(rows)
				rows[7].Value = make([]byte, 1697)
				defer func() { rows[7].Value = make([]byte, 2048) }()
			}
			h, err := db.Update("main", func(tx WriteTx) error {
				for _, e := range rows {
					kv[string(e.Key)] = e.Value
					if err := tx.Put(e.Key, e.Value); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			g := db.current.Load()
			r, _ := g.root(h)
			raw, _ := g.store.Borrow(r)
			if raw.Level() != 1 || raw.Len() != 2 {
				t.Fatal("initial tree")
			}
			a, _ := g.store.Borrow(raw.Item(0).Hash)
			b, _ := g.store.Borrow(raw.Item(1).Hash)
			if op == "exact" {
				if len(a) != 16384 {
					t.Fatal(len(a))
				}
			} else if len(a) != 14553 || len(b) != 2333 {
				t.Fatal(len(a), len(b))
			}
			h, err = db.Update("main", func(tx WriteTx) error {
				k := rows[7].Key
				switch op {
				case "delete", "exact":
					delete(kv, string(k))
					return tx.Delete(k)
				case "resize":
					kv[string(k)] = nil
					return tx.Put(k, nil)
				case "insert":
					k = append(bytes.Clone(rows[6].Key), 0)
					kv[string(k)] = nil
					return tx.Put(k, nil)
				case "append":
					k = []byte{255}
					kv[string(k)] = blobValue
					return tx.Put(k, blobValue)
				default:
					for k := range kv {
						if err := tx.Delete([]byte(k)); err != nil {
							return err
						}
						delete(kv, k)
					}
					return nil
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			g = db.current.Load()
			actual, _ := g.root(h)
			o := oracle{}
			want := o.tree(orderedRows(kv))
			if want != actual {
				t.Fatalf("root %x, want %x", actual, want)
			}
			if op == "delete" {
				v, err := g.store.Borrow(actual)
				if err != nil || v.Level() != 0 || len(v) != 14688 || !bytes.Equal(v, o[want]) {
					t.Fatal("hard-cut collapse", len(v), err)
				}
			}
		})
	}
}

func TestSkipUnchangedSubtrees(t *testing.T) {
	db := openTest(t, dst.New(1))
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := 0; i < 20000; i++ {
			if err := tx.Put(numberKey(i), bytes.Repeat([]byte{1}, 160)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	g := db.current.Load()
	root, _ := g.root(h)
	v, _ := g.store.Borrow(root)
	if v.Level() < 2 || v.Len() < 3 {
		t.Fatalf("fixture level=%d children=%d", v.Level(), v.Len())
	}
	first, last := v.Item(0).Hash, v.Item(v.Len()-1).Hash
	middle := v.Key(v.Len() / 2)
	g.store.OnBorrow = func(h Hash32) error {
		if h == first || h == last {
			t.Fatal("decoded distant child", h)
		}
		return nil
	}
	_, err = db.Update("main", func(tx WriteTx) error { return tx.Put(middle, []byte("edited")) })
	if err != nil {
		t.Fatal(err)
	}
}

func TestScanBoundsAndErrors(t *testing.T) {
	db := openTest(t, dst.New(1))
	h, err := db.Update("main", func(tx WriteTx) error {
		if err := tx.Put(nil, nil); err != nil {
			return err
		}
		for i := 0; i < 1000; i++ {
			value := inlineValue
			if i == 500 {
				value = blobValue
			}
			if err := tx.Put(numberKey(i), value); err != nil {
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
	for _, tc := range []struct {
		lo, hi []byte
		n      int
	}{{nil, nil, 1001}, {[]byte{}, nil, 1001}, {nil, []byte{}, 0}, {numberKey(2), numberKey(2), 0}, {numberKey(4), numberKey(2), 0}, {numberKey(1), numberKey(514), 513}} {
		n := 0
		err = s.Scan(tc.lo, tc.hi, func(Entry) bool { n++; return true })
		if err != nil || n != tc.n {
			t.Fatal(tc.n, n, err)
		}
	}
	g := db.current.Load()
	root, _ := g.root(h)
	var blob Hash32
	for h, v := range reachableData(t, g.store, root) {
		if v[3] == chunk.Blob {
			blob = h
		}
	}
	for _, failure := range []error{ErrCorrupt, io.ErrUnexpectedEOF} {
		g.store.OnBorrow = func(h Hash32) error {
			if h == blob {
				return failure
			}
			return nil
		}
		n := 0
		err = s.Scan(nil, nil, func(Entry) bool { n++; return true })
		if !errors.Is(err, failure) || n != 501 {
			t.Fatal(n, err)
		}
		n = 0
		terminal := 0
		for e, err := range ScanSeq(s, nil, nil) {
			if err != nil {
				wantErr(t, err, failure)
				terminal++
				if e.Key != nil || e.Value != nil {
					t.Fatal("error row")
				}
			} else {
				n++
			}
		}
		if n != 501 || terminal != 1 {
			t.Fatal(n, terminal)
		}
		n = 0
		for _, err := range ScanSeq(s, nil, nil) {
			if err != nil {
				t.Fatal(err)
			}
			n++
			if n == 3 {
				break
			}
		}
		if _, ok, err := s.Get(numberKey(500)); ok || !errors.Is(err, failure) {
			t.Fatal(ok, err)
		}
	}
}
