package store_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"unsafe"

	a "github.com/mayahiro/aether-go"
	s "github.com/mayahiro/aether-go/examples/orders"
)

func TestOwnedRowsAndTypedDiff(t *testing.T) {
	db, path := database(t)
	if v := (s.OrderView{}).Copy(); v.Key != "" || v.Embedding != nil {
		t.Fatal(v)
	}
	large := strings.Repeat("abc", 1000)
	before := put(t, db, s.Order{Key: "a", ID: large}, s.Order{Key: "b"}, s.Order{Key: "c", ID: large}, s.Order{Key: "d", ID: large})
	if err := db.Branch("old", "main"); err != nil {
		t.Fatal(err)
	}
	var owned s.Order
	after, err := db.Update("main", func(tx a.WriteTx) error {
		pk := []byte("e")
		payload := []byte{4, 5}
		c, e := tx.Table(s.OrderTableID)
		if e != nil {
			return e
		}
		if e = c.Put(pk, a.RecordBuilder{Values: []any{"id", int64(3), nil, payload}}); e != nil {
			return e
		}
		pk[0] = 'z'
		payload[0] = 9
		imported := []byte("e")
		key := s.OrderKey(unsafe.String(&imported[0], 1))
		v, ok, e := s.GetOrderTx(tx, key)
		if e != nil || !ok {
			t.Fatal(ok, e)
		}
		imported[0] = 'u'
		owned = v.Copy()
		if owned.Key != "e" || !bytes.Equal(*owned.Embedding, []byte{4, 5}) {
			t.Fatal(owned)
		}
		if e = s.DeleteOrder(tx, "a"); e != nil {
			return e
		}
		if _, ok, e = s.GetOrderTx(tx, "a"); ok || e != nil {
			t.Fatal(ok, e)
		}
		for _, row := range []s.Order{{Key: "b", ID: large}, {Key: "c"}, {Key: "d", ID: large + "x"}} {
			if e = s.PutOrder(tx, row); e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	verify := func(src a.DiffSource) {
		t.Helper()
		for _, seq := range []func(func(a.TypedDiffEntry[s.OrderKey, s.OrderView], error) bool){s.DiffOrders(t.Context(), src, before, after), s.DiffOrdersBranches(t.Context(), src, "old", "main")} {
			var ops []a.DiffOp
			for d, e := range seq {
				if e != nil {
					t.Fatal(e)
				}
				if d.HasOld != (d.Op != a.DiffAdd) || d.HasNew != (d.Op != a.DiffDelete) {
					t.Fatal(d)
				}
				if d.HasOld && d.Old.Key() != d.Key || d.HasNew && d.New.Key() != d.Key {
					t.Fatal(d)
				}
				if d.Key == "d" && (d.Old.ID() != large || d.New.ID() != large+"x") {
					t.Fatal("blob values")
				}
				ops = append(ops, d.Op)
			}
			if !slices.Equal(ops, []a.DiffOp{a.DiffDelete, a.DiffModify, a.DiffModify, a.DiffModify, a.DiffAdd}) {
				t.Fatal(ops)
			}
		}
	}
	verify(db)
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := a.OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	verify(ro)
	var saved s.Order
	for d, e := range s.DiffOrders(t.Context(), ro, before, after) {
		if e != nil {
			t.Fatal(e)
		}
		if saved.Key == "" {
			if err = ro.Close(); err != nil {
				t.Fatal(err)
			}
			saved = d.Old.Copy()
		}
	}
	if saved.Key != "a" || saved.ID != large || owned.Key != "e" || (*owned.Embedding)[0] != 4 {
		t.Fatal("lost copied row")
	}
}

func TestPointReadClonesKeyAndEmptyBytes(t *testing.T) {
	db, _ := database(t)
	empty := []byte{}
	put(t, db, s.Order{Key: "a", Embedding: &empty})
	if err := db.View("main", func(snap a.Snapshot) error {
		k := []byte("a")
		v, ok, e := s.GetOrder(snap, s.OrderKey(unsafe.String(&k[0], 1)))
		if e != nil || !ok {
			t.Fatal(ok, e)
		}
		k[0] = 'z'
		row := v.Copy()
		if row.Key != "a" || row.Embedding == nil || *row.Embedding == nil || len(*row.Embedding) != 0 {
			t.Fatal(row)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
func TestDiffCancelAfterYield(t *testing.T) {
	db, _ := database(t)
	a0 := put(t, db, s.Order{Key: "k"})
	b := put(t, db, s.Order{Key: "k", Amount: 2})
	for _, stop := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		for _, e := range s.DiffOrders(ctx, db, a0, b) {
			calls++
			if calls == 1 {
				if e != nil {
					t.Fatal(e)
				}
				cancel()
				if stop {
					break
				}
			} else if !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		}
		cancel()
		if stop && calls != 1 || !stop && calls != 2 {
			t.Fatal(stop, calls)
		}
	}
}

func TestPointReadKeyOutlivesOtherMapping(t *testing.T) {
	db, _ := database(t)
	h := put(t, db, s.Order{Key: "borrowed-key", ID: "old"})
	old, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer old.Close()
	newer := put(t, db, s.Order{Key: "borrowed-key", ID: "new"})
	if _, e = db.Compact(t.Context(), a.RetentionPolicy{}); e != nil {
		t.Fatal(e)
	}
	next, e := db.SnapshotAt(newer)
	if e != nil {
		t.Fatal(e)
	}
	defer next.Close()
	var v s.OrderView
	var copied s.Order
	for row, e := range s.Orders(old).AllowFullScan().Iter() {
		if e != nil {
			t.Fatal(e)
		}
		var ok bool
		v, ok, e = s.GetOrder(next, row.Key())
		if e != nil || !ok {
			t.Fatal(ok, e)
		}
		copied = row.Copy()
		break
	}
	if e = old.Close(); e != nil {
		t.Fatal(e)
	}
	if v.Key() != "borrowed-key" || v.ID() != "new" || copied.Key != "borrowed-key" || copied.ID != "old" {
		t.Fatal("cross-generation key or copied row")
	}
}
