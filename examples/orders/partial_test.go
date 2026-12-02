package store_test

import (
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"

	a "github.com/mayahiro/aether-go"
	s "github.com/mayahiro/aether-go/examples/orders"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestPartialKeyRange(t *testing.T) {
	src, _ := database(t)
	put(t, src, s.Order{Key: "a", Amount: 1}, s.Order{Key: "z", ID: strings.Repeat("z", 32<<10)})
	remote := dst.NewRemote()
	if _, e := src.Push(t.Context(), remote, "main", a.SyncOptions{}); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "db")
	db, e := a.Open(path, &a.Options{FormatVersion: 2})
	if e != nil {
		t.Fatal(e)
	}
	r, e := db.Pull(t.Context(), remote, "main", a.SyncOptions{Mode: a.SyncPartial})
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	db, e = a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	snap, e := db.SnapshotAt(r.LocalHead)
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	c, e := snap.Table(1)
	if e != nil {
		t.Fatal(e)
	}
	e = c.Scan([]byte("a"), []byte("z"), func(k []byte, _ a.RecordView) bool {
		if string(k) != "a" {
			t.Fatal(k)
		}
		return true
	})
	if e != nil {
		t.Fatal(e)
	}
	e = c.Scan([]byte("z"), nil, func([]byte, a.RecordView) bool { return true })
	if !errors.Is(e, a.ErrRemoteUnavailable) {
		t.Fatal("missing test edge", e)
	}
	for _, reader := range []a.Snapshot{snap, wrapped{snap}} {
		n, e := s.Orders(reader).Filter(s.OrderPrimaryKey.GE("a"), s.OrderPrimaryKey.LT("z")).Count()
		if n != 1 || e != nil {
			t.Fatal("touched out-of-range edge", n, e)
		}
		q := s.Orders(reader).Filter(s.OrderPrimaryKey.GE("a"), s.OrderFieldAmount.GE(0))
		seen := 0
		for v, err := range q.Where(func(v s.OrderView) bool { return v.Amount() >= 0 }).Iter() {
			if seen == 0 {
				if err != nil || v.Key() != "a" {
					t.Fatal("first local row", v, err)
				}
			} else if !errors.Is(err, a.ErrRemoteUnavailable) {
				t.Fatal("missing in-range edge", err)
			}
			seen++
		}
		if seen != 2 {
			t.Fatal("missing result or read error", seen)
		}
		seen = 0
		for _, err := range q.Where(func(v s.OrderView) bool { return v.Amount() < 0 }).Iter() {
			if !errors.Is(err, a.ErrRemoteUnavailable) {
				t.Fatal("contradictory filters hid a read error", err)
			}
			seen++
		}
		if seen != 1 {
			t.Fatal("expected one read error", seen)
		}
	}
}
func TestAggregatePaths(t *testing.T) {
	db, _ := database(t)
	h := put(t, db, s.Order{Key: "a", Amount: math.MaxInt64}, s.Order{Key: "b", Amount: 1})
	snap, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	for stage := range 3 {
		if stage == 1 {
			if _, e = db.ProjectColumnar(t.Context(), a.QueryTarget{Commit: h}, 1); e != nil {
				t.Fatal(e)
			}
		}
		if stage == 2 {
			h = put(t, db, s.Order{Key: "c", Amount: -2})
			other, e := db.SnapshotAt(h)
			if e != nil {
				t.Fatal(e)
			}
			defer other.Close()
			snap = other
		}
		q := s.Orders(snap)
		value, e := q.Sum(s.OrderFieldAmount)
		if stage < 2 && !errors.Is(e, a.ErrAggregateOverflow) || stage == 2 && (e != nil || value != int64(math.MaxInt64-1)) {
			t.Fatal(stage, value, e)
		}
		n, e := q.Filter(s.OrderFieldNote.IsNull()).Count()
		if e != nil || n != uint64(2+stage/2) {
			t.Fatal(n, e)
		}
		value, e = q.Filter(s.OrderPrimaryKey.EQ("absent")).Avg(s.OrderFieldAmount)
		if e != nil || value != nil {
			t.Fatal(value, e)
		}
		value, e = q.Filter(s.OrderFieldAmount.In(1, 2)).Min(s.OrderFieldAmount)
		if e != nil || value != int64(1) {
			t.Fatal(value, e)
		}
	}
}
