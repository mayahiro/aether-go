package store_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	a "github.com/mayahiro/aether-go"
	s "github.com/mayahiro/aether-go/examples/orders"
)

func database(t testing.TB) (*a.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "orders")
	db, e := a.Open(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	if _, e = s.MigrateSchema(t.Context(), db, "main"); e != nil {
		t.Fatal(e)
	}
	return db, path
}
func put(t testing.TB, db *a.DB, rows ...s.Order) a.Hash32 {
	t.Helper()
	h, e := db.Update("main", func(tx a.WriteTx) error {
		for _, row := range rows {
			if e := s.PutOrder(tx, row); e != nil {
				return e
			}
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	return h
}

type wrapped struct{ a.Snapshot }

func TestReadOnlyGenerated(t *testing.T) {
	db, path := database(t)
	h := put(t, db, s.Order{Key: "k", Amount: 19})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := a.OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := r.SnapshotAt(h)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	v, ok, err := s.GetOrder(snap, "k")
	if err != nil || !ok || v.Amount() != 19 {
		t.Fatal(v, ok, err)
	}
	n, err := s.Orders(snap).Desc().Count()
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestBorrowedQuery(t *testing.T) {
	db, path := database(t)
	text := "東京"
	v, _ := a.EncodeVector([]float32{1, 0}, 2, "cosine")
	h := put(t, db, s.Order{Key: "a", ID: "z", Amount: 10, Note: &text, Embedding: &v})
	snap, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	put(t, db, s.Order{Key: "b", ID: "a", Amount: 20})
	if _, e = db.Compact(t.Context(), a.RetentionPolicy{}); e != nil {
		t.Fatal(e)
	}
	test := func(reader a.Snapshot) {
		keys := []s.OrderKey{}
		for v, err := range s.Orders(reader).Filter(s.OrderPrimaryKey.GE("a"), s.OrderFieldAmount.GE(0)).Where(func(v s.OrderView) bool { return v.Amount() < 20 }).Iter() {
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, v.Key())
		}
		if !slices.Equal(keys, []s.OrderKey{"a"}) {
			t.Fatal(keys)
		}
		n, e := s.Orders(reader).Filter(s.OrderFieldID.EQ("z")).Count()
		if n != 1 || e != nil {
			t.Fatal(n, e)
		}
		n, e = s.Orders(reader).Filter(s.OrderPrimaryKey.EQ("z")).Count()
		if n != 0 || e != nil {
			t.Fatal(n, e)
		}
		sum, e := s.Orders(reader).Sum(s.OrderFieldAmount)
		if sum != int64(10) || e != nil {
			t.Fatal(sum, e)
		}
		q := s.Orders(reader).MatchFTS(s.OrderFieldNote, "東京").NearVector(s.OrderFieldEmbedding, []float32{1, 0})
		for i, plan := range []a.TypedQuery[s.OrderView]{
			q,
			q.Filter(s.OrderFieldAmount.EQ(10)),
			q.Filter(s.OrderPrimaryKey.EQ("a")),
			q.Where(func(v s.OrderView) bool { return v.Amount() == 10 }),
		} {
			list, e := plan.Search()
			if e != nil || list.Commit != h || len(list.Hits) != 1 || string(list.Hits[0].Key) != "a" {
				t.Fatal(i, list, e)
			}
		}
	}
	test(snap)
	test(wrapped{snap})
	if e = db.View("main", func(cur a.Snapshot) error {
		n, e := s.Orders(cur).Count()
		if n != 2 {
			t.Fatal(n)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	before, e := os.ReadFile(path + ".derived")
	if e != nil {
		t.Fatal(e)
	}
	test(snap)
	test(wrapped{snap})
	after, e := os.ReadFile(path + ".derived")
	if e != nil || string(before) != string(after) {
		t.Fatal("changed derived bytes", e)
	}
	snap.Close()
	_, e = s.Orders(snap).Count()
	if !errors.Is(e, a.ErrClosed) {
		t.Fatal(e)
	}
}

func TestRangeAndEvaluation(t *testing.T) {
	db, _ := database(t)
	maxKey := s.OrderKey(strings.Repeat("\xff", 2043))
	keys := []s.OrderKey{"\x00", "a", "a\x00", "a\xff", "b", maxKey}
	var orders []s.Order
	for i, k := range keys {
		orders = append(orders, s.Order{Key: k, ID: "z", Amount: int64(i)})
	}
	h := put(t, db, orders...)
	r, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	for i, k := range keys {
		for _, c := range []struct {
			p    a.Predicate[s.OrderView]
			want int
		}{{s.OrderPrimaryKey.LT(k), i}, {s.OrderPrimaryKey.LE(k), i + 1}, {s.OrderPrimaryKey.GT(k), len(keys) - i - 1}, {s.OrderPrimaryKey.GE(k), len(keys) - i}, {s.OrderPrimaryKey.EQ(k), 1}} {
			n, e := s.Orders(r).Filter(c.p).Count()
			if e != nil || int(n) != c.want {
				t.Fatal(i, c.want, n, e)
			}
		}
	}
	for _, k := range []s.OrderKey{"", maxKey + "x"} {
		_, e := s.Orders(r).Filter(s.OrderPrimaryKey.EQ(k)).Count()
		if !errors.Is(e, a.ErrInvalidRecord) {
			t.Fatal(e)
		}
	}
	var seen []int64
	for _, e := range s.Orders(r).AllowFullScan().Where(func(v s.OrderView) bool { seen = append(seen, v.Amount()); return v.Amount() > 0 }).Where(func(v s.OrderView) bool { seen = append(seen, 100+v.Amount()); return true }).Iter() {
		if e != nil {
			t.Fatal(e)
		}
		break
	}
	if !slices.Equal(seen, []int64{0, 1, 101}) {
		t.Fatal(seen)
	}
	_, e = db.Update("main", func(tx a.WriteTx) error {
		if e := s.DeleteOrder(tx, "a"); e != nil {
			return e
		}
		n, e := s.OrdersTx(tx).AllowFullScan().Count()
		if n != 5 {
			t.Fatal(n)
		}
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, e = s.Orders(r, a.WithQueryContext(ctx)).Count()
	if !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
func TestEligibleRanking(t *testing.T) {
	db, _ := database(t)
	note := "東京"
	v, _ := a.EncodeVector([]float32{1, 0}, 2, "cosine")
	w, _ := a.EncodeVector([]float32{0, 1}, 2, "cosine")
	h := put(t, db, s.Order{Key: "a", Amount: 1, Note: &note, Embedding: &v}, s.Order{Key: "b", Amount: 5, Note: &note, Embedding: &w}, s.Order{Key: "c", Amount: 7, Embedding: &v})
	snap, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	q := s.Orders(snap).Filter(s.OrderFieldAmount.Between(2, 8)).MatchFTS(s.OrderFieldNote, "東京").NearVector(s.OrderFieldEmbedding, []float32{1, 0})
	r, e := q.TopK(1).Search()
	if e != nil || len(r.Hits) != 1 || string(r.Hits[0].Key) != "b" {
		t.Fatal(r, e)
	}
	var visited []s.OrderKey
	filtered, e := s.Orders(snap).AllowFullScan().Where(func(row s.OrderView) bool {
		visited = append(visited, row.Key())
		return row.Amount() >= 5
	}).MatchFTS(s.OrderFieldNote, "東京").NearVector(s.OrderFieldEmbedding, []float32{1, 0}).TopK(1).Search()
	if e != nil || !slices.Equal(visited, []s.OrderKey{"a", "b", "c"}) || !reflect.DeepEqual(filtered, r) {
		t.Fatal(filtered, visited, e)
	}
	r, e = q.RequireFTS(false).Fusion("linear").Weights(0, 1).Window(2).TopK(1).Search()
	if e != nil || len(r.Hits) != 1 || string(r.Hits[0].Key) != "c" {
		t.Fatal(r, e)
	}
	h = put(t, db, s.Order{Key: "d", Note: &note, Embedding: &w}, s.Order{Key: "e", Note: &note, Embedding: &v})
	tied, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer tied.Close()
	r, e = s.Orders(tied).Filter(s.OrderPrimaryKey.GE("d")).MatchFTS(s.OrderFieldNote, "東京").NearVector(s.OrderFieldEmbedding, []float32{1, 0}).Exact().TopK(2).Search()
	score := float64(1)/61 + float64(1)/62
	if e != nil || len(r.Hits) != 2 || string(r.Hits[0].Key) != "d" || string(r.Hits[1].Key) != "e" || r.Hits[0].Score != score || r.Hits[1].Score != score {
		t.Fatal("RRF tie", r, e)
	}
}
func BenchmarkGenerated(b *testing.B) {
	db, _ := database(b)
	h, e := db.Update("main", func(tx a.WriteTx) error {
		for i := range 65536 {
			if err := s.PutOrder(tx, s.Order{Key: s.OrderKey(fmt.Sprintf("%08x", i)), Amount: int64(i % 32)}); err != nil {
				return err
			}
		}
		return nil
	})
	if e != nil {
		b.Fatal(e)
	}
	snap, e := db.SnapshotAt(h)
	if e != nil {
		b.Fatal(e)
	}
	defer snap.Close()
	row, ok, e := s.GetOrder(snap, "00004004")
	if e != nil || !ok {
		b.Fatal(e)
	}
	bounded := s.Orders(snap).Filter(s.OrderPrimaryKey.GE("00004000"), s.OrderPrimaryKey.LT("00004400"))
	visited := 0
	for v, err := range bounded.Iter() {
		i := 0x4000 + visited
		if err != nil || string(v.Key()) != fmt.Sprintf("%08x", i) || v.Amount() != int64(i%32) {
			b.Fatal("range", visited, err)
		}
		visited++
	}
	tested, selected := 0, 0
	for v, err := range bounded.Filter(s.OrderFieldAmount.GE(8)).Where(func(v s.OrderView) bool {
		tested++
		return v.Amount() < 24
	}).Iter() {
		i := 0x4000 + selected/16*32 + 8 + selected%16
		if err != nil || string(v.Key()) != fmt.Sprintf("%08x", i) {
			b.Fatal("selection", selected, err)
		}
		selected++
	}
	if visited != 1024 || tested != 768 || selected != 512 {
		b.Fatal(visited, tested, selected)
	}
	seq := s.Orders(snap).Filter(s.OrderPrimaryKey.GE("00004000"), s.OrderPrimaryKey.LT("00004400")).Filter(s.OrderFieldAmount.GE(8)).Where(func(v s.OrderView) bool { return v.Amount() < 24 }).Iter()
	matched := 0
	for v, err := range seq {
		i := 0x4000 + matched/16*32 + 8 + matched%16
		if err != nil || string(v.Key()) != fmt.Sprintf("%08x", i) || v.Amount() != int64(i%32) {
			b.Fatal("pure selection", matched, err)
		}
		matched++
	}
	if matched != selected {
		b.Fatal("pure selection count", matched, selected)
	}
	b.Run("Getter", func(b *testing.B) {
		for b.Loop() {
			if row.Amount() != 4 || row.Key() != "00004004" {
				b.Fatal(row)
			}
		}
	})

	b.Run("Construct", func(b *testing.B) {
		for b.Loop() {
			n := 0
			for _, e := range s.Orders(snap).Filter(s.OrderPrimaryKey.GE("00004000"), s.OrderPrimaryKey.LT("00004400")).Filter(s.OrderFieldAmount.GE(8)).Where(func(v s.OrderView) bool { return v.Amount() < 24 }).Iter() {
				if e != nil {
					b.Fatal(e)
				}
				n++
			}
			if n != 512 {
				b.Fatal(n)
			}
		}
	})
	b.Run("Desc", func(b *testing.B) {
		for b.Loop() {
			n := 0
			for _, e := range s.Orders(snap).Filter(s.OrderPrimaryKey.GE("00004000"), s.OrderPrimaryKey.LT("00004400")).Filter(s.OrderFieldAmount.GE(8)).Where(func(v s.OrderView) bool { return v.Amount() < 24 }).Desc().Iter() {
				if e != nil {
					b.Fatal(e)
				}
				n++
			}
			if n != 512 {
				b.Fatal(n)
			}
		}
	})
	b.Run("Bound", func(b *testing.B) {
		for b.Loop() {
			n := 0
			for _, e := range seq {
				if e != nil {
					b.Fatal(e)
				}
				n++
			}
			if n != 512 {
				b.Fatal(n)
			}
		}
	})
}

func TestPureAndEffectfulWhereOrder(t *testing.T) {
	db, _ := database(t)
	h := put(t, db, s.Order{Key: "a", Amount: 1}, s.Order{Key: "b", Amount: 4}, s.Order{Key: "c", Amount: 8})
	snap, e := db.SnapshotAt(h)
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	var seen []int64
	const floor = 3
	for v, e := range s.Orders(snap).AllowFullScan().Where(func(v s.OrderView) bool { seen = append(seen, v.Amount()); return true }).Where(func(v s.OrderView) bool { return v.Amount() >= floor && v.Amount() < 8 }).Iter() {
		if e != nil || v.Key() != "b" {
			t.Fatal(v, e)
		}
		break
	}
	if !slices.Equal(seen, []int64{1, 4}) {
		t.Fatal(seen)
	}
}

func TestInt64Iteration(t *testing.T) {
	db, _ := database(t)
	values := []int64{math.MinInt64, -5, -1, 0, 2, 5, math.MaxInt64}
	var rows []s.Order
	for i, v := range values {
		rows = append(rows, s.Order{Key: s.OrderKey(string(rune('a' + i))), Amount: v})
	}
	h := put(t, db, rows...)
	snap, err := db.SnapshotAt(h)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	base := s.Orders(snap).Filter(s.OrderPrimaryKey.GE("a"))
	field := s.OrderFieldAmount
	check := func(seq iter.Seq2[s.OrderView, error], want []int64) {
		t.Helper()
		var got []int64
		for v, err := range seq {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, v.Amount())
		}
		if !slices.Equal(got, want) {
			t.Fatalf("amounts %v, want %v", got, want)
		}
	}
	for _, tc := range []struct {
		filter, predicate a.Predicate[s.OrderView]
		want              []int64
	}{
		{field.GE(math.MinInt64), field.LE(math.MaxInt64), values},
		{field.GT(math.MinInt64), field.LT(math.MaxInt64), values[1:6]},
		{field.LE(-1), field.GE(-5), values[1:3]},
		{field.GE(-5), field.EQ(-5), values[1:2]},
		{field.EQ(math.MaxInt64), field.GT(5), values[6:]},
		{field.GT(math.MaxInt64), field.GE(0), nil},
		{field.LT(0), field.LT(math.MinInt64), nil},
		{field.EQ(2), field.EQ(5), nil},
	} {
		check(base.Filter(tc.filter).FusedWhere(tc.predicate).FusedIter(), tc.want)
	}
	const floor = 5
	q := base.Filter(field.GE(-5), field.LT(5))
	check(q.Where(func(v s.OrderView) bool { return v.Amount() >= -floor && v.Amount() < +2 }).Iter(), values[1:4])
	check(q.Where(func(v s.OrderView) bool { return v.ID() == "" }).Iter(), values[1:5])
	check(q.Where(func(v s.OrderView) bool { return v.Amount() >= -5 }).Desc().Iter(), []int64{2, 0, -1, -5})
	var descending []int64
	for _, e := range q.Desc().Where(func(v s.OrderView) bool { descending = append(descending, v.Amount()); return true }).Iter() {
		if e != nil {
			t.Fatal(e)
		}
		break
	}
	if !slices.Equal(descending, []int64{2}) {
		t.Fatal(descending)
	}
	n, e := q.Desc().Count()
	if n != 4 || e != nil {
		t.Fatal(n, e)
	}
	if _, e := q.Desc().MatchFTS(s.OrderFieldNote, "x").Search(); !errors.Is(e, a.ErrInvalidQuery) {
		t.Fatal(e)
	}
	if _, e := q.NearVector(s.OrderFieldEmbedding, []float32{1, 0}).Desc().Search(); !errors.Is(e, a.ErrInvalidQuery) {
		t.Fatal(e)
	}

	var effects []int64
	check(q.Where(func(v s.OrderView) bool { return v.Amount() >= 0 }).Where(func(v s.OrderView) bool {
		effects = append(effects, v.Amount())
		return v.Amount() == 2
	}).Iter(), values[4:5])
	if !slices.Equal(effects, values[3:5]) {
		t.Fatal(effects)
	}
}

func TestIterationCancelAndBreak(t *testing.T) {
	db, _ := database(t)
	h := put(t, db, s.Order{Key: "a", Amount: 1})
	snap, err := db.SnapshotAt(h)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	for _, stop := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		q := s.Orders(snap, a.WithQueryContext(ctx)).Filter(s.OrderPrimaryKey.GE("a"), s.OrderFieldAmount.GE(0))
		seq := q.Where(func(v s.OrderView) bool { return v.Amount() < 2 }).Iter()
		n, errs := 0, 0
		for v, err := range seq {
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				errs++
				continue
			}
			n++
			if v.Key() != "a" {
				t.Fatal(v.Key())
			}
			cancel()
			if stop {
				break
			}
		}
		cancel()
		if n != 1 || stop && errs != 0 || !stop && errs != 1 {
			t.Fatal(stop, n, errs)
		}
	}
	q := s.Orders(snap).Filter(s.OrderPrimaryKey.GE("a"), s.OrderFieldAmount.GE(0))
	seq := q.Where(func(v s.OrderView) bool { return v.Amount() < 2 }).Iter()
	snap.Close()
	seen := 0
	for _, err := range seq {
		if !errors.Is(err, a.ErrClosed) {
			t.Fatal(err)
		}
		seen++
	}
	if seen != 1 {
		t.Fatal(seen)
	}
}
