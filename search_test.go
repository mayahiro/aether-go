package aether

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

func directDefinition() SearchDefinition {
	id := uint16(5)
	return SearchDefinition{TableID: 1, IndexedFTS: []uint16{6}, Vector: &VectorDefinition{Field: &id, Metric: "l2", Dimension: 2}}
}
func searchRow(text any, x float64, v []float32) RecordBuilder {
	r := rowValues()
	r.Values[3] = x
	r.Values[6] = text
	if v == nil {
		r.Values[5] = nil
	} else {
		r.Values[5], _ = EncodeVector(v, 2, "l2")
	}
	return r
}
func insertRows(t testing.TB, db *DB, branch string, rows map[string]RecordBuilder) Hash32 {
	t.Helper()
	h, e := db.Update(branch, func(tx WriteTx) error {
		tab, e := tx.Table(1)
		if e != nil {
			return e
		}
		for k, v := range rows {
			if e = tab.Put([]byte(k), v); e != nil {
				return e
			}
		}
		return nil
	})
	requireOK(t, e)
	return h
}
func TestSearchCommitAndProjection(t *testing.T) {
	fs := dst.New(9)
	db := openNamed(t, fs, "data")
	seedTable(t, db)
	_, e := db.Update("main", func(tx WriteTx) error {
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		return c.Delete([]byte("k"))
	})
	requireOK(t, e)
	h := insertRows(t, db, "main", map[string]RecordBuilder{"a": searchRow("東京都", 1<<53, []float32{1, .002}), "b": searchRow("東京 京都", 1, []float32{1, .001}), "\x00\x00a\x00p": searchRow(nil, math.NaN(), nil)})
	target := QueryTarget{Commit: h}
	ctx := t.Context()
	main := QueryTarget{Branch: "main"}
	d := directDefinition()
	requireOK(t, db.RegisterSearchDefinition(d))
	image := fs.Image("data")
	stats := AggregateQuery{Where: []Condition{{Field: 6, Op: ">=", Values: []any{""}}}, Measures: []Measure{{Op: "sum", Field: 3}, {Op: "avg", Field: 3}, {Op: "max", Field: 3}, {Op: "count", Field: 6}, {Op: "count(*)", Field: 0}}}
	before, e := db.Aggregate(ctx, target, 1, stats)
	requireOK(t, e)
	if h != before.Commit || before.Rows[0].Values[0] != float64(1<<53) || before.Rows[0].Values[3] != uint64(2) {
		t.Fatal(before)
	}
	projected, e := db.ProjectColumnar(ctx, main, 1)
	requireOK(t, e)
	if projected != h {
		t.Fatal(projected)
	}
	after, e := db.Aggregate(ctx, target, 1, stats)
	requireOK(t, e)
	if !reflect.DeepEqual(before, after) {
		t.Fatal(before, after)
	}
	for _, tc := range []struct {
		f uint16
		x any
	}{{0, true}, {1, int64(-23)}, {2, uint64(9)}, {3, float64(1)}, {4, int64(-1)}, {5, []byte(nil)}, {6, "東京都"}, {7, Hash32{42}}} {
		rr, e := db.Aggregate(ctx, target, 1, AggregateQuery{Where: []Condition{{Field: tc.f, Op: "=", Values: []any{tc.x}}}, GroupBy: []uint16{tc.f}, Measures: []Measure{{Op: "count(*)", Field: 0}}})
		requireOK(t, e)
		if tc.f != 5 && len(rr.Rows) == 0 {
			t.Fatal(tc, rr)
		}
	}
	f := FTSQuery{Field: 6, Text: "東京都", Mode: "phrase", K: 8}
	hits, e := db.SearchFTS(ctx, target, 1, f)
	requireOK(t, e)
	if len(hits.Hits) != 1 || string(hits.Hits[0].Key) != "a" || hits.Commit != h {
		t.Fatal(hits)
	}
	v := VectorQuery{Vector: []float32{1, 0}, K: 8}
	near, e := db.SearchVector(ctx, target, 1, v)
	requireOK(t, e)
	if len(near.Hits) != 2 || string(near.Hits[0].Key) != "b" {
		t.Fatal(near)
	}
	hybrid, e := db.HybridQuery(ctx, target, 1, HybridQuery{FTS: &f, Vector: &v, K: 1, Window: 1, RequireFTS: true})
	requireOK(t, e)
	if len(hybrid.Hits) != 1 || string(hybrid.Hits[0].Key) != "a" || hybrid.Hits[0].Score != 2./61 {
		t.Fatal(hybrid)
	}
	if !bytes.Equal(image, fs.Image("data")) {
		t.Fatal("query modified main file")
	}
	requireOK(t, db.Branch("past", "main"))
	_, e = db.Update("main", func(tx WriteTx) error {
		tab, e := tx.Table(1)
		if e != nil {
			return e
		}
		return tab.Delete([]byte("a"))
	})
	requireOK(t, e)
	a, e := db.Aggregate(ctx, main, 1, stats)
	requireOK(t, e)
	if a.Rows[0].Values[0] != float64(1) || a.Rows[0].Values[1] != float64(1) || a.Rows[0].Values[2] != float64(1) {
		t.Fatal(a)
	}
	old, e := db.SearchFTS(ctx, QueryTarget{Branch: "past"}, 1, f)
	requireOK(t, e)
	if !reflect.DeepEqual(hits, old) {
		t.Fatal(old)
	}
	hits.Hits[0].Key[0] = 'x'
	if old.Hits[0].Key[0] != 'a' {
		t.Fatal("borrowed key")
	}
}
func TestAggregateExceptionalGroups(t *testing.T) {
	db := openNamed(t, dst.New(4), "db")
	seedTable(t, db)
	ctx := t.Context()
	r := func(n float64, i int64) RecordBuilder {
		v := searchRow(nil, n, nil)
		v.Values[1] = i
		v.Values[2] = uint64(math.MaxUint64)
		return v
	}
	h := insertRows(t, db, "main", map[string]RecordBuilder{"k": r(math.Inf(1), math.MaxInt64), "n": r(math.Inf(-1), 1), "z": r(math.NaN(), 0), "0": r(math.Copysign(0, -1), 0)})
	target := QueryTarget{Commit: h}
	_, e := db.ProjectColumnar(ctx, target, 1)
	requireOK(t, e)
	calc := func(where []Condition, group []uint16, m ...Measure) (AggregateResult, error) {
		return db.Aggregate(ctx, target, 1, AggregateQuery{where, group, m})
	}
	a, e := calc(nil, nil, Measure{Op: "sum", Field: 3}, Measure{Op: "avg", Field: 3}, Measure{Op: "min", Field: 3}, Measure{Op: "max", Field: 3})
	requireOK(t, e)
	v := a.Rows[0].Values
	if math.Float64bits(v[0].(float64)) != 0x7ff8000000000000 || !math.IsNaN(v[1].(float64)) || v[2] != math.Inf(-1) || v[3] != math.Inf(1) {
		t.Fatal(v)
	}
	for _, id := range []uint16{1, 2} {
		_, e = calc(nil, nil, Measure{Op: "sum", Field: id})
		wantErr(t, e, ErrAggregateOverflow)
	}
	a, e = calc(nil, []uint16{3}, Measure{Op: "count(*)", Field: 0})
	requireOK(t, e)
	if len(a.Rows) != 4 || a.Rows[0].Keys[0] != math.Inf(-1) || math.Signbit(a.Rows[1].Keys[0].(float64)) || !math.IsNaN(a.Rows[3].Keys[0].(float64)) {
		t.Fatal(a)
	}
	where := []Condition{{Field: 1, Op: "<", Values: []any{int64(-1)}}}
	a, e = calc(where, nil, Measure{Op: "count(*)", Field: 0}, Measure{Op: "count", Field: 6}, Measure{Op: "sum", Field: 1}, Measure{Op: "min", Field: 6})
	requireOK(t, e)
	if !reflect.DeepEqual(a.Rows[0].Values, []any{uint64(0), uint64(0), nil, nil}) {
		t.Fatal(a)
	}
	a, e = calc(where, []uint16{6}, Measure{Op: "count(*)", Field: 0})
	requireOK(t, e)
	if len(a.Rows) != 0 {
		t.Fatal(a)
	}
}
func TestDefinitionsModelsAndValidation(t *testing.T) {
	ctx := t.Context()
	fs := dst.New(6)
	path := "db"
	db := openNamed(t, fs, path)
	seedTable(t, db)
	raw, e := os.ReadFile("internal/vector/testdata/tiny.aemb")
	requireOK(t, e)
	m, e := NewStaticEmbedder(raw)
	requireOK(t, e)
	hash := m.Hash()
	id := uint16(6)
	d := SearchDefinition{TableID: 1, IndexedFTS: []uint16{6}, Vector: &VectorDefinition{AutoEmbedFromField: &id, ModelID: "ja", ModelHash: hex.EncodeToString(hash[:]), Dimension: 2, Metric: "cosine"}}
	encoded, e := json.Marshal(d)
	requireOK(t, e)
	var restored SearchDefinition
	requireOK(t, json.Unmarshal(encoded, &restored))
	round, e := json.Marshal(restored)
	requireOK(t, e)
	if !bytes.Equal(encoded, round) {
		t.Fatal(string(round))
	}
	for _, bad := range []string{strings.Replace(string(round), "\"version\":1", "\"version\":2", 1), strings.Replace(string(round), "\"dimension\":2", "\"dimension\":0", 1)} {
		if e = json.Unmarshal([]byte(bad), &restored); !errors.Is(e, ErrInvalidSearchDefinition) {
			t.Fatal(e)
		}
	}
	target := QueryTarget{Branch: "main"}
	v := VectorQuery{Text: "東京", K: 2, Definition: &d}
	_, e = db.SearchVector(ctx, target, 1, v)
	wantErr(t, e, ErrModelNotFound)
	requireOK(t, db.RegisterSearchDefinition(d, m))
	d.Vector.Dimension++
	_, e = db.SearchVector(ctx, target, 1, v)
	wantErr(t, e, ErrModelMismatch)
	d.Vector.Dimension--
	v.Text = "unknown"
	_, e = db.SearchVector(ctx, target, 1, v)
	wantErr(t, e, ErrInvalidQuery)
	v.Text = "東京"
	v.Definition = nil
	insertRows(t, db, "main", map[string]RecordBuilder{"a": searchRow("東京", 0, nil), "b": searchRow("未登録", 0, nil)})
	hits, e := db.SearchVector(ctx, target, 1, v)
	requireOK(t, e)
	if len(hits.Hits) != 1 || string(hits.Hits[0].Key) != "a" {
		t.Fatal(hits)
	}
	requireOK(t, db.Close())
	db, e = Open(path, &Options{FS: fs, Models: map[string]*StaticEmbedder{"ja": m}})
	requireOK(t, e)
	defer db.Close()
	v.Definition = &d
	again, e := db.SearchVector(ctx, target, 1, v)
	requireOK(t, e)
	if !reflect.DeepEqual(hits, again) {
		t.Fatal(again)
	}
	for _, tgt := range []QueryTarget{{}, {Branch: "main", Commit: hits.Commit}} {
		_, e = db.ProjectColumnar(ctx, tgt, 1)
		wantErr(t, e, ErrInvalidQuery)
	}
	for _, test := range []HybridQuery{{K: -1}, {K: math.MaxInt}, {K: 5, Window: 1}, {Weights: &[2]float64{}}, {Weights: &[2]float64{1, math.NaN()}}, {Weights: &[2]float64{-1, 1}}} {
		_, e = db.HybridQuery(ctx, target, 1, test)
		wantErr(t, e, ErrInvalidQuery)
	}
	for _, in := range [][]float32{{0, 0}, {1}, {0, float32(math.Inf(1))}} {
		_, e = EncodeVector(in, 2, "cosine")
		wantErr(t, e, ErrInvalidVector)
	}
	_, e = db.Aggregate(ctx, target, 1, AggregateQuery{Where: []Condition{{Field: 1, Op: "=", Values: []any{"invalid"}}}, Measures: []Measure{{Op: "sum", Field: 1}}})
	wantErr(t, e, ErrInvalidQuery)
	_, e = db.ProjectColumnar(ctx, target, 9)
	wantErr(t, e, ErrTableNotFound)
}
func TestPartialSearchRetryAndOffline(t *testing.T) {
	ctx := t.Context()
	src := openNamed(t, dst.New(1), "src")
	seedTable(t, src)
	long := strings.Repeat("a ", 65536)
	key := strings.Repeat("x", MaxKeyBytes-5)
	head := insertRows(t, src, "main", map[string]RecordBuilder{key: searchRow(long, 4, nil)})
	remote := dst.NewRemote()
	_, e := src.Push(ctx, remote, "main", SyncOptions{})
	requireOK(t, e)
	fs := dst.New(3)
	db := openNamed(t, fs, "dst")
	_, e = db.Pull(ctx, remote, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, e)
	requireOK(t, db.Close())
	partial := fs.Image("dst")
	d := directDefinition()
	arg := FTSQuery{Field: 6, Text: "a", K: 1, Definition: &d}
	target := QueryTarget{Commit: head}
	open := func(r Remote) *DB { v, e := Open("dst", &Options{FS: fs, Remote: r}); requireOK(t, e); return v }
	db = open(nil)
	_, e = db.SearchFTS(ctx, target, 1, arg)
	wantErr(t, e, ErrRemoteUnavailable)
	requireOK(t, db.Close())
	db = open(remote)
	hit, e := db.SearchFTS(ctx, target, 1, arg)
	requireOK(t, e)
	if len(hit.Hits) != 1 || string(hit.Hits[0].Key) != key {
		t.Fatal("long key or term count")
	}
	requireOK(t, db.Close())
	fs.Restore("dst", partial)
	db = open(nil)
	defer db.Close()
	again, e := db.SearchFTS(ctx, target, 1, arg)
	requireOK(t, e)
	if !reflect.DeepEqual(hit, again) {
		t.Fatal("offline index")
	}
	arg.Where = []Condition{{Field: 3, Op: "=", Values: []any{float64(4)}}}
	_, e = db.SearchFTS(ctx, target, 1, arg)
	wantErr(t, e, ErrRemoteUnavailable)
}
func TestDerivedEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, nil)
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, db.Close()) })
	if entries, err := db.DerivedEntries(); err == nil || entries != nil {
		t.Fatal("absent sidecar", entries, err)
	}
	if _, err := os.Stat(path + ".derived"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("sidecar created by inspection", err)
	}

	head := seedTable(t, db)
	_, err = db.ProjectColumnar(t.Context(), QueryTarget{Commit: head}, 1)
	requireOK(t, err)
	schema, err := SchemaDigest(typedSchema())
	requireOK(t, err)
	keys, err := DerivedIndexKeys(head, schema, 1, nil)
	requireOK(t, err)
	key := keys["columnar"]
	entries, err := db.DerivedEntries()
	requireOK(t, err)
	if len(entries) != 1 || entries[key] != head {
		t.Fatalf("index %x at commit %x: got %v", key, head, entries)
	}
	delete(entries, key)
	again, err := db.DerivedEntries()
	requireOK(t, err)
	if again[key] != head {
		t.Fatal("editing the returned map changed the index listing")
	}
}

func TestSearchLifecycle(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	db, e := Open(path, nil)
	requireOK(t, e)
	seedTable(t, db)
	d := directDefinition()
	requireOK(t, db.RegisterSearchDefinition(d))
	h := insertRows(t, db, "main", map[string]RecordBuilder{"a": searchRow("東京都", 0, nil)})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				r, e := db.SearchFTS(ctx, QueryTarget{Commit: h}, 1, FTSQuery{Field: 6, Text: "都", K: 2})
				if e != nil || len(r.Hits) != 1 {
					t.Error(e, r)
					return
				}
			}
		}()
	}
	_, e = db.Compact(ctx, RetentionPolicy{})
	requireOK(t, e)
	wg.Wait()
	requireOK(t, db.Close())
	db, e = Open(path, &Options{SearchDefinitions: []SearchDefinition{d}})
	requireOK(t, e)
	defer db.Close()
	r, e := db.SearchFTS(ctx, QueryTarget{Commit: h}, 1, FTSQuery{Field: 6, Text: "都", K: 2})
	requireOK(t, e)
	if len(r.Hits) != 1 {
		t.Fatal(r)
	}
}
func TestRRFTopOutsideFirstAndLinear(t *testing.T) {
	db := openNamed(t, dst.New(3), "db")
	seedTable(t, db)
	d := directDefinition()
	requireOK(t, db.RegisterSearchDefinition(d))
	rows := map[string]RecordBuilder{"k": searchRow(nil, 0, nil)}
	for i, k := range []string{"A", "C", "D", "B"} {
		rows[k] = searchRow(strings.Repeat("東京 ", 4-i)+strings.Repeat("大阪 ", i), 0, []float32{map[string]float32{"B": 0, "C": 1, "D": 2, "A": 3}[k], 0})
	}
	h := insertRows(t, db, "main", rows)
	arg := HybridQuery{K: 1, FTS: &FTSQuery{Text: "東京", Field: 6}, Vector: &VectorQuery{Vector: []float32{0, 0}}}
	ctx := t.Context()
	r, e := db.HybridQuery(ctx, QueryTarget{Commit: h}, 1, arg)
	requireOK(t, e)
	if len(r.Hits) != 1 || string(r.Hits[0].Key) != "C" || r.Hits[0].Score != 2./62 {
		t.Fatal(r)
	}
	arg.Window = 1
	r, e = db.HybridQuery(ctx, QueryTarget{Commit: h}, 1, arg)
	requireOK(t, e)
	if string(r.Hits[0].Key) != "A" {
		t.Fatal(r)
	}
	arg.K = 4
	arg.Window = 4
	arg.Fusion = "linear"
	arg.Weights = &[2]float64{0, 1}
	r, e = db.HybridQuery(ctx, QueryTarget{Commit: h}, 1, arg)
	requireOK(t, e)
	var keys []string
	for _, h := range r.Hits {
		keys = append(keys, string(h.Key))
	}
	if !slices.Equal(keys, []string{"B", "C", "D", "A"}) {
		t.Fatal(r)
	}
}
