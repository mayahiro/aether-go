package aether

import (
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

func TestGraphDeltaAcrossBranchesAndRebuild(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	d := directDefinition()
	opts := &Options{FormatVersion: 2, SearchDefinitions: []SearchDefinition{d}}
	db, e := Open(path, opts)
	requireOK(t, e)
	seedTable(t, db)
	rows := map[string]RecordBuilder{"k": searchRow(nil, 0, nil)}
	for i := range 80 {
		rows[fmt.Sprintf("%03d", i)] = searchRow("東京", 0, []float32{float32(i), 1})
	}
	base := insertRows(t, db, "main", rows)
	requireOK(t, db.Branch("old", "main"))
	query := VectorQuery{K: 4, Vector: []float32{0, 1}}
	head := QueryTarget{Branch: "main"}
	before, e := db.SearchVector(t.Context(), head, 1, query)
	requireOK(t, e)
	updated, e := db.Update("main", func(tx WriteTx) error {
		c, e := tx.Table(1)
		if e != nil {
			return e
		}
		if e = c.Delete([]byte("000")); e != nil {
			return e
		}
		return c.Put([]byte("001"), searchRow("京都", 2, []float32{100, 1}))
	})
	requireOK(t, e)
	after, e := db.SearchVector(t.Context(), head, 1, query)
	requireOK(t, e)
	if after.Commit != updated || string(after.Hits[0].Key) != "002" {
		t.Fatal(after)
	}
	other := insertRows(t, db, "old", map[string]RecordBuilder{"001": searchRow("京都", 0, []float32{.25, 1})})
	r, e := db.SearchVector(t.Context(), QueryTarget{Commit: other}, 1, query)
	requireOK(t, e)
	if string(r.Hits[0].Key) != "000" || string(r.Hits[1].Key) != "001" || r.Hits[1].Score != .0625 {
		t.Fatal(r)
	}
	old, e := db.SearchVector(t.Context(), QueryTarget{Commit: base}, 1, query)
	requireOK(t, e)
	if !reflect.DeepEqual(old, before) {
		t.Fatal(old)
	}
	fq := FTSQuery{K: 80, Field: 6, Text: "東京"}
	full, e := db.SearchFTS(t.Context(), head, 1, fq)
	requireOK(t, e)
	requireOK(t, db.Close())
	requireOK(t, os.Remove(path+".derived"))
	db, e = Open(path, opts)
	requireOK(t, e)
	defer db.Close()
	rebuilt, e := db.SearchVector(t.Context(), head, 1, query)
	requireOK(t, e)
	same, e := db.SearchFTS(t.Context(), head, 1, fq)
	requireOK(t, e)
	if !reflect.DeepEqual(after, rebuilt) || !reflect.DeepEqual(full, same) {
		t.Fatal("reconstruction changed rankings")
	}
}
func TestModelContentChange(t *testing.T) {
	db := openV2(t, dst.New(7), "data")
	seedTable(t, db)
	raw, e := os.ReadFile("internal/vector/testdata/tiny.aemb")
	requireOK(t, e)
	m, e := NewStaticEmbedder(raw)
	requireOK(t, e)
	id := uint16(6)
	h := m.Hash()
	d := SearchDefinition{TableID: 1, Vector: &VectorDefinition{AutoEmbedFromField: &id, Dimension: 2, Metric: "dot", ModelID: "same", ModelHash: hex.EncodeToString(h[:])}}
	requireOK(t, db.RegisterSearchDefinition(d, m))
	insertRows(t, db, "main", map[string]RecordBuilder{"a": searchRow("a", 0, nil), "b": searchRow("東", 0, nil)})
	q := VectorQuery{K: 2, Vector: []float32{1, 0}}
	target := QueryTarget{Branch: "main"}
	first, e := db.SearchVector(t.Context(), target, 1, q)
	requireOK(t, e)
	changed := slices.Clone(raw)
	changed[57] = 0
	changed[58] = 1
	m2, e := NewStaticEmbedder(changed)
	requireOK(t, e)
	wantErr(t, db.RegisterSearchDefinition(d, m2), ErrModelMismatch)
	h = m2.Hash()
	d.Vector.ModelHash = hex.EncodeToString(h[:])
	requireOK(t, db.RegisterSearchDefinition(d, m2))
	second, e := db.SearchVector(t.Context(), target, 1, q)
	requireOK(t, e)
	if first.Hits[0].Score != 1 || second.Hits[0].Score != 0 {
		t.Fatal(first, second)
	}
}

func TestHybridInheritedEligibility(t *testing.T) {
	db := openV2(t, dst.New(3), "db")
	seedTable(t, db)
	target := QueryTarget{Commit: insertRows(t, db, "main", map[string]RecordBuilder{"k": searchRow("京都", 1, []float32{1, 0}), "x": searchRow("京都", 9, []float32{1, 0})})}
	d := directDefinition()
	arg := HybridQuery{K: 2, FTS: &FTSQuery{Field: 6, Text: "京都", Definition: &d, Where: []Condition{{Field: 3, Op: "=", Values: []any{float64(1)}}}}, Vector: &VectorQuery{Vector: []float32{1, 0}}}
	got, e := db.HybridQuery(t.Context(), target, 1, arg)
	requireOK(t, e)
	if len(got.Hits) != 1 || string(got.Hits[0].Key) != "k" {
		t.Fatal(got)
	}
	bad := d
	bad.IndexedFTS = nil
	arg.Vector.Definition = &bad
	_, e = db.HybridQuery(t.Context(), target, 1, arg)
	wantErr(t, e, ErrInvalidSearchDefinition)
}
