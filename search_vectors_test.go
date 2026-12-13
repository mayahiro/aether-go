package aether

import (
	"math"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/fts"
)

func TestSearchRankingVectors(t *testing.T) {
	var fixture struct {
		Version int
		Tokens  []struct {
			Input, Normalized string
			Document, Query   []fts.Token
		}
		Documents []struct {
			Key, Text string
			Vector    []float32
		}
		Text, Mode string
		Vector     []float32
		Weights    [2]float64
		BM25       []fts.Hit
		Rankings   []struct {
			Metric               string
			Vectors, RRF, Linear []fts.Hit
		}
	}
	readFixture(t, "search_ranking_v1", &fixture)
	if fixture.Version != 1 || len(fixture.Tokens) != 4 || len(fixture.Rankings) != 3 || len(fixture.Documents) == 0 {
		t.Fatal("incomplete search vectors")
	}
	for _, tc := range fixture.Tokens {
		normal := fts.Normalize(tc.Input)
		if normal != tc.Normalized {
			t.Fatalf("normalize %q: %q", tc.Input, normal)
		}
		for query, want := range map[bool][]fts.Token{false: tc.Document, true: tc.Query} {
			var tokens []fts.Token
			fts.Tokens(normal, query, func(token fts.Token) { tokens = append(tokens, token) })
			if !slices.Equal(tokens, want) {
				t.Fatalf("%q query=%t: %v, want %v", tc.Input, query, tokens, want)
			}
		}
	}
	db := openNamed(t, dst.New(1), "db")
	_, err := db.Update("main", func(tx WriteTx) error { return tx.SetSchema(typedSchema()) })
	requireOK(t, err)
	rows := map[string]RecordBuilder{}
	for _, doc := range fixture.Documents {
		rows[doc.Key] = searchRow(doc.Text, 0, doc.Vector)
	}
	h := insertRows(t, db, "main", rows)
	target := QueryTarget{Commit: h}
	k := len(rows)
	check := func(t *testing.T, label string, got SearchResult, want []fts.Hit) {
		t.Helper()
		if got.Commit != h || len(got.Hits) != len(want) {
			t.Fatal(label, got, want)
		}
		for i, hit := range got.Hits {
			if string(hit.Key) != want[i].Key || math.Float64bits(hit.Score) != math.Float64bits(want[i].Score) {
				t.Fatalf("%s rank %d: %s %.17g, want %s %.17g", label, i, hit.Key, hit.Score, want[i].Key, want[i].Score)
			}
		}
	}
	for _, tc := range fixture.Rankings {
		t.Run(tc.Metric, func(t *testing.T) {
			ctx := t.Context()
			d := directDefinition()
			d.Vector.Metric = tc.Metric
			f := FTSQuery{Field: 6, Text: fixture.Text, Mode: fixture.Mode, K: k, Definition: &d}
			v := VectorQuery{Vector: fixture.Vector, K: k, Definition: &d, Exact: true}
			text, err := db.SearchFTS(ctx, target, 1, f)
			requireOK(t, err)
			check(t, "bm25", text, fixture.BM25)
			near, err := db.SearchVector(ctx, target, 1, v)
			requireOK(t, err)
			check(t, tc.Metric, near, tc.Vectors)
			for mode, want := range map[string][]fts.Hit{"rrf": tc.RRF, "linear": tc.Linear} {
				arg := HybridQuery{FTS: &f, Vector: &v, K: k, Fusion: mode, Weights: &fixture.Weights}
				results, err := db.HybridQuery(ctx, target, 1, arg)
				requireOK(t, err)
				check(t, mode, results, want)
			}
		})
	}
}
