package aether

import (
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
)

func typedSearch(s Snapshot) TypedQuery[string] {
	d := directDefinition()
	return TypedRows(s, &typedSchema().Tables[0], func(k string, _ RecordView) string { return k }, &d)
}

func searchCloseQuery(t *testing.T, db *DB, mode string) (Snapshot, TypedQuery[string]) {
	t.Helper()
	seedTable(t, db)
	h := insertRows(t, db, "main", map[string]RecordBuilder{
		"k": searchRow("東京", 1, []float32{1, 0}),
		"l": searchRow("東京", 2, []float32{0, 1}),
	})
	s, err := db.SnapshotAt(h)
	requireOK(t, err)
	q := typedSearch(s)
	if mode != "vector" {
		q = q.MatchFTS(Field[string, string](6), "東京")
	}
	if mode != "fts" {
		q = q.NearVector(Field[string, []byte](5), []float32{1, 0})
	}
	return s, q
}

func TestSearchWhereClosesDatabase(t *testing.T) {
	for _, mode := range []string{"fts", "vector", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			db, err := Open("db", &Options{FS: dst.New(1)})
			requireOK(t, err)
			s, q := searchCloseQuery(t, db, mode)
			var closeErr error
			calls := 0
			closing := q.Where(func(k string) bool {
				calls++
				if calls == 1 {
					closeErr = db.Close()
				}
				return k == "l"
			})
			var result SearchResult
			done := make(chan error, 1)
			go func() {
				var err error
				result, err = closing.Search()
				done <- err
			}()
			err = await(t, done)
			defer s.Close()
			requireOK(t, closeErr)
			if err != nil || calls != 2 || result.Commit != s.CommitHash() || len(result.Hits) != 1 || string(result.Hits[0].Key) != "l" {
				t.Errorf("close during search: calls=%d result=%v err=%v", calls, result, err)
			}
			for _, tc := range []struct {
				name string
				plan TypedQuery[string]
				want []string
			}{
				{"all", q, []string{"k", "l"}},
				{"field", q.Filter(Field[string, float64](3).EQ(2)), []string{"l"}},
				{"key", q.Filter(PrimaryKey[string, string](0).EQ("l")), []string{"l"}},
				{"where", q.Where(func(k string) bool { return k == "l" }), []string{"l"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got, err := tc.plan.Search()
					requireOK(t, err)
					if got.Commit != s.CommitHash() || len(got.Hits) != len(tc.want) {
						t.Fatal(got)
					}
					for i, key := range tc.want {
						if string(got.Hits[i].Key) != key {
							t.Fatal(got.Hits, tc.want)
						}
					}
				})
			}
		})
	}
}

func TestSearchWhereClosesSnapshot(t *testing.T) {
	for _, mode := range []string{"fts", "vector", "hybrid"} {
		for _, tc := range []struct {
			name                   string
			retained, chain, match bool
		}{
			{name: "open", chain: true, match: true},
			{name: "retained", retained: true, match: true},
			{name: "chained", retained: true, chain: true, match: true},
			{name: "rejected", retained: true, chain: true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				db := openNamed(t, nil, filepath.Join(t.TempDir(), "db"))
				s, q := searchCloseQuery(t, db, mode)
				defer s.Close()
				if tc.retained {
					requireOK(t, db.Close())
				}
				if tc.retained && tc.chain {
					q = q.Where(func(string) bool { return true })
				}
				calls, later := 0, 0
				q = q.Where(func(string) bool {
					calls++
					requireOK(t, s.Close())
					return tc.match
				})
				if tc.chain {
					q = q.Where(func(string) bool {
						later++
						return true
					})
				}
				_, err := q.Search()
				wantErr(t, err, ErrClosed)
				if calls != 1 || later != 0 {
					t.Fatal("continued after snapshot close", calls, later)
				}
			})
		}
	}
}

func TestTypedExactOrder(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	seedTable(t, db)
	rows := map[string]RecordBuilder{"k": searchRow("東京", 1, []float32{1, 0})}
	for i := range 128 {
		rows[fmt.Sprintf("%03d", i)] = searchRow("東京", 1, []float32{1, .001})
	}
	h := insertRows(t, db, "main", rows)
	s, err := db.SnapshotAt(h)
	requireOK(t, err)
	defer s.Close()
	q := typedSearch(s).TopK(1)
	f, v := Field[string, []byte](5), []float32{1, 0}
	near := q.NearVector(f, v)
	for i, plan := range []TypedQuery[string]{
		q.Exact().NearVector(f, v),
		near.Exact(),
		q.NearVector(f, []float32{0, 1}).Exact().NearVector(f, v),
	} {
		result, err := plan.Search()
		requireOK(t, err)
		if len(result.Hits) != 1 || string(result.Hits[0].Key) != "k" || result.Hits[0].Score != 0 {
			t.Fatal(i, result)
		}
		hybrid, err := plan.MatchFTS(Field[string, string](6), "東京").Window(1).Weights(0, 1).Search()
		requireOK(t, err)
		if len(hybrid.Hits) != 1 || string(hybrid.Hits[0].Key) != "k" || hybrid.Hits[0].Score != 1./61 {
			t.Fatal(i, hybrid)
		}
	}
	if near.exact || near.search.Vector.Exact {
		t.Fatal("modified original query")
	}
}

func TestTypedFiltersAfterStagedSchemaChange(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	_, err := db.Update("main", func(tx WriteTx) error {
		schema := typedSchema()
		requireOK(t, tx.SetSchema(schema))
		q := TypedTxRows(tx, &schema.Tables[0], func(k string, _ RecordView) string { return k })
		requireOK(t, q.ready())
		requireOK(t, tx.SetSchema(Schema{Version: 1}))
		p := Field[string, int64](1).EQ(1)
		_, err := q.Filter(p).Count()
		wantErr(t, err, ErrTableNotFound)
		_, err = q.FusedWhere(p).FusedCount()
		wantErr(t, err, ErrTableNotFound)
		return nil
	})
	requireOK(t, err)
}

func TestHybridWeightBounds(t *testing.T) {
	db := openNamed(t, dst.New(1), "db")
	seedTable(t, db)
	h := insertRows(t, db, "main", map[string]RecordBuilder{"k": searchRow("東京", 1, []float32{1, 0})})
	s, err := db.SnapshotAt(h)
	requireOK(t, err)
	defer s.Close()
	q := typedSearch(s).MatchFTS(Field[string, string](6), "東京").NearVector(Field[string, []byte](5), []float32{1, 0})
	for _, mode := range []string{"rrf", "linear"} {
		for _, w := range []float64{math.MaxFloat64, math.SmallestNonzeroFloat64, math.Nextafter(1e-100, 0), math.Nextafter(1e100, math.Inf(1)), math.NaN(), math.Inf(1), -1} {
			_, err := q.Fusion(mode).Weights(w, 1).Search()
			wantErr(t, err, ErrInvalidQuery)
			_, err = q.Fusion(mode).Weights(1, w).Search()
			wantErr(t, err, ErrInvalidQuery)
		}
		for _, w := range []float64{1e-100, 1, 1e100} {
			r, err := q.Fusion(mode).Weights(w, w).Search()
			requireOK(t, err)
			if len(r.Hits) != 1 || !(r.Hits[0].Score > 0) || math.IsInf(r.Hits[0].Score, 0) {
				t.Fatal(mode, w, r)
			}
		}
	}
}
