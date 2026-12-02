package aether

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/benchdata"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/simd"
)

var workloadHashes = map[string]string{
	"corpus": "84bf5b60c4b669752c2138073a7f81b629cca552dbc7c644450eb2bded31e886", "queries": "2ee5bac3e09963e7668b322a99849de2fe58372074e009b56192e1ad79f97598", "model256": "154c258378d0811b9b281d74e116a6800ea98d20d6033223f8728123095cafcf", "model384": "abbba65c50d70753a7108385c96cd41379af2a1ffea5385d1cf343e00782e7f7",
}

func checkWorkloadHash(t *testing.T, name string, h [32]byte) {
	t.Helper()
	got := hex.EncodeToString(h[:])
	if got != workloadHashes[name] {
		t.Errorf("%s hash %s", name, got)
	}
}
func TestWorkloadHashes(t *testing.T) {
	_, _, c, q := benchdata.Corpus()
	checkWorkloadHash(t, "corpus", c)
	checkWorkloadHash(t, "queries", q)
	for _, d := range []int{256, 384} {
		checkWorkloadHash(t, fmt.Sprint("model", d), blake3.Sum256(benchdata.Model(d)))
	}
}

type referenceDoc struct {
	key    string
	serial int
	terms  map[fts.Term]uint32
	dl     uint32
	v      []float32
}
type referenceRank struct {
	index int
	score float64
}

func referenceTop(docs []referenceDoc, df map[fts.Term]int, total uint64, arg benchdata.Query, emb []float32) ([]string, []string) {
	var terms []fts.Term
	fts.Tokens(fts.Normalize(arg.Text), true, func(tok fts.Token) { terms = append(terms, tok.Term) })
	slices.SortFunc(terms, func(a, b fts.Term) int {
		if a.Kind != b.Kind {
			return cmp.Compare(a.Kind, b.Kind)
		}
		return strings.Compare(a.Word, b.Word)
	})
	terms = slices.Compact(terms)
	var f, v []referenceRank
	n := float64(len(docs))
	avg := float64(total) / n
	for i := arg.Lo; i <= arg.Hi; i++ {
		doc := &docs[i]
		v = append(v, referenceRank{i, simd.Score(emb, doc.v, simd.Cosine)})
		var score float64
		ok := true
		for _, t := range terms {
			tf := float64(doc.terms[t])
			if tf == 0 {
				ok = false
				break
			}
			freq := float64(df[t])
			score += math.Log1p((n-freq+0.5)/(freq+0.5)) * tf * 2.2 / (tf + 1.2*(.25+.75*float64(doc.dl)/avg))
		}
		if ok {
			f = append(f, referenceRank{i, score})
		}
	}
	sortList := func(r []referenceRank, desc bool) {
		slices.SortFunc(r, func(a, b referenceRank) int {
			c := cmp.Compare(a.score, b.score)
			if desc {
				c = -c
			}
			if c == 0 {
				return cmp.Compare(a.index, b.index)
			}
			return c
		})
	}
	sortList(v, false)
	sortList(f, true)
	fuse := func(f, v []referenceRank) []string {
		rrf := make([]float64, arg.Hi-arg.Lo+1)
		for _, rank := range [][]referenceRank{f, v} {
			for i, r := range rank {
				rrf[r.index-arg.Lo] += 1 / float64(61+i)
			}
		}
		fused := make([]referenceRank, len(rrf))
		for i, x := range rrf {
			fused[i] = referenceRank{arg.Lo + i, x}
		}
		sortList(fused, true)
		keys := make([]string, min(10, len(fused)))
		for i := range keys {
			keys[i] = docs[fused[i].index].key
		}
		return keys
	}
	return fuse(f, v), fuse(f[:min(64, len(f))], v[:min(64, len(v))])
}
func p95(samples []time.Duration) time.Duration {
	slices.Sort(samples)
	return samples[(len(samples)*95+99)/100-1]
}
func TestPhase3Workload(t *testing.T) {
	if os.Getenv("AETHER_PHASE3_MEASURE") != "1" {
		t.Skip("set AETHER_PHASE3_MEASURE=1 to run the 100k-document workload")
	}
	rows, queries, c, q := benchdata.Corpus()
	checkWorkloadHash(t, "corpus", c)
	checkWorkloadHash(t, "queries", q)
	t.Logf("seed=%x corpus=%x queries=%x cpu=%s gomaxprocs=%d", benchdata.Seed, c, q, simd.Backend, runtime.GOMAXPROCS(0))
	for _, dim := range []int{256, 384} {
		t.Run(fmt.Sprint(dim), func(t *testing.T) { runWorkload(t, dim, rows, queries) })
	}
}
func runWorkload(t *testing.T, dim int, rows []benchdata.Row, queries []benchdata.Query) {
	path := filepath.Join(t.TempDir(), "db")
	modelRaw := benchdata.Model(dim)
	model, e := NewStaticEmbedder(modelRaw)
	requireOK(t, e)
	h := model.Hash()
	checkWorkloadHash(t, fmt.Sprint("model", dim), h)
	var textField uint16
	def := SearchDefinition{TableID: 1, IndexedFTS: []uint16{0}, Vector: &VectorDefinition{AutoEmbedFromField: &textField, ModelID: "bench", ModelHash: hex.EncodeToString(h[:]), Dimension: dim, Metric: simd.Cosine}}
	db, e := Open(path, &Options{FormatVersion: 2, SearchDefinitions: []SearchDefinition{def}, Models: map[string]*StaticEmbedder{"bench": model}})
	requireOK(t, e)
	defer db.Close()
	schema := Schema{Version: 1, Tables: []TableSchema{{TableID: 1, Name: "documents", Fields: []FieldSchema{{Name: "text", Type: FieldString}, {FieldID: 1, Name: "serial", Type: FieldInt64}, {FieldID: 2, Name: "value", Type: FieldInt64}}}}}
	head, e := db.Update("main", func(tx WriteTx) error {
		if e := tx.SetSchema(schema); e != nil {
			return e
		}
		tab, e := tx.Table(1)
		if e != nil {
			return e
		}
		for i, r := range rows {
			if e = tab.Put([]byte(r.Key), RecordBuilder{Values: []any{r.Text, int64(i), r.Number}}); e != nil {
				return e
			}
		}
		return nil
	})
	requireOK(t, e)
	target := QueryTarget{Commit: head}
	ctx := t.Context()
	sumQuery := AggregateQuery{Where: []Condition{{Field: 1, Op: ">=", Values: []any{int64(0)}}}, Measures: []Measure{{Op: "sum", Field: 2}}}
	var scanTimes [5]time.Duration
	var sum int64
	scan := func() int64 {
		var v int64
		err := db.View("main", func(s Snapshot) error {
			tab, e := s.Table(1)
			if e != nil {
				return e
			}
			return tab.scan(nil, nil, func(_ []byte, r RecordView) bool {
				x, _, _ := r.Int64(1)
				if x >= 0 {
					n, _, _ := r.Int64(2)
					v += n
				}
				return true
			})
		})
		requireOK(t, err)
		return v
	}
	for i := range scanTimes {
		start := time.Now()
		sum = scan()
		scanTimes[i] = time.Since(start)
	}
	start := time.Now()
	_, e = db.ProjectColumnar(ctx, target, 1)
	requireOK(t, e)
	projectTime := time.Since(start)
	measureSum := func(want int64, target QueryTarget) []time.Duration {
		out := make([]time.Duration, 5)
		for i := range out {
			start := time.Now()
			r, e := db.Aggregate(ctx, target, 1, sumQuery)
			out[i] = time.Since(start)
			requireOK(t, e)
			if r.Rows[0].Values[0] != want {
				t.Fatal("sum", r, want)
			}
		}
		return out
	}
	initial := measureSum(sum, target)
	t.Logf("aggregate unchanged scan=%v projected=%v build=%v", scanTimes, initial, projectTime)
	rng := benchdata.Stream(benchdata.Seed)
	updated, e := db.Update("main", func(tx WriteTx) error {
		tab, e := tx.Table(1)
		if e != nil {
			return e
		}
		for range 100 {
			j := int(rng.Next() % uint64(len(rows)))
			r := rows[j]
			if e = tab.Put([]byte(r.Key), RecordBuilder{Values: []any{r.Text, int64(j), r.Number + 99}}); e != nil {
				return e
			}
		}
		return nil
	})
	requireOK(t, e)
	for i := range scanTimes {
		start := time.Now()
		sum = scan()
		scanTimes[i] = time.Since(start)
	}
	updatedTimes := measureSum(sum, QueryTarget{Commit: updated})
	t.Logf("aggregate after 100 random writes scan=%v projected=%v", scanTimes, updatedTimes)
	var docs []referenceDoc
	df := map[fts.Term]int{}
	var total uint64
	s, e := db.SnapshotAt(head)
	requireOK(t, e)
	tab, e := s.Table(1)
	requireOK(t, e)
	e = tab.Scan(nil, nil, func(k []byte, r RecordView) bool {
		text, _, _ := r.String(0)
		serial, _, _ := r.Int64(1)
		d := referenceDoc{key: string(k), serial: int(serial), terms: map[fts.Term]uint32{}, v: model.Embed(text)}
		d.dl = fts.Tokens(fts.Normalize(text), false, func(tok fts.Token) { d.terms[tok.Term]++ })
		for word := range d.terms {
			df[word]++
		}
		total += uint64(d.dl)
		docs = append(docs, d)
		return true
	})
	requireOK(t, e)
	requireOK(t, s.Close())
	request := func(q benchdata.Query) HybridQuery {
		a := HybridQuery{FTS: &FTSQuery{Text: q.Text}, Vector: &VectorQuery{Text: q.Text}, K: 10}
		if q.Hi-q.Lo+1 < len(docs) {
			a.Where = []Condition{{Field: 1, Op: "between", Values: []any{int64(q.Lo), int64(q.Hi)}}}
		}
		return a
	}
	requireOK(t, db.Close())
	start = time.Now()
	db, e = Open(path, &Options{SearchDefinitions: []SearchDefinition{def}, Models: map[string]*StaticEmbedder{"bench": model}})
	requireOK(t, e)
	defer db.Close()
	_, e = db.HybridQuery(ctx, target, 1, request(queries[0]))
	requireOK(t, e)
	cold := time.Since(start)
	st, e := os.Stat(path + ".derived")
	requireOK(t, e)
	t.Logf("cold until first hybrid=%v sidecar=%d model=%x", cold, st.Size(), h)
	expected := make([][]string, len(queries))
	windowMatches := 0
	for i, q := range queries {
		var window []string
		expected[i], window = referenceTop(docs, df, total, q, model.Embed(q.Text))
		for _, k := range window {
			if slices.Contains(expected[i], k) {
				windowMatches++
			}
		}
	}
	t.Logf("exhaustive window=64 recall=%.6f", float64(windowMatches)/float64(10*len(queries)))
	for trial := range 5 {
		var timings, embed []time.Duration
		matches := 0
		for i, q := range queries {
			arg := request(q)
			start := time.Now()
			r, e := db.HybridQuery(ctx, target, 1, arg)
			timings = append(timings, time.Since(start))
			requireOK(t, e)
			if len(r.Hits) != 10 {
				t.Fatal(len(r.Hits))
			}
			for _, h := range r.Hits {
				if slices.Contains(expected[i], string(h.Key)) {
					matches++
				}
			}
			start = time.Now()
			if model.Embed(q.Text) == nil {
				t.Fatal(q)
			}
			embed = append(embed, time.Since(start))
		}
		t.Logf("trial=%d hybrid_p95=%v recall=%.6f embed_p95=%v", trial+1, p95(timings), float64(matches)/float64(10*len(queries)), p95(embed))
	}
	words := benchdata.Vocabulary()
	for trial := range 5 {
		var embed []time.Duration
		for length := 1; length <= 128; length++ {
			runes := []rune(strings.Repeat(words[length%len(words)], 32))
			text := string(runes[:length])
			start := time.Now()
			model.Embed(text)
			embed = append(embed, time.Since(start))
		}
		t.Logf("resident embedding trial=%d length=1..128 p95=%v", trial+1, p95(embed))
	}
	requireOK(t, db.Close())
	requireOK(t, os.Remove(path+".derived"))
	db, e = Open(path, &Options{SearchDefinitions: []SearchDefinition{def}, Models: map[string]*StaticEmbedder{"bench": model}})
	requireOK(t, e)
	defer db.Close()
	_, e = db.ProjectColumnar(ctx, target, 1)
	requireOK(t, e)
	a := request(queries[0])
	a.FTS.K = 64
	a.Vector.K = 64
	start = time.Now()
	_, e = db.SearchFTS(ctx, target, 1, *a.FTS)
	requireOK(t, e)
	ftsBuild := time.Since(start)
	start = time.Now()
	_, e = db.SearchVector(ctx, target, 1, *a.Vector)
	requireOK(t, e)
	t.Logf("separate first build and top-64 search FTS=%v graph=%v", ftsBuild, time.Since(start))

}
