package aether

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/mayahiro/aether-go/internal/fts"
)

func referenceFTS(t *testing.T, db *DB, h Hash32, f FTSQuery) SearchResult {
	t.Helper()
	snap, e := db.SnapshotAt(h)
	requireOK(t, e)
	defer snap.Close()
	c, e := snap.Table(1)
	requireOK(t, e)
	type doc struct {
		key, text string
		length    uint32
		counts    map[fts.Term]uint32
	}
	var docs []doc
	frequencies := map[fts.Term]int{}
	var count, total uint64
	e = c.Scan(nil, nil, func(key []byte, v RecordView) bool {
		s, _, _ := v.String(f.Field)
		d := doc{key: string(key), text: fts.Normalize(s), counts: map[fts.Term]uint32{}}
		d.length = fts.Tokens(d.text, false, func(token fts.Token) { d.counts[token.Term]++ })
		if d.length > 0 {
			count++
			total += uint64(d.length)
		}
		for term := range d.counts {
			frequencies[term]++
		}
		docs = append(docs, d)
		return true
	})
	requireOK(t, e)
	norm := fts.Normalize(f.Text)
	var terms []fts.Term
	fts.Tokens(norm, true, func(t fts.Token) { terms = append(terms, t.Term) })
	slices.SortFunc(terms, func(a, b fts.Term) int {
		if a.Kind != b.Kind {
			return int(a.Kind) - int(b.Kind)
		}
		return strings.Compare(a.Word, b.Word)
	})
	terms = slices.Compact(terms)
	r := SearchResult{Commit: h, Hits: []SearchHit{}}
	for _, d := range docs {
		matches := 0
		var score float64
		for _, term := range terms {
			tf := d.counts[term]
			if tf == 0 {
				continue
			}
			matches++
			df := float64(frequencies[term])
			idf := math.Log1p((float64(count) - df + 0.5) / (df + 0.5))
			avg := float64(total) / float64(count)
			score += idf * float64(tf) * 2.2 / (float64(tf) + 1.2*(.25+.75*float64(d.length)/avg))
		}
		if matches == 0 || f.Mode != "or" && matches != len(terms) || f.Mode == "phrase" && !fts.Phrase(d.text, norm) {
			continue
		}
		r.Hits = append(r.Hits, SearchHit{[]byte(d.key), score})
	}
	slices.SortStableFunc(r.Hits, func(a, b SearchHit) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return 0
	})
	r.Hits = r.Hits[:min(f.K, len(r.Hits))]
	return r
}
func TestFTSIndexMatchesReferenceScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "base")
	d := directDefinition()
	options := &Options{FormatVersion: 2, SearchDefinitions: []SearchDefinition{d}}
	db, e := Open(path, options)
	requireOK(t, e)
	seedTable(t, db)
	long := strings.Repeat("x", 3072)
	head := insertRows(t, db, "main", map[string]RecordBuilder{"a": searchRow("東京都", 0, nil), "b": searchRow("都", 0, nil), "c": searchRow("東京 京都", 0, nil), "d": searchRow("東京x東京", 0, nil), "e": searchRow("ＡＢＣ｡東京", 0, nil), "f": searchRow("abc 東京", 0, nil), "g": searchRow("ｶﾞﾞゞ々", 0, nil), "h": searchRow(nil, 0, nil), "i": searchRow("", 0, nil), "j": searchRow(long, 0, nil)})
	for pass := range 3 {
		for _, mode := range []string{"and", "or", "phrase"} {
			for _, q := range []string{"東", "京", "都", "東京都", "東京 東京", "abc 東京", "ｶﾞ", "々", long, "｡", "京都 z"} {
				f := FTSQuery{Field: 6, Text: q, Mode: mode, K: 40}
				r, e := db.SearchFTS(t.Context(), QueryTarget{Commit: head}, 1, f)
				requireOK(t, e)
				want := referenceFTS(t, db, head, f)
				if !reflect.DeepEqual(r, want) {
					t.Fatalf("pass=%d mode=%s q=%q got=%v want=%v", pass, mode, q, r, want)
				}
			}
		}
		requireOK(t, db.Close())
		if pass < 2 {
			if pass == 1 {
				requireOK(t, os.Remove(path+".derived"))
			}
			db, e = Open(path, options)
			requireOK(t, e)
		}
	}
}
