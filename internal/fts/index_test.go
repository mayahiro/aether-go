package fts

import (
	"encoding/json"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestFixedTokenizer(t *testing.T) {
	var v struct {
		Version int
		Cases   []struct {
			Input, Normalized string
			Tokens            []Token
		}
		Phrases [][]any
	}
	b, e := os.ReadFile("../../spec/vectors/japanese_fts_tokens.json")
	if e != nil {
		t.Fatal(e)
	}
	if json.Unmarshal(b, &v) != nil || v.Version != 1 {
		t.Fatal("fixture")
	}
	for _, c := range v.Cases {
		n := Normalize(c.Input)
		var got []Token
		Tokens(n, false, func(x Token) { got = append(got, x) })
		if n != c.Normalized || !slices.Equal(got, c.Tokens) {
			t.Fatalf("%q: %q %v", c.Input, n, got)
		}
	}
	for _, c := range v.Phrases {
		if Phrase(Normalize(c[0].(string)), Normalize(c[1].(string))) != c[2].(bool) {
			t.Fatal(c)
		}
	}
}
func TestLongDocumentAndBM25(t *testing.T) {
	idx := New()
	key := strings.Repeat("a", 2043)
	idx.Add(key, strings.Repeat("a ", 65536))
	idx.Add("b", "b a")
	idx.Add("c", "｡")
	idx.Add("d", strings.Repeat("x", 4000))
	if idx.Docs[0].Length != 65536 || idx.N != 3 || idx.Terms[Term{ASCII, "a"}][0].TF != 65536 || len(idx.Terms[Term{ASCII, "a"}][0].More) != 63 {
		t.Fatal("width or statistics")
	}
	hits, e := idx.Search(t.Context(), "a a", "and", nil)
	if e != nil || len(hits) != 2 || hits[0].Key != key {
		t.Fatal(e, hits)
	}
	idf := math.Log1p(1.5 / 2.5)
	want := idf * 65536 * 2.2 / (65536 + 1.2*(0.25+0.75*65536/(65539./3)))
	if math.Abs(hits[0].Score-want) > 1e-15 {
		t.Fatal(hits[0].Score, want)
	}
	if h, e := idx.Search(t.Context(), "a z", "and", nil); e != nil || len(h) != 0 {
		t.Fatal(h, e)
	}
	if h, e := idx.Search(t.Context(), "a z", "or", nil); e != nil || len(h) != 2 {
		t.Fatal(h, e)
	}
}
