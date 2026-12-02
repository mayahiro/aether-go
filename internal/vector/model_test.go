package vector

import (
	"bytes"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/simd"
)

func TestModelValidation(t *testing.T) {
	raw, e := os.ReadFile("testdata/tiny.aemb")
	if e != nil {
		t.Fatal(e)
	}
	m, e := Parse(raw)
	if e != nil {
		t.Fatal(e)
	}
	if m.Dimension() != 2 || !slices.Equal(m.Embed("Ａ"), []float32{1, 0}) || !slices.Equal(m.Embed("東京"), []float32{float32(1 / math.Sqrt2), float32(1 / math.Sqrt2)}) || m.Embed("未知") != nil {
		t.Fatal(m.Embed("東京"))
	}
	if v := m.Embed("a東"); v[0] != float32(1/math.Sqrt(5)) || v[1] != float32(2/math.Sqrt(5)) {
		t.Fatal(v)
	}
	for i := range raw {
		if _, e := Parse(raw[:i]); e != ErrModel {
			t.Fatal("truncated", i, e)
		}
	}
	for _, i := range []int{0, 4, 6, 8, 12, 16, 24, 40, 48, 63} {
		bad := bytes.Clone(raw)
		bad[i] ^= 255
		if _, e := Parse(bad); e != ErrModel {
			t.Fatal("invalid field", i, e)
		}
	}
	duplicate := bytes.Clone(raw)
	copy(duplicate[48+16:], duplicate[48:64])
	if _, e := Parse(duplicate); e != ErrModel {
		t.Fatal("duplicate", e)
	}
}
func TestGraphAgreementAndOverlay(t *testing.T) {
	q := []float32{1, 0, 0}
	a := []float32{.6, .8, 0}
	b := []float32{.57735, .57735, .57735}
	qa, aa, bb := Quantize(q, simd.Dot), Quantize(a, simd.Dot), Quantize(b, simd.Dot)
	if distance(&qa, &aa, simd.Dot) >= distance(&qa, &bb, simd.Dot) {
		t.Fatal("scale lost")
	}
	g := NewGraph(simd.L2)
	g.Add("a", []float32{1, .002})
	g.Add("b", []float32{1, .001})
	g.Add("c", []float32{1, .001})
	v := Overlay{Base: g}
	old, e := v.Search(t.Context(), []float32{1, 0}, 3, false, nil)
	if e != nil || old[0].Key != "b" || old[1].Key != "c" {
		t.Fatal(old, e)
	}
	update := Overlay{Base: g, Mask: map[string]bool{"b": true, "c": true}, Added: map[string][]float32{"c": {0, 0}}}
	newHits, e := update.Search(t.Context(), []float32{1, 0}, 3, false, nil)
	if e != nil || len(newHits) != 2 || newHits[0].Key != "a" {
		t.Fatal(newHits, e)
	}
	again, _ := v.Search(t.Context(), []float32{1, 0}, 3, false, nil)
	if !slices.Equal[[]fts.Hit](old, again) {
		t.Fatal("shared graph mutated")
	}
}
