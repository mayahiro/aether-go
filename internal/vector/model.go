package vector

import (
	"encoding/binary"
	"errors"
	"math"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/simd"
)

var ErrModel = errors.New("aether: invalid embedding model")
var le = binary.LittleEndian

type entry struct {
	scale float64
	quant []byte
}
type trie struct {
	next  map[byte]*trie
	value *entry
}
type Model struct {
	dim  int
	hash [32]byte
	root trie
}

func (m *Model) Dimension() int {
	if m == nil {
		return 0
	}
	return m.dim
}
func (m *Model) Hash() [32]byte {
	if m == nil {
		return [32]byte{}
	}
	return m.hash
}
func Parse(raw []byte) (*Model, error) {
	if len(raw) < 24 || string(raw[:4]) != "AEMB" || le.Uint32(raw[4:]) != 1 {
		return nil, ErrModel
	}
	dim, n := int(le.Uint32(raw[8:])), int(le.Uint32(raw[12:]))
	if dim <= 0 || uint64(n+1)*8 > uint64(len(raw)-16) {
		return nil, ErrModel
	}
	offsets := raw[16 : 16+8*(n+1)]
	data := raw[16+len(offsets):]
	if le.Uint64(offsets) != 0 || le.Uint64(offsets[8*n:]) != uint64(len(data)) {
		return nil, ErrModel
	}
	m := &Model{dim: dim, hash: blake3.Sum256(raw)}
	prev := ""
	for i := range n {
		a, b := le.Uint64(offsets[8*i:]), le.Uint64(offsets[8*i+8:])
		if b > uint64(len(data)) || b < a || b-a < 8 || b%8 != 0 {
			return nil, ErrModel
		}
		p := data[a:b]
		nw := uint64(le.Uint32(p))
		end := 8 + nw + uint64(dim)
		if nw == 0 || (end+7)&^7 != uint64(len(p)) {
			return nil, ErrModel
		}
		scale := float64(math.Float32frombits(le.Uint32(p[4:])))
		word := string(p[8 : 8+nw])
		if !(scale > 0) || math.IsInf(scale, 0) || word <= prev || !utf8.ValidString(word) || fts.Normalize(word) != word {
			return nil, ErrModel
		}
		runs := 0
		fts.Runs(word, func(string, uint32, bool) { runs++ })
		if runs != 1 {
			return nil, ErrModel
		}
		for _, x := range p[end:] {
			if x != 0 {
				return nil, ErrModel
			}
		}
		node := &m.root
		for j := range len(word) {
			c := word[j]
			if node.next == nil {
				node.next = map[byte]*trie{}
			}
			if node.next[c] == nil {
				node.next[c] = &trie{}
			}
			node = node.next[c]
		}
		node.value = &entry{scale, append([]byte(nil), p[8+nw:end]...)}
		prev = word
	}
	return m, nil
}
func (m *Model) Embed(text string) []float32 {
	if m == nil || m.dim == 0 {
		return nil
	}
	var out []float64
	count := 0
	fts.Runs(fts.Normalize(text), func(s string, _ uint32, _ bool) {
		for len(s) > 0 {
			node := &m.root
			var hit *entry
			end := 0
			for i := 0; i < len(s); i++ {
				node = node.next[s[i]]
				if node == nil {
					break
				}
				if node.value != nil {
					hit = node.value
					end = i + 1
				}
			}
			if hit == nil {
				_, n := utf8.DecodeRuneInString(s)
				s = s[n:]
				continue
			}
			if out == nil {
				out = make([]float64, m.dim)
			}
			for j, v := range hit.quant {
				out[j] += float64(hit.scale * float64(int8(v)))
			}
			count++
			s = s[end:]
		}
	})
	if count == 0 {
		return nil
	}
	var norm float64
	for i := range out {
		out[i] /= float64(count)
		norm += float64(out[i] * out[i])
	}
	if norm == 0 {
		return nil
	}
	norm = math.Sqrt(norm)
	v := make([]float32, m.dim)
	for i, x := range out {
		v[i] = float32(x / norm)
	}
	return v
}
func Check(v []float32, dim int, metric string) error {
	if dim <= 0 || len(v) != dim || !simd.Valid(v) {
		return simd.ErrInvalid
	}
	if metric == simd.Cosine {
		for _, x := range v {
			if x != 0 {
				return nil
			}
		}
		return simd.ErrInvalid
	}
	return nil
}
func Bytes(v []float32, dim int, metric string) ([]byte, error) {
	if err := Check(v, dim, metric); err != nil {
		return nil, err
	}
	p := make([]byte, 4*len(v))
	for i, x := range v {
		le.PutUint32(p[4*i:], math.Float32bits(x))
	}
	return p, nil
}
func Decode(p []byte, dim int, metric string) ([]float32, error) {
	if dim <= 0 || len(p)%4 != 0 || len(p)/4 != dim {
		return nil, simd.ErrInvalid
	}
	v := make([]float32, dim)
	for i := range v {
		v[i] = math.Float32frombits(le.Uint32(p[4*i:]))
	}
	return v, Check(v, dim, metric)
}

type Quant struct {
	Codes       []int8
	Sign        []uint64
	Scale, Norm float64
}

func Quantize(v []float32, metric string) Quant {
	q := Quant{Codes: make([]int8, len(v)), Sign: make([]uint64, (len(v)+63)/64)}
	var peak float64
	for _, x := range v {
		peak = max(peak, math.Abs(float64(x)))
	}
	q.Scale = peak / 127
	if peak == 0 {
		q.Scale = 1
	}
	for i, x := range v {
		u := int8(max(-127, min(127, math.RoundToEven(float64(x)/q.Scale))))
		q.Codes[i] = u
		q.Norm += float64(int(u) * int(u))
		if x < 0 {
			q.Sign[i/64] |= 1 << (i % 64)
		}
	}
	if metric == simd.Cosine && peak > 0 {
		q.Scale /= math.Sqrt(simd.Score(v, v, simd.Dot))
	}
	return q
}
func distance(a, b *Quant, metric string) float64 {
	if metric == simd.L2 {
		var z float64
		for i, c := range a.Codes {
			x := float64(a.Scale*float64(c)) - float64(b.Scale*float64(b.Codes[i]))
			z += float64(x * x)
		}
		return z
	}
	d := float64(simd.IntScore(a.Codes, b.Codes))
	switch metric {
	case simd.Dot:
		return -(a.Scale * b.Scale * d)
	default:
		return 1 - min(1, max(-1, d/math.Sqrt(a.Norm*b.Norm)))
	}
}
