package columnar

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/record"
)

func TestFixedGroup(t *testing.T) {
	var f struct {
		Version int
		Encoded string
		Keys    []string
		Columns [][]*float64
	}
	b, e := os.ReadFile("../../spec/vectors/columnar_rowgroup.json")
	if e != nil {
		t.Fatal(e)
	}
	if json.Unmarshal(b, &f) != nil || f.Version != 1 {
		t.Fatal("fixture")
	}
	table := &record.TableSchema{Fields: []record.FieldSchema{{Type: record.Int64, Nullable: true}, {Type: record.Float64, Nullable: true}}}
	var rows []Row
	for i, key := range f.Keys {
		k, _ := hex.DecodeString(key)
		r := Row{Key: string(k), Values: make([]Value, 2)}
		if x := f.Columns[0][i]; x != nil {
			r.Values[0], _ = From(record.Int64, int64(*x))
		}
		if x := f.Columns[1][i]; x != nil {
			r.Values[1], _ = From(record.Float64, *x)
		}
		rows = append(rows, r)
	}
	g := NewGroup(table, rows)
	raw, e := g.Encode()
	want, e2 := hex.DecodeString(f.Encoded)
	if e != nil || e2 != nil || !bytes.Equal(raw, want) {
		t.Fatalf("group %x, expected %x", raw, want)
	}
	again, e := Decode(table, want)
	if e != nil || again.Keys[1] != "c" {
		t.Fatal(again, e)
	}
	for i := range raw {
		if _, err := Decode(table, raw[:i]); err == nil {
			t.Fatalf("accepted truncated group %d", i)
		}
	}
}
func TestEncodingsAndSplit(t *testing.T) {
	for _, typ := range []record.FieldType{record.Int64, record.Uint64, record.TimestampNS, record.String, record.Bytes} {
		table := &record.TableSchema{Fields: []record.FieldSchema{{Type: typ}}}
		var rows []Row
		for i := range 144 {
			v := Value{Type: typ}
			if typ >= record.Bytes {
				v.Text = string(bytes.Repeat([]byte{byte(i / 48)}, 100))
			} else {
				v.Bits = uint64(i/48) * 0x7fffffffffffffff
			}
			rows = append(rows, Row{string([]byte{byte(i + 1)}), []Value{v}})
		}
		g := NewGroup(table, rows)
		layout := g.Columns[0].layout()
		if layout.codec != dictionary && layout.codec != runs {
			t.Fatal(typ, layout.codec)
		}
		raw, e := g.Encode()
		if e != nil {
			t.Fatal(e)
		}
		d, e := Decode(table, raw)
		if e != nil || !slices.Equal(d.Columns[0].Values, g.Columns[0].Values) {
			t.Fatal(typ, e)
		}
		gs, e := Split(table, rows, uint64(len(raw)-16))
		if e != nil || len(gs) < 2 {
			t.Fatal(e, len(gs))
		}
		for _, g := range gs {
			b, e := g.Encode()
			if e != nil || len(b) > len(raw)-16 {
				t.Fatal(e)
			}
			if _, e = Decode(table, b); e != nil {
				t.Fatal(e)
			}
		}
	}
	s := string(make([]byte, 8<<20))
	v := Value{Type: record.Bytes, Text: s}
	column := Column{Type: record.Bytes}
	for range 512 {
		column.Values = append(column.Values, v)
	}
	if n := uint64(len(column.Values)) * uint64(len(s)); dictionarySize(512, n, 512) <= math.MaxUint32 || n != 1<<32 {
		t.Fatal(n)
	}
}
func TestKulischRounding(t *testing.T) {
	var exact Exact
	alloc := testing.AllocsPerRun(100, func() {
		exact = Exact{}
		exact.AddFloat(1 << 53)
		exact.AddFloat(1)
		exact.AddFloat(-1 << 53)
		if exact.Float(1) != 1 {
			panic("cancellation")
		}
	})
	if alloc != 0 {
		t.Fatal(alloc)
	}
	rng := rand.New(rand.NewPCG(12, 29))
	for trial := range 300 {
		var a Exact
		var total big.Rat
		for range 1 + trial%51 {
			u := rng.Uint64()
			if u>>52&2047 == 2047 {
				u ^= 1 << 52
			}
			v := math.Float64frombits(u)
			a.AddFloat(v)
			total.Add(&total, new(big.Rat).SetFloat64(v))
		}
		div := rng.Uint64() | 1
		want, _ := total.Quo(&total, new(big.Rat).SetInt(new(big.Int).SetUint64(div))).Float64()
		got := a.Float(div)
		if got != want {
			t.Fatal(trial, got, want)
		}
		b := a.Append(nil)
		d, ok := ParseExact(b)
		if !ok || d != a {
			t.Fatal("compact exact sum")
		}
	}
	var a Exact
	a.AddFloat(math.SmallestNonzeroFloat64)
	if a.Float(2) != 0 {
		t.Fatal("half even")
	}
	a.AddFloat(2 * math.SmallestNonzeroFloat64)
	if a.Float(2) != 2*math.SmallestNonzeroFloat64 {
		t.Fatal("odd half")
	}
}
