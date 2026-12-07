package index

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strconv"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

func TestPortableScalars(t *testing.T) {
	data, err := os.ReadFile("../../spec/vectors/secondary_index_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Scalars []struct {
			Type, Asc, Desc string
			Nullable        bool
			Value           any
		}
		Orders map[string]struct{ Asc, Desc []any }
	}
	if err = json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	types := map[string]record.FieldType{"bool": record.Bool, "int64": record.Int64, "uint64": record.Uint64, "timestamp_ns": record.TimestampNS, "float64": record.Float64, "bytes": record.Bytes, "string": record.String, "hash32": record.Hash32}
	type sorted struct {
		value     any
		asc, desc []byte
	}
	byType := map[string][]sorted{}
	for _, c := range v.Scalars {
		val := c.Value
		if str, ok := val.(string); ok {
			switch c.Type {
			case "int64", "timestamp_ns":
				val, err = strconv.ParseInt(str, 10, 64)
			case "uint64":
				val, err = strconv.ParseUint(str, 10, 64)
			case "float64":
				val, err = strconv.ParseFloat(str, 64)
			case "bytes", "hash32":
				p, e := hex.DecodeString(str)
				err = e
				val = p
				if c.Type == "hash32" {
					val = [32]byte(p)
				}
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		f := record.FieldSchema{Type: types[c.Type], Nullable: c.Nullable}
		a, e := AppendValue(nil, f, false, val, false)
		if e != nil || hex.EncodeToString(a) != c.Asc {
			t.Fatal(c, e, a)
		}
		d, e := AppendValue(nil, f, true, val, false)
		if e != nil || hex.EncodeToString(d) != c.Desc {
			t.Fatal(c, e, d)
		}
		for i, k := range [][]byte{a, d} {
			n, null, err := consume(f, i == 1, k)
			if err != nil || n != len(k) || null != (val == nil) {
				t.Fatal(c, n, null, err)
			}
		}
		if c.Nullable && c.Value != "-0.0" {
			byType[c.Type] = append(byType[c.Type], sorted{c.Value, a, d})
		}
	}
	for typ, seq := range byType {
		order := v.Orders[typ]
		for i, x := range seq {
			if x.value != order.Asc[i] || x.value != order.Desc[len(seq)-1-i] || i > 0 && (bytes.Compare(seq[i-1].asc, x.asc) >= 0 || bytes.Compare(seq[i-1].desc, x.desc) <= 0) {
				t.Fatal(typ, i, x)
			}
		}
	}
}
func TestRejectNoncanonicalEntries(t *testing.T) {
	for _, tc := range []struct {
		typ      record.FieldType
		nullable bool
		bad      string
	}{
		{record.Bool, false, "02"}, {record.Bool, true, "02"}, {record.Bool, true, "0102"},
		{record.Float64, false, "7fffffffffffffff"}, {record.Float64, false, "fff8000000000001"},
		{record.Float64, false, "0007fffffffffffe"}, {record.String, false, "ff0000"}, {record.Bytes, false, "0061"},
		{record.String, false, "01"}, {record.Hash32, false, "00"}, {record.Int64, false, "1234"},
	} {
		for _, desc := range []bool{false, true} {
			tb := record.TableSchema{TableID: 1, Fields: []record.FieldSchema{{Type: tc.typ, Nullable: tc.nullable}}}
			d := Definition{1, 1, true, []Column{{0, desc}}}
			p, _ := hex.DecodeString(tc.bad)
			if desc {
				invert(p)
			}
			if _, err := DecodeEntry(d, &tb, append(IDOf(d).Prefix(2), p...), []byte{1}); !errors.Is(err, chunk.ErrCorrupt) {
				t.Fatal(tc, desc, err)
			}
		}
	}
	id := ID{math.MaxUint32, math.MaxUint16}
	_, hi := id.Bounds()
	if !bytes.Equal(hi, []byte{3}) {
		t.Fatal(hi)
	}
}

func TestPhysicalDefinitionAndPrimaryKeys(t *testing.T) {
	table := record.TableSchema{TableID: 1, Fields: make([]record.FieldSchema, MaxColumns)}
	d := Definition{TableID: 1, IndexID: 65535, Unique: true}
	for i := range MaxColumns {
		table.Fields[i] = record.FieldSchema{FieldID: uint16(i), Type: record.Bool}
		d.Columns = append(d.Columns, Column{uint16(i), i%2 == 1})
	}
	schema := record.Schema{Tables: []record.TableSchema{table}}
	key := IDOf(d).Prefix(3)
	v := DefinitionValue(d)
	got, e := ParseDefinition(&schema, key, v)
	if e != nil || len(v) != 51 || !Equal(got, d) {
		t.Fatal(got, e)
	}
	for _, bad := range [][]byte{nil, v[:50], append(bytes.Clone(v), 0), {1, 0, 0}, {2, 0, 1, 0, 0, 0}, {1, 2, 1, 0, 0, 0}, {1, 0, 1, 0, 0, 2}, {1, 0, 1, 16, 0, 0}, {1, 0, 2, 0, 0, 0, 0, 0, 1}} {
		if _, e := ParseDefinition(&schema, key, bad); !errors.Is(e, chunk.ErrCorrupt) {
			t.Fatal(bad, e)
		}
	}
	for _, bad := range [][]byte{nil, {3, 0, 0, 0, 0, 0, 1}, {3, 0, 0, 0, 1, 0, 0}, append(bytes.Clone(key), 1)} {
		if _, e := ParseDefinition(&schema, bad, v); !errors.Is(e, chunk.ErrCorrupt) {
			t.Fatal(bad, e)
		}
	}
	d.Columns = d.Columns[:1]
	k := append(IDOf(d).Prefix(2), 1)
	for _, tc := range []struct {
		unique bool
		k, v   []byte
	}{{true, k, nil}, {true, k, make([]byte, 2044)}, {true, append(bytes.Clone(k), 1), []byte{2}}, {false, k, nil}, {false, append(bytes.Clone(k), 1), []byte{1}}} {
		d.Unique = tc.unique
		if _, e := DecodeEntry(d, &table, tc.k, tc.v); !errors.Is(e, chunk.ErrCorrupt) {
			t.Fatal(tc, e)
		}
	}
}

func TestAppendBoundValidatesTrailingColumn(t *testing.T) {
	field := record.FieldSchema{Type: record.String}
	for _, n := range []int{0, 2049, 2050} {
		for _, bad := range []any{nil, 17, string([]byte{255})} {
			if p, err := AppendBound(make([]byte, n), field, false, bad, false); p != nil || !errors.Is(err, ErrInvalid) {
				t.Fatal(n, bad, p, err)
			}
		}
	}
}
