package columnar

import (
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"strings"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

var ErrOverflow = errors.New("aether: aggregate overflow")
var le = binary.LittleEndian

type Value struct {
	Type record.FieldType
	Bits uint64
	Text string
}

func Read(v record.View, f record.FieldSchema) Value {
	id := f.FieldID
	out := Value{Type: f.Type}
	ok := false
	switch f.Type {
	case record.Bool:
		b, has, _ := v.Bool(id)
		ok = has
		if b {
			out.Bits = 1
		}
	case record.Int64:
		x, has, _ := v.Int64(id)
		ok = has
		out.Bits = uint64(x)
	case record.TimestampNS:
		x, has, _ := v.TimestampNS(id)
		ok = has
		out.Bits = uint64(x)
	case record.Uint64:
		out.Bits, ok, _ = v.Uint64(id)
	case record.Float64:
		x, has, _ := v.Float64(id)
		ok = has
		out.Bits = math.Float64bits(x)
	case record.Bytes:
		b, has, _ := v.Bytes(id)
		ok = has
		out.Text = string(b)
	case record.String:
		out.Text, ok, _ = v.String(id)
	case record.Hash32:
		h, has, _ := v.Hash32(id)
		ok = has
		out.Text = string(h[:])
	}
	if !ok {
		return Value{}
	}
	return out
}
func (v Value) Owned() Value { v.Text = strings.Clone(v.Text); return v }
func (v Value) NaN() bool {
	return v.Type == record.Float64 && math.IsNaN(math.Float64frombits(v.Bits))
}
func (v Value) Any() any {
	switch v.Type {
	case record.Bool:
		return v.Bits != 0
	case record.Int64, record.TimestampNS:
		return int64(v.Bits)
	case record.Uint64:
		return v.Bits
	case record.Float64:
		return math.Float64frombits(v.Bits)
	case record.Bytes:
		return []byte(v.Text)
	case record.String:
		return strings.Clone(v.Text)
	case record.Hash32:
		return [32]byte([]byte(v.Text))
	}
	return nil
}
func From(t record.FieldType, x any) (Value, bool) {
	v := Value{Type: t}
	switch n := x.(type) {
	case nil:
		return Value{}, true
	case bool:
		if t == record.Bool {
			if n {
				v.Bits = 1
			}
			return v, true
		}
	case int64:
		if t == record.Int64 || t == record.TimestampNS {
			v.Bits = uint64(n)
			return v, true
		}
	case uint64:
		if t == record.Uint64 {
			v.Bits = n
			return v, true
		}
	case float64:
		if t == record.Float64 {
			if n != 0 {
				v.Bits = math.Float64bits(n)
			}
			if math.IsNaN(n) {
				v.Bits = 0x7ff8000000000000
			}
			return v, true
		}
	case string:
		if t == record.String {
			v.Text = n
			return v, true
		}
	case []byte:
		if t == record.Bytes {
			v.Text = string(n)
			return v, true
		}
	case chunk.Hash32:
		if t == record.Hash32 {
			v.Text = string(n[:])
			return v, true
		}
	case [32]byte:
		if t == record.Hash32 {
			v.Text = string(n[:])
			return v, true
		}
	}
	return Value{}, false
}
func Compare(a, b Value) int {
	if a.Type == 0 || b.Type == 0 {
		return cmp.Compare(a.Type, b.Type)
	}
	switch a.Type {
	case record.Int64, record.TimestampNS:
		return cmp.Compare(int64(a.Bits), int64(b.Bits))
	case record.Float64:
		if a.NaN() {
			if b.NaN() {
				return 0
			}
			return 1
		}
		if b.NaN() {
			return -1
		}
		return cmp.Compare(math.Float64frombits(a.Bits), math.Float64frombits(b.Bits))
	case record.String, record.Bytes, record.Hash32:
		return strings.Compare(a.Text, b.Text)
	default:
		return cmp.Compare(a.Bits, b.Bits)
	}
}

type Zone struct {
	Rows, Nulls, NaNs, PosInf, NegInf uint64
	Min, Max                          Value
	Int                               Int128
	Sum                               Exact
}

func (z *Zone) Add(v Value) {
	z.Rows++
	if v.Type == 0 {
		z.Nulls++
		return
	}
	switch v.Type {
	case record.Int64, record.Uint64:
		hi := uint64(0)
		if v.Type == record.Int64 && int64(v.Bits) < 0 {
			hi = math.MaxUint64
		}
		z.Int.Add(Int128{v.Bits, hi})
	case record.Float64:
		x := math.Float64frombits(v.Bits)
		switch {
		case math.IsNaN(x):
			z.NaNs++
			return
		case math.IsInf(x, 1):
			z.PosInf++
		case math.IsInf(x, -1):
			z.NegInf++
		default:
			z.Sum.AddFloat(x)
		}
	}
	z.extremes(v, v)
}
func (z *Zone) extremes(lo, hi Value) {
	if lo.Type != 0 && (z.Min.Type == 0 || Compare(lo, z.Min) < 0) {
		z.Min = lo.Owned()
	}
	if hi.Type != 0 && (z.Max.Type == 0 || Compare(hi, z.Max) > 0) {
		z.Max = hi.Owned()
	}
}
func (z *Zone) Merge(b *Zone) {
	z.Rows += b.Rows
	z.Nulls += b.Nulls
	z.NaNs += b.NaNs
	z.PosInf += b.PosInf
	z.NegInf += b.NegInf
	z.Int.Add(b.Int)
	z.Sum.Add(&b.Sum)
	z.extremes(b.Min, b.Max)
}
func (z *Zone) Numeric(t record.FieldType, avg bool) (any, error) {
	n := z.Rows - z.Nulls
	if n == 0 {
		return nil, nil
	}
	if t != record.Float64 {
		if avg {
			return z.Int.Mean(n), nil
		}
		if t == record.Uint64 && z.Int.Hi == 0 {
			return z.Int.Lo, nil
		}
		if t == record.Int64 && int64(z.Int.Hi) == int64(z.Int.Lo)>>63 {
			return int64(z.Int.Lo), nil
		}
		return nil, ErrOverflow
	}
	switch {
	case z.NaNs > 0 || z.PosInf > 0 && z.NegInf > 0:
		return math.Float64frombits(0x7ff8000000000000), nil
	case z.PosInf > 0:
		return math.Inf(1), nil
	case z.NegInf > 0:
		return math.Inf(-1), nil
	}
	if !avg {
		n = 1
	}
	return z.Sum.Float(n), nil
}

func (z *Zone) Subtract(v Value) {
	var b Zone
	b.Add(v)
	z.Rows--
	z.Nulls -= b.Nulls
	z.NaNs -= b.NaNs
	z.PosInf -= b.PosInf
	z.NegInf -= b.NegInf
	b.Int.Lo, b.Int.Hi = ^b.Int.Lo, ^b.Int.Hi
	b.Int.Add(Int128{Lo: 1})
	z.Int.Add(b.Int)
	b.Sum.negate()
	z.Sum.Add(&b.Sum)
}
