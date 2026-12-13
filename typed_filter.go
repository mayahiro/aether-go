package aether

import (
	"math"
	"strings"

	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/query"
)

// Field is a generated scalar token qualified by its table's view and Go value type.
type Field[V, T any] uint16

// FieldID returns the physical field number.
func (f Field[V, T]) FieldID() uint16 { return uint16(f) }
func (f Field[V, T]) viewType(V)      {}

// Column identifies a field in one generated table.
type Column[V any] interface {
	FieldID() uint16
	viewType(V)
}

// Predicate is a declarative key or column constraint for a generated table.
type Predicate[V any] struct {
	keyOp, key string
	condition  Condition
	scalar     any
}

// PrimaryKey is the physical key token for a generated table.
type PrimaryKey[V any, K ~string] uint8

// EQ compares the physical key in unsigned byte order.
func (PrimaryKey[V, K]) EQ(k K) Predicate[V] { return Predicate[V]{keyOp: "=", key: string(k)} }

// EQ compares the selected field with a typed value.
func (f Field[V, T]) EQ(x T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "="}, scalar: x}
}

// LT compares the physical key in unsigned byte order.
func (PrimaryKey[V, K]) LT(k K) Predicate[V] { return Predicate[V]{keyOp: "<", key: string(k)} }

// LT compares the selected field with a typed value.
func (f Field[V, T]) LT(x T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "<"}, scalar: x}
}

// LE compares the physical key in unsigned byte order.
func (PrimaryKey[V, K]) LE(k K) Predicate[V] { return Predicate[V]{keyOp: "<=", key: string(k)} }

// LE compares the selected field with a typed value.
func (f Field[V, T]) LE(x T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "<="}, scalar: x}
}

// GT compares the physical key in unsigned byte order.
func (PrimaryKey[V, K]) GT(k K) Predicate[V] { return Predicate[V]{keyOp: ">", key: string(k)} }

// GT compares the selected field with a typed value.
func (f Field[V, T]) GT(x T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: ">"}, scalar: x}
}

// GE compares the physical key in unsigned byte order.
func (PrimaryKey[V, K]) GE(k K) Predicate[V] { return Predicate[V]{keyOp: ">=", key: string(k)} }

// GE compares the selected field with a typed value.
func (f Field[V, T]) GE(x T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: ">="}, scalar: x}
}

// IsNull tests for a missing or NULL value.
func (f Field[V, T]) IsNull() Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "is null"}}
}

// Between selects an inclusive interval.
func (f Field[V, T]) Between(lo, hi T) Predicate[V] {
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "between", Values: []any{lo, hi}}}
}

// In selects rows equal to one of the supplied values.
func (f Field[V, T]) In(xs ...T) Predicate[V] {
	v := make([]any, len(xs))
	for i, x := range xs {
		v[i] = x
	}
	return Predicate[V]{condition: Condition{Field: uint16(f), Op: "in", Values: v}}
}

type keyRange struct {
	lo, hi, point string
	empty         bool
}

func successor(k string) string {
	if len(k) < MaxKeyBytes-5 {
		return k + "\x00"
	}
	i := len(k) - 1
	for i >= 0 && k[i] == 255 {
		i--
	}
	if i < 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(i + 1)
	b.WriteString(k[:i])
	b.WriteByte(k[i] + 1)
	return b.String()
}
func (r *keyRange) add(op, k string) error {
	if len(k) == 0 || len(k) > MaxKeyBytes-5 {
		return ErrInvalidRecord
	}
	switch op {
	case "=":
		if r.point != "" && r.point != k {
			r.empty = true
		}
		r.point = k
	case ">":
		k = successor(k)
		if k == "" {
			r.empty = true
		}
		fallthrough
	case ">=":
		r.lo = max(r.lo, k)
	case "<=":
		k = successor(k)
		fallthrough
	case "<":
		if k != "" && (r.hi == "" || k < r.hi) {
			r.hi = k
		}
	}
	r.empty = r.empty || r.hi != "" && r.lo >= r.hi || r.point != "" && (r.point < r.lo || r.hi != "" && r.point >= r.hi)
	return nil
}

type boundTest struct {
	scalar columnar.Value
	single bool
	query.Test
	field FieldSchema
}

func (t *boundTest) int64Comparison() bool {
	return t.single && t.field.Type == FieldInt64 && t.scalar.Type == FieldInt64
}

func (t *boundTest) matches(row RecordView) bool {
	if t.int64Comparison() {
		n, ok, _ := row.Int64(t.Field)
		if !ok {
			return false
		}
		v := int64(t.scalar.Bits)
		switch t.Op {
		case "=":
			return n == v
		case "<":
			return n < v
		case "<=":
			return n <= v
		case ">":
			return n > v
		case ">=":
			return n >= v
		}
	}
	test := t.Test
	if t.single {
		test.Values = []columnar.Value{t.scalar}
	}
	return test.Match(columnar.Read(row, t.field))
}

type int64Range struct{ lo, hi int64 }

func (r *int64Range) intersect(t *boundTest, field uint16) bool {
	if t.Field != field || !t.int64Comparison() {
		return false
	}
	v := int64(t.scalar.Bits)
	switch t.Op {
	case "=":
		r.lo, r.hi = max(r.lo, v), min(r.hi, v)
	case ">=":
		r.lo = max(r.lo, v)
	case ">":
		if v == math.MaxInt64 {
			r.lo, r.hi = 1, 0
		} else {
			r.lo = max(r.lo, v+1)
		}
	case "<=":
		r.hi = min(r.hi, v)
	case "<":
		if v == math.MinInt64 {
			r.lo, r.hi = 1, 0
		} else {
			r.hi = min(r.hi, v-1)
		}
	default:
		return false
	}
	return true
}

func (p Predicate[V]) bind(t *TableSchema) (boundTest, error) {
	if t == nil {
		return boundTest{}, ErrTableNotFound
	}
	c := p.condition
	if int(c.Field) >= len(t.Fields) {
		return boundTest{}, ErrInvalidQuery
	}
	b := boundTest{field: t.Fields[c.Field], Test: query.Test{Field: c.Field, Op: c.Op}}
	if p.scalar != nil {
		var ok bool
		b.scalar, ok = columnar.From(b.field.Type, p.scalar)
		if !ok {
			return b, ErrInvalidQuery
		}
		b.single = true
		return b, nil
	}
	tests, e := query.Compile(t, []Condition{c})
	if e == nil {
		b.Test = tests[0]
	}
	return b, e
}
func (t boundTest) condition() Condition {
	c := Condition{Field: t.Field, Op: t.Op}
	if t.single {
		c.Values = []any{t.scalar.Any()}
	} else {
		for _, v := range t.Values {
			c.Values = append(c.Values, v.Any())
		}
	}
	return c
}
