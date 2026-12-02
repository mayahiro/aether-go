package query

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"

	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/record"
	"github.com/mayahiro/aether-go/internal/simd"
)

var ErrInvalid = errors.New("aether: invalid query")

// Condition compares one field with typed Go values. Conditions are combined with AND.
type Condition struct {
	Field  uint16
	Op     string
	Values []any
}
type Test struct {
	Field  uint16
	Op     string
	Values []columnar.Value
}

func Compile(t *record.TableSchema, conds []Condition) ([]Test, error) {
	out := make([]Test, 0, len(conds))
	for _, c := range conds {
		if int(c.Field) >= len(t.Fields) {
			return nil, ErrInvalid
		}
		n := len(c.Values)
		switch c.Op {
		case "is null":
			if n != 0 {
				return nil, ErrInvalid
			}
		case "between":
			if n != 2 {
				return nil, ErrInvalid
			}
		case "in":
		case "=", "<", "<=", ">", ">=":
			if n != 1 {
				return nil, ErrInvalid
			}
		default:
			return nil, ErrInvalid
		}
		test := Test{Field: c.Field, Op: c.Op}
		for _, v := range c.Values {
			a, ok := columnar.From(t.Fields[c.Field].Type, v)
			if !ok {
				return nil, ErrInvalid
			}
			test.Values = append(test.Values, a)
		}
		out = append(out, test)
	}
	return out, nil
}
func (t Test) Match(v columnar.Value) bool {
	if t.Op == "is null" {
		return v.Type == 0
	}
	if v.Type == 0 || v.NaN() {
		return false
	}
	if t.Op == "in" {
		return slices.Contains(t.Values, v)
	}
	w := t.Values[0]
	if w.Type == 0 || w.NaN() {
		return false
	}
	c := columnar.Compare(v, w)
	switch t.Op {
	case "=":
		return c == 0
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	case ">=":
		return c >= 0
	case "between":
		return t.Values[1].Type != 0 && !t.Values[1].NaN() && c >= 0 && columnar.Compare(v, t.Values[1]) <= 0
	}
	return false
}

// Coverage returns -1 for no matches, 1 for every row, and 0 for a mixed group.
func (t Test) Coverage(z *columnar.Zone) int {
	if t.Op == "is null" {
		if z.Nulls == 0 {
			return -1
		}
		if z.Nulls == z.Rows {
			return 1
		}
		return 0
	}
	if z.Min.Type == 0 {
		return -1
	}
	lo, hi := z.Min, z.Max
	if t.Match(lo) && t.Match(hi) && z.Nulls+z.NaNs == 0 && (t.Op != "in" || lo == hi) {
		return 1
	}
	if t.Match(lo) || t.Match(hi) {
		return 0
	}
	switch t.Op {
	case "=", "in":
		for _, v := range t.Values {
			if !v.NaN() && columnar.Compare(lo, v) <= 0 && columnar.Compare(hi, v) >= 0 {
				return 0
			}
		}
	case "between":
		a, b := t.Values[0], t.Values[1]
		if a.Type != 0 && b.Type != 0 && !a.NaN() && !b.NaN() && columnar.Compare(a, b) <= 0 && columnar.Compare(lo, b) <= 0 && columnar.Compare(hi, a) >= 0 {
			return 0
		}
	}
	return -1
}
func Window(k, w int) (int, error) {
	if k < 0 || w < 0 || k > math.MaxInt/4 {
		return 0, ErrInvalid
	}
	if w == 0 {
		w = max(64, 4*k)
	}
	if w < k || w > math.MaxInt/4 {
		return 0, ErrInvalid
	}
	return w, nil
}
func Weights(w *[2]float64) ([2]float64, error) {
	if w == nil {
		return [2]float64{1, 1}, nil
	}
	for _, x := range w {
		if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 {
			return [2]float64{}, ErrInvalid
		}
	}
	if *w == [2]float64{} {
		return [2]float64{}, ErrInvalid
	}
	return *w, nil
}
func Fuse(f, v []fts.Hit, mode, metric string, weights [2]float64, k int) []fts.Hit {
	scores := map[string]float64{}
	for side, hits := range [2][]fts.Hit{f, v} {
		if weights[side] == 0 {
			continue
		}
		for i, h := range hits {
			contribution := weights[side] / float64(61+i)
			if mode == "linear" {
				x := h.Score
				switch {
				case side == 0:
					x = x / (1 + x)
				case metric == simd.Cosine:
					x = 1 - x/2
				case metric == simd.L2:
					x = 1 / (1 + x)
				default:
					x = (1 + x/(1+math.Abs(x))) / 2
				}
				contribution = float64(weights[side] * x)
			}
			scores[h.Key] += contribution
		}
	}
	out := make([]fts.Hit, 0, len(scores))
	for k, s := range scores {
		out = append(out, fts.Hit{Key: k, Score: s})
	}
	fts.Rank(out, true)
	return out[:min(k, len(out))]
}

type Measure struct {
	Op    string
	Field uint16
}
type Bucket struct {
	Keys  []columnar.Value
	Zones []columnar.Zone
}
type Aggregator struct {
	Table    *record.TableSchema
	Group    []uint16
	Measures []Measure
	byKey    map[string]*Bucket
	Single   *Bucket
}

func NewAggregate(t *record.TableSchema, group []uint16, measures []Measure) (*Aggregator, error) {
	if len(measures) == 0 {
		return nil, ErrInvalid
	}
	for _, i := range group {
		if int(i) >= len(t.Fields) {
			return nil, ErrInvalid
		}
	}
	for _, m := range measures {
		if m.Op == "count(*)" {
			continue
		}
		if int(m.Field) >= len(t.Fields) {
			return nil, ErrInvalid
		}
		switch m.Op {
		case "count", "min", "max":
		case "avg", "sum":
			typ := t.Fields[m.Field].Type
			if typ != record.Int64 && typ != record.Uint64 && typ != record.Float64 {
				return nil, ErrInvalid
			}
		default:
			return nil, ErrInvalid
		}
	}
	a := &Aggregator{Table: t, Group: group, Measures: measures}
	if len(group) == 0 {
		a.Single = &Bucket{Zones: make([]columnar.Zone, len(measures))}
	} else {
		a.byKey = map[string]*Bucket{}
	}
	return a, nil
}
func (a *Aggregator) bucket(get func(uint16) columnar.Value) *Bucket {
	if a.Single != nil {
		return a.Single
	}
	var p []byte
	for _, id := range a.Group {
		v := get(id)
		p = append(p, byte(v.Type))
		p = binary.LittleEndian.AppendUint64(p, v.Bits)
		p = binary.LittleEndian.AppendUint32(p, uint32(len(v.Text)))
		p = append(p, v.Text...)
	}
	if b := a.byKey[string(p)]; b != nil {
		return b
	}
	b := &Bucket{Keys: make([]columnar.Value, len(a.Group)), Zones: make([]columnar.Zone, len(a.Measures))}
	for i, id := range a.Group {
		b.Keys[i] = get(id).Owned()
	}
	a.byKey[string(p)] = b
	return b
}
func (a *Aggregator) Add(get func(uint16) columnar.Value) {
	b := a.bucket(get)
	for i, m := range a.Measures {
		if m.Op == "count(*)" {
			b.Zones[i].Rows++
		} else {
			b.Zones[i].Add(get(m.Field))
		}
	}
}
func (a *Aggregator) AddGroup(g *columnar.Group) {
	for i, m := range a.Measures {
		if m.Op == "count(*)" {
			a.Single.Zones[i].Rows += uint64(len(g.Keys))
		} else {
			a.Single.Zones[i].Merge(&g.Columns[m.Field].Zone)
		}
	}
}

// AggregateRow owns the grouping keys and the requested measure values in order.
type AggregateRow struct{ Keys, Values []any }

func (a *Aggregator) Result() ([]AggregateRow, error) {
	buckets := []*Bucket{a.Single}
	if a.Single == nil {
		buckets = make([]*Bucket, 0, len(a.byKey))
		for _, b := range a.byKey {
			buckets = append(buckets, b)
		}
		slices.SortFunc(buckets, func(a, b *Bucket) int {
			for i, k := range a.Keys {
				if c := columnar.Compare(k, b.Keys[i]); c != 0 {
					return c
				}
			}
			return 0
		})
	}
	rows := make([]AggregateRow, len(buckets))
	for i, b := range buckets {
		r := &rows[i]
		for _, k := range b.Keys {
			r.Keys = append(r.Keys, k.Any())
		}
		for j, m := range a.Measures {
			z := &b.Zones[j]
			var val any
			var err error
			switch m.Op {
			case "count(*)":
				val = z.Rows
			case "count":
				val = z.Rows - z.Nulls
			case "min":
				val = z.Min.Any()
			case "max":
				val = z.Max.Any()
			default:
				val, err = z.Numeric(a.Table.Fields[m.Field].Type, m.Op == "avg")
			}
			if err != nil {
				return nil, err
			}
			r.Values = append(r.Values, val)
		}
	}
	return rows, nil
}

func (a *Aggregator) RemoveGroupRow(g *columnar.Group, i int) {
	for j, m := range a.Measures {
		if m.Op == "count(*)" {
			a.Single.Zones[j].Rows--
		} else {
			a.Single.Zones[j].Subtract(g.Columns[m.Field].Values[i])
		}
	}
}
