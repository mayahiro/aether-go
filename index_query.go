package aether

import (
	"bytes"
	"iter"
	"math"
	"slices"

	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/prolly"
)

// IndexEntry borrows a primary key and owns its continuation cursor.
type IndexEntry[K ~string] struct {
	Key    K
	Cursor []byte
}

// IndexRow borrows a typed row and owns its continuation cursor.
type IndexRow[V any] struct {
	Row    V
	Cursor []byte
}

// IndexQuery scans one physical index. Each operation returns an independent plan.
type IndexQuery[K ~string, V any] struct {
	plan                      TypedQuery[V]
	def                       IndexDefinition
	prefix, lo, hi, after     []byte
	column, limit             int
	terminal, empty, filtered bool
}

func newIndexQuery[K ~string, V any](p TypedQuery[V], d IndexDefinition) IndexQuery[K, V] {
	q := IndexQuery[K, V]{plan: p, def: d, limit: -1}
	if p.err != nil {
		return q
	}
	if p.view == nil || !index.Valid(d, p.table.definition()) {
		q.plan.err = ErrInvalidIndex
		return q
	}
	q.def.Columns = slices.Clone(d.Columns)
	q.lo, q.hi = index.IDOf(d).Bounds()
	q.prefix = q.lo
	return q
}

// BindIndex binds an ordered index to the lifetime and read policy of a snapshot.
func BindIndex[K ~string, V any](s Snapshot, t *TableSchema, d IndexDefinition, view func(string, RecordView) V, opts ...QueryOption) IndexQuery[K, V] {
	return newIndexQuery[K](TypedRows(s, t, view, nil, opts...), d)
}

// BindTxIndex includes staged entries and prevents mutation during iteration.
func BindTxIndex[K ~string, V any](tx WriteTx, t *TableSchema, d IndexDefinition, view func(string, RecordView) V) IndexQuery[K, V] {
	return newIndexQuery[K](TypedTxRows(tx, t, view), d)
}
func (c Collection) physicalGet(k []byte) ([]byte, bool, error) {
	if c.tx != nil {
		return c.tx.rows.Get(k)
	}
	return prolly.Get(c.reader(), c.snap.tableRoot, k)
}
func (q IndexQuery[K, V]) ready() error {
	if q.plan.view == nil && q.plan.err == nil {
		return ErrInvalidQuery
	}
	if err := q.plan.ready(); err != nil {
		return err
	}
	v, ok, err := q.plan.table.physicalGet(index.IDOf(q.def).Prefix(3))
	if err != nil {
		return err
	}
	if !ok {
		return ErrIndexNotReady
	}
	if !bytes.Equal(v, index.DefinitionValue(q.def)) {
		return ErrIncompatibleIndex
	}
	return nil
}
func maxKey(a, b []byte) []byte {
	if bytes.Compare(a, b) < 0 {
		return b
	}
	return a
}
func minKey(a, b []byte) []byte {
	if bytes.Compare(a, b) > 0 {
		return b
	}
	return a
}
func (q IndexQuery[K, V]) constrain(op string, a, b any) IndexQuery[K, V] {
	if q.plan.err != nil {
		return q
	}
	if q.terminal || q.column >= len(q.def.Columns) {
		q.plan.err = ErrInvalidQuery
		return q
	}
	col := q.def.Columns[q.column]
	f := q.plan.table.table.Fields[col.FieldID]
	if op == "null" && !f.Nullable || op == "prefix" && f.Type != FieldBytes && f.Type != FieldString {
		q.plan.err = ErrInvalidQuery
		return q
	}
	encode := func(x any, prefix bool) []byte {
		if h, ok := x.(Hash32); ok {
			x = [32]byte(h)
		}
		k, err := index.AppendBound(slices.Clip(q.prefix), f, col.Desc, x, prefix)
		if err != nil {
			q.plan.err = ErrInvalidQuery
		}
		return k
	}
	nanOrNull := func(x any) bool { v, ok := x.(float64); return x == nil || ok && math.IsNaN(v) }
	q.column++
	q.terminal = op != "eq" && op != "null"
	if op != "null" && (nanOrNull(a) || op == "between" && nanOrNull(b)) {
		q.empty = true
		return q
	}
	first := encode(a, op == "prefix")
	if q.plan.err != nil {
		return q
	}
	upper := index.NextPrefix(first)
	switch op {
	case "eq", "null", "prefix":
		q.lo, q.hi = first, upper
		q.prefix = first
		return q
	}
	lo, hi := q.lo, q.hi
	if f.Type == FieldFloat64 {
		x, y := encode(math.Inf(-1), false), encode(math.Inf(1), false)
		if col.Desc {
			x, y = y, x
		}
		lo, hi = x, index.NextPrefix(y)
	} else if f.Nullable {
		tag := byte(1)
		if col.Desc {
			tag = 254
		}
		lo = append(slices.Clip(q.prefix), tag)
		hi = index.NextPrefix(lo)
	}
	if col.Desc {
		switch op {
		case "lt":
			op = "gt"
		case "gt":
			op = "lt"
		case "le":
			op = "ge"
		case "ge":
			op = "le"
		}
	}
	switch op {
	case "lt":
		hi = minKey(hi, first)
	case "le":
		hi = minKey(hi, upper)
	case "gt":
		lo = maxKey(lo, upper)
	case "ge":
		lo = maxKey(lo, first)
	case "between":
		last := encode(b, false)
		if col.Desc {
			first, last = last, first
		}
		lo = maxKey(lo, first)
		hi = minKey(hi, index.NextPrefix(last))
	}
	q.lo, q.hi = lo, hi
	return q
}

// EQ binds the next column to a non-NULL value.
func (q IndexQuery[K, V]) EQ(v any) IndexQuery[K, V] { return q.constrain("eq", v, nil) }

// IsNull binds the next nullable column to NULL.
func (q IndexQuery[K, V]) IsNull() IndexQuery[K, V] { return q.constrain("null", nil, nil) }

// GE includes values greater than or equal to v.
func (q IndexQuery[K, V]) GE(v any) IndexQuery[K, V] { return q.constrain("ge", v, nil) }

// GT includes values greater than v.
func (q IndexQuery[K, V]) GT(v any) IndexQuery[K, V] { return q.constrain("gt", v, nil) }

// LE includes values less than or equal to v.
func (q IndexQuery[K, V]) LE(v any) IndexQuery[K, V] { return q.constrain("le", v, nil) }

// LT includes values less than v.
func (q IndexQuery[K, V]) LT(v any) IndexQuery[K, V] { return q.constrain("lt", v, nil) }

// Between includes both endpoints in logical column order.
func (q IndexQuery[K, V]) Between(a, b any) IndexQuery[K, V] { return q.constrain("between", a, b) }

// Prefix matches an unterminated string or byte prefix.
func (q IndexQuery[K, V]) Prefix(v any) IndexQuery[K, V] { return q.constrain("prefix", v, nil) }

// Desc reverses physical traversal, including primary-key ties.
func (q IndexQuery[K, V]) Desc() IndexQuery[K, V] { q.plan.descending = true; return q }

// Limit bounds the number of matching results.
func (q IndexQuery[K, V]) Limit(n int) IndexQuery[K, V] {
	if n < 0 {
		q.plan.err = ErrInvalidQuery
	}
	q.limit = n
	return q
}

// After copies and validates the suffix of a complete physical entry key.
func (q IndexQuery[K, V]) After(cursor []byte) IndexQuery[K, V] {
	if q.plan.err != nil {
		return q
	}
	if len(cursor) == 0 || len(cursor) > MaxKeyBytes-7 || q.plan.table.table == nil {
		q.plan.err = ErrInvalidQuery
		return q
	}
	k := append(index.IDOf(q.def).Prefix(2), cursor...)
	if _, _, err := index.SplitKey(q.def, q.plan.table.table, k); err != nil {
		q.plan.err = ErrInvalidQuery
		return q
	}
	q.after = k
	return q
}

// Filter applies generated predicates before the limit.
func (q IndexQuery[K, V]) Filter(ps ...Predicate[V]) IndexQuery[K, V] {
	q.plan = q.plan.Filter(ps...)
	q.filtered = true
	return q
}

// Where applies a typed row predicate before the limit.
func (q IndexQuery[K, V]) Where(fn func(V) bool) IndexQuery[K, V] {
	q.plan = q.plan.Where(fn)
	q.filtered = true
	return q
}
func (q IndexQuery[K, V]) row(k, v, pk []byte) (RecordView, error) {
	c := q.plan.table
	r, ok, err := c.Get(pk)
	if err != nil {
		return r, err
	}
	if !ok {
		return r, ErrCorrupt
	}
	want, val, err := index.EncodeEntry(q.def, c.definition(), r, pk)
	if err != nil || !bytes.Equal(k, want) || !bytes.Equal(v, val) {
		return r, ErrCorrupt
	}
	return r, nil
}
func (q IndexQuery[K, V]) walk(rows bool, visit func([]byte, []byte, V) bool) error {
	if err := q.ready(); err != nil {
		return err
	}
	if q.empty || q.limit == 0 {
		return nil
	}
	c := q.plan.table
	lo, hi := q.lo, q.hi
	desc := q.plan.descending
	if len(q.after) > 0 {
		if desc {
			hi = minKey(hi, q.after)
		} else {
			lo = maxKey(lo, q.after)
		}
	}
	if bytes.Compare(lo, hi) >= 0 {
		return nil
	}
	var bad error
	n := 0
	stopped := false
	each := func(k, v []byte) bool {
		if bad = q.plan.options.ctx.Err(); bad != nil {
			return false
		}
		if !desc && bytes.Equal(k, q.after) {
			return true
		}
		pk, err := index.DecodeEntry(q.def, c.definition(), k, v)
		if err != nil {
			bad = err
			return false
		}
		var view V
		if rows || q.filtered {
			row, err := q.row(k, v, pk)
			if err != nil {
				bad = err
				return false
			}
			key := borrowedKey(pk)
			r := q.plan.bounds
			if r.empty || r.point != "" && key != r.point || key < r.lo || r.hi != "" && key >= r.hi {
				return true
			}
			view = q.plan.view(key, row)
			if !q.plan.matchesFields(row) || !q.plan.matchesWhere(row, view) {
				return true
			}
		}
		n++
		stopped = !visit(pk, k[7:], view)
		return !stopped && (q.limit < 0 || n < q.limit)
	}
	var err error
	if c.tx != nil {
		c.tx.scanning++
		defer func() { c.tx.scanning-- }()
		err = c.tx.rows.scan(lo, hi, desc, func(e Entry) bool { return each(e.Key, e.Value) })
	} else {
		scan := prolly.Scan
		if desc {
			scan = prolly.ReverseScan
		}
		err = scan(c.reader(), c.snap.tableRoot, lo, hi, each)
	}
	if err != nil {
		return err
	}
	if bad != nil {
		return bad
	}
	if stopped {
		return nil
	}
	return q.plan.options.ctx.Err()
}

// Keys streams primary keys without reading their rows.
func (q IndexQuery[K, V]) Keys() iter.Seq2[IndexEntry[K], error] {
	return func(yield func(IndexEntry[K], error) bool) {
		if q.filtered {
			yield(IndexEntry[K]{}, ErrInvalidQuery)
			return
		}
		err := q.walk(false, func(pk, c []byte, _ V) bool { return yield(IndexEntry[K]{K(borrowedKey(pk)), bytes.Clone(c)}, nil) })
		if err != nil {
			yield(IndexEntry[K]{}, err)
		}
	}
}

// Iter streams matching rows after checking their physical index entries.
func (q IndexQuery[K, V]) Iter() iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		err := q.walk(true, func(_, _ []byte, v V) bool { return yield(v, nil) })
		if err != nil {
			var zero V
			yield(zero, err)
		}
	}
}

// IterWithCursor returns a copied continuation cursor with each row.
func (q IndexQuery[K, V]) IterWithCursor() iter.Seq2[IndexRow[V], error] {
	return func(yield func(IndexRow[V], error) bool) {
		err := q.walk(true, func(_, c []byte, v V) bool { return yield(IndexRow[V]{v, bytes.Clone(c)}, nil) })
		if err != nil {
			yield(IndexRow[V]{}, err)
		}
	}
}

// Count counts matching results after the cursor, residual predicates and limit.
func (q IndexQuery[K, V]) Count() (uint64, error) {
	var n uint64
	err := q.walk(false, func(_, _ []byte, _ V) bool { n++; return true })
	return n, err
}
func (q IndexQuery[K, V]) unique(vals []any) (V, bool, error) {
	var zero V
	if err := q.ready(); err != nil {
		return zero, false, err
	}
	if !q.def.Unique || len(vals) != len(q.def.Columns) {
		return zero, false, ErrInvalidQuery
	}
	for _, v := range vals {
		q = q.EQ(v)
	}
	if q.plan.err != nil || q.empty {
		return zero, false, q.plan.err
	}
	pk, ok, err := q.plan.table.physicalGet(q.prefix)
	if !ok || err != nil {
		return zero, false, err
	}
	if _, err = index.DecodeEntry(q.def, q.plan.table.definition(), q.prefix, pk); err != nil {
		return zero, false, err
	}
	row, err := q.row(q.prefix, pk, pk)
	if err != nil {
		return zero, false, err
	}
	return q.plan.view(borrowedKey(pk), row), true, nil
}

// GetByUniqueIndex looks up a complete non-NULL tuple and checks its row.
func GetByUniqueIndex[K ~string, V any](s Snapshot, t *TableSchema, d IndexDefinition, view func(string, RecordView) V, vals ...any) (V, bool, error) {
	return BindIndex[K](s, t, d, view).unique(vals)
}

// GetByUniqueIndexTx looks up a complete unique tuple including staged writes.
func GetByUniqueIndexTx[K ~string, V any](tx WriteTx, t *TableSchema, d IndexDefinition, view func(string, RecordView) V, vals ...any) (V, bool, error) {
	return BindTxIndex[K](tx, t, d, view).unique(vals)
}
