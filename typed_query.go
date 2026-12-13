package aether

import (
	"context"
	"encoding/json"
	"iter"
	"math"
	"slices"
	"unsafe"

	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/query"
)

// QueryOption binds a context or named model to a borrowed query.
type QueryOption func(*queryOptions)
type queryOptions struct {
	ctx    context.Context
	models map[string]*StaticEmbedder
}

// WithQueryContext supplies cancellation for query evaluation.
func WithQueryContext(ctx context.Context) QueryOption { return func(o *queryOptions) { o.ctx = ctx } }

// WithQueryModel supplies a named immutable embedding model.
func WithQueryModel(name string, m *StaticEmbedder) QueryOption {
	return func(o *queryOptions) {
		if o.models == nil {
			o.models = map[string]*StaticEmbedder{}
		}
		o.models[name] = m
	}
}

// GeneratedSearchDefinition decodes a canonical definition embedded by aether-gen.
func GeneratedSearchDefinition(raw string) *SearchDefinition {
	var d SearchDefinition
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		panic(err)
	}
	return &d
}

// TypedQuery borrows its reader. Query methods return independent plans.
type TypedQuery[V any] struct {
	snap        Snapshot
	table       Collection
	view        func(string, RecordView) V
	options     queryOptions
	bounds      keyRange
	first       boundTest
	predicate   whereStep[V]
	tests       []boundTest
	where       []whereStep[V]
	search      HybridQuery
	exact       bool
	descending  bool
	vectorField uint16
	err         error
}

// TypedRows binds a generated view to the supplied snapshot.
func TypedRows[V any](s Snapshot, t *TableSchema, view func(string, RecordView) V, d *SearchDefinition, opts ...QueryOption) TypedQuery[V] {
	c, e := BindTable(s, t)
	q := TypedQuery[V]{snap: s, table: c, view: view, err: e, search: HybridQuery{Definition: d, K: 10, RequireFTS: true}, options: queryOptions{ctx: context.Background()}}
	if len(opts) > 0 {
		settings := q.options
		for _, o := range opts {
			o(&settings)
		}
		q.options = settings
	}
	if q.options.ctx == nil {
		q.err = ErrInvalidQuery
	}
	return q
}

// TypedTxRows binds a generated view to a staged table for reading inside Update.
func TypedTxRows[V any](tx WriteTx, t *TableSchema, view func(string, RecordView) V) TypedQuery[V] {
	c, e := BindTxTable(tx, t)
	return TypedQuery[V]{table: c, err: e, view: view, options: queryOptions{ctx: context.Background()}}
}

// Desc orders rows and Where evaluations by descending primary key.
// Combining Desc with ranked text or vector search returns ErrInvalidQuery.
func (q TypedQuery[V]) Desc() TypedQuery[V] { q.descending = true; return q }

// Filter intersects key constraints and declarative column tests.
func (q TypedQuery[V]) Filter(ps ...Predicate[V]) TypedQuery[V] {
	for _, p := range ps {
		if q.err != nil {
			break
		}
		if p.keyOp != "" {
			q.err = q.bounds.add(p.keyOp, p.key)
			continue
		}
		test, e := p.bind(q.table.definition())
		if e != nil {
			q.err = e
			break
		}
		if q.first.Op == "" {
			q.first = test
		} else {
			q.tests = append(slices.Clip(q.tests), test)
		}
	}
	return q
}

// Where evaluates predicates in the order supplied, after declarative filters.
func (q TypedQuery[V]) Where(fn func(V) bool) TypedQuery[V] {
	if fn == nil {
		q.err = ErrInvalidQuery
	}
	q.addWhere(whereStep[V]{fn: fn})
	return q
}

type whereStep[V any] struct {
	fn   func(V) bool
	test boundTest
}

func (w *whereStep[V]) matches(row RecordView, v V, s *snapshot) bool {
	if w.fn != nil {
		return w.fn(v) && (s == nil || s.g != nil)
	}
	return w.test.matches(row)
}
func (q *TypedQuery[V]) hasWhere() bool { return q.predicate.fn != nil || q.predicate.test.Op != "" }
func (q *TypedQuery[V]) addWhere(step whereStep[V]) {
	if !q.hasWhere() {
		q.predicate = step
	} else {
		q.where = append(slices.Clip(q.where), step)
	}
}

// FusedWhere evaluates compiler-verified column comparisons at their original predicate position.
func (q TypedQuery[V]) FusedWhere(ps ...Predicate[V]) TypedQuery[V] {
	for _, p := range ps {
		if q.err != nil {
			break
		}
		t, e := p.bind(q.table.definition())
		if e != nil {
			q.err = e
			break
		}
		q.addWhere(whereStep[V]{test: t})
	}
	return q
}

// AllowFullScan permits a table-wide row iteration during compilation with aether-fuse.
func (q TypedQuery[V]) AllowFullScan() TypedQuery[V] { return q }

// MatchFTS selects a full-text field, text and optional query mode.
func (q TypedQuery[V]) MatchFTS(field Column[V], text string, mode ...string) TypedQuery[V] {
	f := &FTSQuery{Field: field.FieldID(), Text: text}
	if len(mode) > 1 {
		q.err = ErrInvalidQuery
	} else if len(mode) == 1 {
		f.Mode = mode[0]
	}
	q.search.FTS = f
	return q
}

// NearVector searches a generated vector token using the supplied components.
func (q TypedQuery[V]) NearVector(f Column[V], v []float32) TypedQuery[V] {
	q.search.Vector = &VectorQuery{Vector: v}
	q.vectorField = f.FieldID()
	return q
}

// RequireFTS controls whether hybrid results must match the full-text clause.
func (q TypedQuery[V]) RequireFTS(b bool) TypedQuery[V] { q.search.RequireFTS = b; return q }

// Fusion selects rrf or linear ranking.
func (q TypedQuery[V]) Fusion(mode string) TypedQuery[V] { q.search.Fusion = mode; return q }

// Weights sets the full-text and vector weights. At least one must be positive.
// Each nonzero weight must be in [1e-100, 1e100].
func (q TypedQuery[V]) Weights(fts, vector float64) TypedQuery[V] {
	q.search.Weights = &[2]float64{fts, vector}
	return q
}

// Window sets the per-clause hybrid candidate window.
func (q TypedQuery[V]) Window(n int) TypedQuery[V] { q.search.Window = n; return q }

// TopK limits the number of ranked results.
func (q TypedQuery[V]) TopK(k int) TypedQuery[V] { q.search.K = k; return q }

// Exact selects exhaustive vector search regardless of NearVector call order.
func (q TypedQuery[V]) Exact() TypedQuery[V] {
	q.exact = true
	return q
}
func (q *TypedQuery[V]) ready() error {
	if q.err != nil {
		return q.err
	}
	if q.descending && (q.search.FTS != nil || q.search.Vector != nil) {
		return ErrInvalidQuery
	}
	if q.table.tx != nil {
		if _, e := bindCollection(q.table, q.table.table); e != nil {
			return e
		}
	}
	if e := q.table.active(); e != nil {
		return e
	}
	return q.options.ctx.Err()
}
func borrowedKey(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }
func keyBytes(s string) []byte {
	if s == "" {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}
func (q *TypedQuery[V]) scanRows(stopped *bool, visit func([]byte, RecordView) bool) error {
	if err := q.ready(); err != nil {
		return err
	}
	r := q.bounds
	if r.empty {
		return nil
	}
	if r.point != "" {
		key := keyBytes(r.point)
		row, ok, e := q.table.Get(key)
		if e != nil {
			return e
		}
		if ok {
			if q.table.tx != nil {
				q.table.tx.scanning++
				defer func() { q.table.tx.scanning-- }()
			}
			visit(key, row)
		}
	} else if e := q.table.scanOrder(keyBytes(r.lo), keyBytes(r.hi), q.descending, visit); e != nil {
		return e
	}
	if *stopped {
		return nil
	}
	return q.options.ctx.Err()
}

func (q *TypedQuery[V]) walk(visit func(string, RecordView, V) bool) error {
	ctx := q.options.ctx
	stopped := false
	var whereErr error
	err := q.scanRows(&stopped, func(k []byte, row RecordView) bool {
		if ctx.Err() != nil {
			return false
		}
		key := borrowedKey(k)
		if !q.matchesFields(row) {
			return true
		}
		v := q.view(key, row)
		if !q.matchesWhere(row, v) {
			if s := q.table.snap; s != nil && s.g == nil {
				whereErr = ErrClosed
				return false
			}
			return true
		}
		stopped = !visit(key, row, v)
		return !stopped
	})
	if whereErr != nil {
		return whereErr
	}
	return err
}

func (q *TypedQuery[V]) matchesFields(row RecordView) bool {
	if q.first.Op != "" && !q.first.matches(row) {
		return false
	}
	for i := range q.tests {
		if !q.tests[i].matches(row) {
			return false
		}
	}
	return true
}
func (q *TypedQuery[V]) matchesWhere(row RecordView, v V) bool {
	if q.hasWhere() && !q.predicate.matches(row, v, q.table.snap) {
		return false
	}
	for i := range q.where {
		if !q.where[i].matches(row, v, q.table.snap) {
			return false
		}
	}
	return true
}
func (q *TypedQuery[V]) int64Ranges() (filters, predicates int64Range, ok bool) {
	if q.snap == nil || q.search.FTS != nil || q.search.Vector != nil || q.bounds == (keyRange{}) || q.bounds.point != "" || q.first.field.Nullable || q.predicate.fn != nil {
		return
	}
	field := q.first.Field
	filters = int64Range{math.MinInt64, math.MaxInt64}
	if !filters.intersect(&q.first, field) {
		return
	}
	for i := range q.tests {
		if !filters.intersect(&q.tests[i], field) {
			return
		}
	}
	predicates = int64Range{math.MinInt64, math.MaxInt64}
	if !predicates.intersect(&q.predicate.test, field) {
		return
	}
	for i := range q.where {
		if q.where[i].fn != nil || !predicates.intersect(&q.where[i].test, field) {
			return
		}
	}
	return filters, predicates, true
}

func (q *TypedQuery[V]) borrow() (*tableQuery, func(), error) {
	if e := q.ready(); e != nil {
		return nil, nil, e
	}
	if q.snap == nil {
		return nil, nil, ErrInvalidQuery
	}
	p := &tableQuery{ctx: q.options.ctx, table: q.table, s: &snapshot{head: q.snap.CommitHash()}, models: q.options.models}
	if s, ok := q.snap.(*snapshot); ok && s.db != nil {
		a := &s.db.analytics
		a.mu.Lock()
		if !s.db.closing.Load() {
			a.wg.Add(1)
			p.s = s
			p.db = s.db
			a.mu.Unlock()
			ctx, cancel := context.WithCancel(p.ctx)
			p.ctx = ctx
			stop := context.AfterFunc(s.db.life, cancel)
			return p, func() { stop(); cancel(); a.wg.Done() }, nil
		}
		a.mu.Unlock()
	}
	return p, func() {}, nil
}

// Search returns ranked keys and scores from the borrowed snapshot.
func (q TypedQuery[V]) Search() (SearchResult, error) { return q.searchRows() }

// FusedSearch evaluates compiled residual conditions before ranking.
func (q TypedQuery[V]) FusedSearch() (SearchResult, error) { return q.searchRows() }
func (q TypedQuery[V]) searchRows() (SearchResult, error) {
	if e := q.ready(); e != nil {
		return SearchResult{}, e
	}
	if q.snap == nil {
		return SearchResult{}, ErrInvalidQuery
	}
	h := q.search
	if h.Definition == nil {
		return SearchResult{}, ErrInvalidSearchDefinition
	}
	if h.Vector != nil {
		v := h.Definition.Vector
		if v == nil || !(v.Field != nil && *v.Field == q.vectorField || v.AutoEmbedFromField != nil && *v.AutoEmbedFromField == q.vectorField) {
			return SearchResult{}, ErrInvalidSearchDefinition
		}
		vector := *h.Vector
		vector.Exact = vector.Exact || q.exact
		h.Vector = &vector
	}
	var keys map[string]bool
	if q.bounds != (keyRange{}) || q.hasWhere() {
		keys = map[string]bool{}
		if e := q.walk(func(k string, _ RecordView, _ V) bool { keys[k] = true; return true }); e != nil {
			return SearchResult{}, e
		}
	}
	p, done, e := q.borrow()
	if e != nil {
		return SearchResult{}, e
	}
	defer done()
	if keys != nil {
		p.selectKeys = func() (map[string]bool, error) { return keys, nil }
	} else {
		h.Where = q.conditions()
	}
	switch {
	case h.FTS == nil && h.Vector != nil:
		v := *h.Vector
		v.K = h.K
		v.Definition = h.Definition
		v.Where = h.Where
		return p.searchVector(v)
	case h.FTS != nil && h.Vector == nil:
		f := *h.FTS
		f.K = h.K
		f.Definition = h.Definition
		f.Where = h.Where
		return p.searchFTS(f)
	default:
		return p.hybrid(h)
	}
}
func (q *TypedQuery[V]) each(yield func(V, error) bool) {
	var e error
	if q.search.FTS != nil || q.search.Vector != nil {
		var r SearchResult
		r, e = q.searchRows()
		if e == nil {
			for _, h := range r.Hits {
				if e = q.options.ctx.Err(); e != nil {
					break
				}
				var row RecordView
				var ok bool
				row, ok, e = q.table.Get(h.Key)
				if e != nil {
					break
				}
				if !ok {
					e = ErrCorrupt
					break
				}
				if !yield(q.view(borrowedKey(h.Key), row), nil) {
					return
				}
			}
		}
	} else {
		e = q.walk(func(_ string, _ RecordView, v V) bool { return yield(v, nil) })
	}
	if e != nil {
		var zero V
		yield(zero, e)
	}
}

// Iter yields borrowed views in primary-key order or ranked search order.
func (q TypedQuery[V]) Iter() iter.Seq2[V, error] {
	return func(yield func(V, error) bool) { q.each(yield) }
}

// FusedIter runs the compiler-selected typed field comparisons.
func (q TypedQuery[V]) FusedIter() iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		filters, predicates, ok := q.int64Ranges()
		if !ok {
			q.each(yield)
			return
		}
		ctx := q.options.ctx
		stopped := false
		err := q.scanRows(&stopped, func(k []byte, row RecordView) bool {
			if ctx.Err() != nil {
				return false
			}
			n, ok, _ := row.Int64(q.first.Field)
			if !ok || n < filters.lo || n > filters.hi {
				return true
			}
			v := q.view(borrowedKey(k), row)
			if n < predicates.lo || n > predicates.hi {
				return true
			}
			stopped = !yield(v, nil)
			return !stopped
		})
		if err != nil {
			var zero V
			yield(zero, err)
		}
	}
}
func (q *TypedQuery[V]) measure(op string, id uint16) (any, error) {
	if e := q.ready(); e != nil {
		return nil, e
	}
	m := []Measure{{Op: op, Field: id}}
	if q.snap != nil && q.bounds == (keyRange{}) && !q.hasWhere() && q.search.FTS == nil && q.search.Vector == nil {
		p, done, e := q.borrow()
		if e != nil {
			return nil, e
		}
		defer done()
		r, e := p.aggregate(AggregateQuery{Where: q.conditions(), Measures: m})
		if e != nil {
			return nil, e
		}
		return r.Rows[0].Values[0], nil
	}
	table := q.table.definition()
	agg, e := query.NewAggregate(table, nil, m)
	if e != nil {
		return nil, e
	}
	add := func(row RecordView) {
		agg.Add(func(i uint16) columnar.Value { return columnar.Read(row, table.Fields[i]) })
	}
	if q.search.FTS != nil || q.search.Vector != nil {
		r, e := q.searchRows()
		if e != nil {
			return nil, e
		}
		for _, hit := range r.Hits {
			row, ok, e := q.table.Get(hit.Key)
			if e != nil {
				return nil, e
			}
			if !ok {
				return nil, ErrCorrupt
			}
			add(row)
		}
	} else {
		e = q.walk(func(_ string, row RecordView, _ V) bool { add(row); return true })
		if e != nil {
			return nil, e
		}
	}
	r, e := agg.Result()
	if e != nil {
		return nil, e
	}
	return r[0].Values[0], nil
}

// Count returns the number of eligible rows.
func (q TypedQuery[V]) Count() (uint64, error) {
	v, e := q.measure("count(*)", 0)
	if e != nil {
		return 0, e
	}
	return v.(uint64), nil
}

// Sum returns the exact aggregate value, or nil for SQL NULL.
func (q TypedQuery[V]) Sum(f Column[V]) (any, error) { return q.measure("sum", f.FieldID()) }

// Min returns the exact aggregate value, or nil for SQL NULL.
func (q TypedQuery[V]) Min(f Column[V]) (any, error) { return q.measure("min", f.FieldID()) }

// Max returns the exact aggregate value, or nil for SQL NULL.
func (q TypedQuery[V]) Max(f Column[V]) (any, error) { return q.measure("max", f.FieldID()) }

// Avg returns the exact aggregate value, or nil for SQL NULL.
func (q TypedQuery[V]) Avg(f Column[V]) (any, error) { return q.measure("avg", f.FieldID()) }

func (q *TypedQuery[V]) conditions() []Condition {
	if q.first.Op == "" {
		return nil
	}
	out := make([]Condition, 1, len(q.tests)+1)
	out[0] = q.first.condition()
	for _, t := range q.tests {
		out = append(out, t.condition())
	}
	return out
}

// FusedSum applies compiler-selected residual comparisons to the aggregate.
func (q TypedQuery[V]) FusedSum(f Column[V]) (any, error) { return q.measure("sum", f.FieldID()) }

// FusedMin applies compiler-selected residual comparisons to the aggregate.
func (q TypedQuery[V]) FusedMin(f Column[V]) (any, error) { return q.measure("min", f.FieldID()) }

// FusedMax applies compiler-selected residual comparisons to the aggregate.
func (q TypedQuery[V]) FusedMax(f Column[V]) (any, error) { return q.measure("max", f.FieldID()) }

// FusedAvg applies compiler-selected residual comparisons to the aggregate.
func (q TypedQuery[V]) FusedAvg(f Column[V]) (any, error) { return q.measure("avg", f.FieldID()) }

// FusedCount counts eligible rows using the compiler-selected comparisons.
func (q TypedQuery[V]) FusedCount() (uint64, error) {
	v, e := q.measure("count(*)", 0)
	if e != nil {
		return 0, e
	}
	return v.(uint64), nil
}
