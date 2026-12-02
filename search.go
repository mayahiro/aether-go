package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/query"
	vectors "github.com/mayahiro/aether-go/internal/vector"
)

func (q *tableQuery) walk(where []query.Test, visit func(string, func(uint16) columnar.Value), whole func(*columnar.Group), remove func(*columnar.Group, int)) error {
	stats := q.stats()
	d, e := q.projected()
	if e != nil {
		if q.ctx.Err() != nil {
			return q.ctx.Err()
		}
		d = nil
	}
	matches := func(get func(uint16) columnar.Value) bool {
		for _, p := range where {
			if !p.Match(get(p.Field)) {
				return false
			}
		}
		return true
	}
	if d == nil {
		return q.scan(func(k string, v RecordView) error {
			get := func(id uint16) columnar.Value { return columnar.Read(v, q.table.table.Fields[id]) }
			if matches(get) {
				visit(k, get)
			}
			return nil
		})
	}
	if len(d.changed) >= max(1, (d.base.n+9)/10) {
		q.db.scheduleProjection(q.s.head, q.table.table.TableID, stats)
	}
	for _, g := range d.base.groups {
		if e = q.ctx.Err(); e != nil {
			return e
		}
		cover := 1
		for _, p := range where {
			cover = min(cover, p.Coverage(&g.Columns[p.Field].Zone))
		}
		if cover < 0 {
			continue
		}
		if cover == 1 && whole != nil {
			if remove != nil {
				whole(g)
				for key := range d.changed {
					if idx, ok := slices.BinarySearch(g.Keys, key); ok {
						remove(g, idx)
					}
				}
				continue
			}
			affected := false
			for k := range d.changed {
				if k >= g.Keys[0] && k <= g.Keys[len(g.Keys)-1] {
					affected = true
					break
				}
			}
			if !affected {
				whole(g)
				continue
			}
		}
		for i, k := range g.Keys {
			if _, ok := d.changed[k]; ok {
				continue
			}
			if cover != 1 {
				ok := true
				for _, p := range where {
					if !p.Match(g.Columns[p.Field].Values[i]) {
						ok = false
						break
					}
				}
				if !ok {
					continue
				}
			}
			visit(k, func(id uint16) columnar.Value { return g.Columns[id].Values[i] })
		}
	}
	for k, r := range d.changed {
		if r != nil {
			get := func(id uint16) columnar.Value { return r.Values[id] }
			if matches(get) {
				visit(k, get)
			}
		}
	}
	return q.ctx.Err()
}

// Aggregate evaluates exact measures with optional filtering and grouping at one commit.
func (db *DB) Aggregate(ctx context.Context, target QueryTarget, tableID uint32, arg AggregateQuery) (AggregateResult, error) {
	q, e := db.openQuery(ctx, target, tableID)
	if e != nil {
		return AggregateResult{}, e
	}
	defer q.close()
	return q.aggregate(arg)
}
func (q *tableQuery) aggregate(arg AggregateQuery) (AggregateResult, error) {
	where, e := query.Compile(q.table.table, arg.Where)
	if e != nil {
		return AggregateResult{}, e
	}
	agg, e := query.NewAggregate(q.table.table, arg.GroupBy, arg.Measures)
	if e != nil {
		return AggregateResult{}, e
	}
	q.stats().aggregates.Add(1)
	var remove func(*columnar.Group, int)
	var whole func(*columnar.Group)
	if len(arg.GroupBy) == 0 {
		whole = agg.AddGroup
		remove = agg.RemoveGroupRow
		for _, m := range arg.Measures {
			if m.Op == "min" || m.Op == "max" {
				remove = nil
				break
			}
		}
	}
	e = q.walk(where, func(_ string, get func(uint16) columnar.Value) { agg.Add(get) }, whole, remove)
	if e != nil {
		return AggregateResult{}, e
	}
	rows, e := agg.Result()
	if e != nil {
		return AggregateResult{}, e
	}
	return AggregateResult{q.s.head, rows}, nil
}
func (q *tableQuery) definition(explicit *SearchDefinition) (SearchDefinition, error) {
	var d SearchDefinition
	var e error
	if explicit != nil {
		d, e = explicit.canonical()
		if e != nil {
			return d, e
		}
	} else if q.db != nil {
		a := &q.db.analytics
		a.mu.Lock()
		d = a.defs[q.table.table.TableID]
		a.mu.Unlock()
	}
	if d.TableID != q.table.table.TableID {
		return d, ErrInvalidSearchDefinition
	}
	field := func(id uint16, t FieldType) bool {
		return int(id) < len(q.table.table.Fields) && q.table.table.Fields[id].Type == t
	}
	for _, id := range d.IndexedFTS {
		if !field(id, FieldString) {
			return d, ErrInvalidSearchDefinition
		}
	}
	if v := d.Vector; v != nil {
		if v.Field != nil && !field(*v.Field, FieldBytes) || v.AutoEmbedFromField != nil && !field(*v.AutoEmbedFromField, FieldString) {
			return d, ErrInvalidSearchDefinition
		}
	}
	return d, nil
}
func (q *tableQuery) eligible(conditions []query.Test) (map[string]bool, error) {
	var allowed map[string]bool
	if q.selectKeys != nil {
		var err error
		allowed, err = q.selectKeys()
		if err != nil {
			return nil, err
		}
	}
	if len(conditions) == 0 {
		return allowed, nil
	}
	keys := map[string]bool{}
	err := q.walk(conditions, func(k string, _ func(uint16) columnar.Value) {
		if allowed == nil || allowed[k] {
			keys[k] = true
		}
	}, nil, nil)
	return keys, err
}
func validateFTS(d SearchDefinition, f *FTSQuery) error {
	if !utf8.ValidString(f.Text) || uint64(len(f.Text)) > math.MaxUint32 && uint64(utf8.RuneCountInString(f.Text)) > math.MaxUint32 {
		return ErrInvalidQuery
	}
	if !slices.Contains(d.IndexedFTS, f.Field) {
		return ErrInvalidSearchDefinition
	}
	if f.Mode != "" && f.Mode != "and" && f.Mode != "or" && f.Mode != "phrase" {
		return ErrInvalidQuery
	}
	return nil
}
func (q *tableQuery) fullText(f *FTSQuery, keys map[string]bool) ([]fts.Hit, error) {
	var conf Hash32
	binary.LittleEndian.PutUint16(conf[:], f.Field)
	idx, e := cached(q, q.id('F', conf), func(b []byte) (*fts.Index, error) {
		idx, e := decodeGob[*fts.Index](b)
		if e != nil || !idx.Valid() {
			return nil, ErrCorrupt
		}
		return idx, nil
	}, func() (*fts.Index, error) {
		idx := fts.New()
		err := q.scan(func(k string, v RecordView) error {
			s, _, e := v.String(f.Field)
			if e == nil {
				e = idx.Add(k, s)
			}
			return e
		})
		return idx, err
	}, encodeGob[*fts.Index])
	if e != nil {
		return nil, e
	}
	var accept func(string) bool
	if keys != nil {
		accept = func(k string) bool { return keys[k] }
	}
	return idx.Search(q.ctx, f.Text, f.Mode, accept)
}
func result(h Hash32, hits []fts.Hit, k int) SearchResult {
	n := min(k, len(hits))
	r := SearchResult{Commit: h, Hits: make([]SearchHit, n)}
	for i, v := range hits[:n] {
		r.Hits[i] = SearchHit{[]byte(v.Key), v.Score}
	}
	return r
}

// SearchFTS ranks matching rows by BM25 and then by primary key.
func (db *DB) SearchFTS(ctx context.Context, target QueryTarget, tableID uint32, f FTSQuery) (SearchResult, error) {
	q, e := db.openQuery(ctx, target, tableID)
	if e != nil {
		return SearchResult{}, e
	}
	defer q.close()
	return q.searchFTS(f)
}
func (q *tableQuery) searchFTS(f FTSQuery) (SearchResult, error) {
	if _, e := query.Window(f.K, 0); e != nil {
		return SearchResult{}, e
	}
	d, e := q.definition(f.Definition)
	if e != nil {
		return SearchResult{}, e
	}
	if e = validateFTS(d, &f); e != nil {
		return SearchResult{}, e
	}
	where, e := query.Compile(q.table.table, f.Where)
	if e != nil {
		return SearchResult{}, e
	}
	if f.K == 0 {
		return result(q.s.head, nil, 0), nil
	}
	keys, e := q.eligible(where)
	if e != nil {
		return SearchResult{}, e
	}
	hits, e := q.fullText(&f, keys)
	if e != nil {
		return SearchResult{}, e
	}
	return result(q.s.head, hits, f.K), nil
}

type vectorPlan struct {
	def    *VectorDefinition
	model  *StaticEmbedder
	input  []float32
	config Hash32
	exact  bool
}

func (q *tableQuery) vectorIndexPlan(d SearchDefinition) (vectorPlan, error) {
	p := vectorPlan{def: d.Vector}
	v := d.Vector
	if v == nil {
		return p, ErrInvalidSearchDefinition
	}
	if v.AutoEmbedFromField != nil {
		p.model = q.models[v.ModelID]
		if p.model == nil && q.db != nil {
			a := &q.db.analytics
			a.mu.Lock()
			p.model = a.models[v.ModelID]
			a.mu.Unlock()
		}
		if e := checkModel(v, p.model); e != nil {
			return p, e
		}
	}
	raw, e := json.Marshal(v)
	if e != nil {
		return p, e
	}
	p.config = blake3.Sum256(raw)
	return p, nil
}
func (q *tableQuery) vectorPlan(d SearchDefinition, arg *VectorQuery) (vectorPlan, error) {
	p, e := q.vectorIndexPlan(d)
	if e != nil {
		return p, e
	}
	p.exact = arg.Exact
	if arg.Vector != nil {
		if arg.Text != "" {
			return p, ErrInvalidQuery
		}
		p.input = arg.Vector
	} else {
		if p.model == nil || !utf8.ValidString(arg.Text) {
			return p, ErrInvalidQuery
		}
		p.input = p.model.Embed(arg.Text)
		if p.input == nil {
			return p, ErrInvalidQuery
		}
	}
	if e := vectors.Check(p.input, p.def.Dimension, p.def.Metric); e != nil {
		return p, e
	}
	return p, nil
}
func (p *vectorPlan) read(v RecordView) ([]float32, error) {
	if p.def.Field != nil {
		b, ok, e := v.Bytes(*p.def.Field)
		if !ok || e != nil {
			return nil, e
		}
		return vectors.Decode(b, p.def.Dimension, p.def.Metric)
	}
	s, ok, e := v.String(*p.def.AutoEmbedFromField)
	if !ok || e != nil {
		return nil, e
	}
	return p.model.Embed(s), nil
}
func (q *tableQuery) vectors(p vectorPlan, k int, keys map[string]bool) ([]fts.Hit, error) {
	overlay, e := q.vectorIndex(p)
	if e != nil {
		return nil, e
	}
	return overlay.Search(q.ctx, p.input, k, p.exact, keys)
}
func (q *tableQuery) vectorIndex(p vectorPlan) (*vectors.Overlay, error) {
	id := q.id('V', p.config)
	return cached(q, id, func(b []byte) (*vectors.Overlay, error) {
		g, e := decodeGob[*vectors.Graph](b)
		if e != nil || !g.Valid(p.def.Dimension, p.def.Metric) {
			return nil, ErrCorrupt
		}
		return &vectors.Overlay{Base: g}, nil
	}, func() (*vectors.Overlay, error) {
		old, view := q.base(id, func(v any) bool { return v.(*vectors.Overlay).Mask == nil })
		if old != nil {
			base := view.(*vectors.Overlay).Base
			out := &vectors.Overlay{Base: base, Mask: map[string]bool{}, Added: map[string][]float32{}}
			err := q.diff(old, func(k string, _ *RecordView, v *RecordView) error {
				out.Mask[k] = true
				if v != nil {
					x, e := p.read(*v)
					if e != nil {
						return e
					}
					if x != nil {
						out.Added[k] = x
					}
				}
				return nil
			})
			if err == nil && len(out.Mask) < max(1, (len(base.Nodes)+9)/10) {
				return out, nil
			}
			if q.ctx.Err() != nil {
				return nil, q.ctx.Err()
			}
		}
		g := vectors.NewGraph(p.def.Metric)
		e := q.scan(func(k string, v RecordView) error {
			x, e := p.read(v)
			if e == nil && x != nil {
				g.Add(k, x)
			}
			return e
		})
		return &vectors.Overlay{Base: g}, e
	}, func(v *vectors.Overlay) ([]byte, error) {
		if v.Mask != nil {
			return nil, nil
		}
		return encodeGob(v.Base)
	})

}

// SearchVector ranks eligible vectors with binary64 rescoring of the original components.
func (db *DB) SearchVector(ctx context.Context, target QueryTarget, tableID uint32, v VectorQuery) (SearchResult, error) {
	q, e := db.openQuery(ctx, target, tableID)
	if e != nil {
		return SearchResult{}, e
	}
	defer q.close()
	return q.searchVector(v)
}
func (q *tableQuery) searchVector(v VectorQuery) (SearchResult, error) {
	if _, e := query.Window(v.K, 0); e != nil {
		return SearchResult{}, e
	}
	d, e := q.definition(v.Definition)
	if e != nil {
		return SearchResult{}, e
	}
	p, e := q.vectorPlan(d, &v)
	if e != nil {
		return SearchResult{}, e
	}
	where, e := query.Compile(q.table.table, v.Where)
	if e != nil {
		return SearchResult{}, e
	}
	if v.K == 0 {
		return result(q.s.head, nil, 0), nil
	}
	keys, e := q.eligible(where)
	if e != nil {
		return SearchResult{}, e
	}
	hits, e := q.vectors(p, v.K, keys)
	if e != nil {
		return SearchResult{}, e
	}
	return result(q.s.head, hits, v.K), nil
}

// HybridQuery fuses eligible BM25 and vector ranks using RRF or normalized linear scores.
func (db *DB) HybridQuery(ctx context.Context, target QueryTarget, tableID uint32, arg HybridQuery) (SearchResult, error) {
	q, e := db.openQuery(ctx, target, tableID)
	if e != nil {
		return SearchResult{}, e
	}
	defer q.close()
	return q.hybrid(arg)
}
func (q *tableQuery) hybrid(arg HybridQuery) (SearchResult, error) {
	w, e := query.Window(arg.K, arg.Window)
	if e != nil {
		return SearchResult{}, e
	}
	weights, e := query.Weights(arg.Weights)
	if e != nil {
		return SearchResult{}, e
	}
	if arg.Fusion != "" && arg.Fusion != "rrf" && arg.Fusion != "linear" || arg.RequireFTS && arg.FTS == nil {
		return SearchResult{}, ErrInvalidQuery
	}
	f, v := arg.FTS, arg.Vector
	if (f == nil || weights[0] == 0) && (v == nil || weights[1] == 0) {
		return SearchResult{}, ErrInvalidQuery
	}
	definition := arg.Definition
	conditions := arg.Where
	include := func(d *SearchDefinition, extra []Condition) error {
		if len(extra) != 0 {
			conditions = slices.Concat(conditions, extra)
		}
		if d == nil || definition == d {
			return nil
		}
		if definition == nil {
			definition = d
			return nil
		}
		a, e := definition.MarshalJSON()
		if e != nil {
			return e
		}
		b, e := d.MarshalJSON()
		if e != nil {
			return e
		}
		if !bytes.Equal(a, b) {
			return ErrInvalidSearchDefinition
		}
		return nil
	}
	if f != nil && (weights[0] > 0 || arg.RequireFTS) {
		if e = include(f.Definition, f.Where); e != nil {
			return SearchResult{}, e
		}
	}
	if v != nil && weights[1] > 0 {
		if e = include(v.Definition, v.Where); e != nil {
			return SearchResult{}, e
		}
	}
	d, e := q.definition(definition)
	if e != nil {
		return SearchResult{}, e
	}
	where, e := query.Compile(q.table.table, conditions)
	if e != nil {
		return SearchResult{}, e
	}
	if f != nil && (weights[0] > 0 || arg.RequireFTS) {
		if e = validateFTS(d, f); e != nil {
			return SearchResult{}, e
		}
	}
	var p vectorPlan
	var metric string
	if v != nil && weights[1] > 0 {
		p, e = q.vectorPlan(d, v)
		if e != nil {
			return SearchResult{}, e
		}
		metric = p.def.Metric
	}
	if arg.K == 0 {
		return result(q.s.head, nil, 0), nil
	}
	keys, e := q.eligible(where)
	if e != nil {
		return SearchResult{}, e
	}
	var full, vec []fts.Hit
	if f != nil && (weights[0] > 0 || arg.RequireFTS) {
		full, e = q.fullText(f, keys)
		if e != nil {
			return SearchResult{}, e
		}
		if arg.RequireFTS {
			keys = make(map[string]bool, len(full))
			for _, h := range full {
				keys[h.Key] = true
			}
		}
		full = full[:min(w, len(full))]
	}
	if v != nil && weights[1] > 0 {
		vec, e = q.vectors(p, w, keys)
		if e != nil {
			return SearchResult{}, e
		}
	}
	return result(q.s.head, query.Fuse(full, vec, arg.Fusion, metric, weights, arg.K), arg.K), nil
}
