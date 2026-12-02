package vector

import (
	"cmp"
	"context"
	"math/bits"
	"slices"
	"sync"

	"github.com/mayahiro/aether-go/internal/fts"
	"github.com/mayahiro/aether-go/internal/simd"
)

const Degree = 16
const Construction = 200
const SearchWidth = 64

type Node struct {
	Key   string
	Raw   []float32
	Quant Quant
	Links [][]int
}
type Graph struct {
	Metric       string
	Nodes        []Node
	Entry, Level int
	rng          uint64
	scratch      sync.Pool
}
type candidate struct {
	id   int
	dist float64
}

func compare(a, b candidate) int {
	if c := cmp.Compare(a.dist, b.dist); c != 0 {
		return c
	}
	return cmp.Compare(a.id, b.id)
}

type heap struct {
	list  []candidate
	worst bool
}

func (h *heap) before(a, b candidate) bool {
	v := compare(a, b)
	if h.worst {
		return v > 0
	}
	return v < 0
}
func (h *heap) push(v candidate) {
	i := len(h.list)
	h.list = append(h.list, v)
	for i > 0 {
		j := (i - 1) / 2
		if !h.before(v, h.list[j]) {
			break
		}
		h.list[i] = h.list[j]
		i = j
	}
	h.list[i] = v
}
func (h *heap) pop() candidate {
	v := h.list[0]
	n := len(h.list) - 1
	last := h.list[n]
	h.list = h.list[:n]
	if n == 0 {
		return v
	}
	i := 0
	for {
		j := i*2 + 1
		if j >= n {
			break
		}
		if j+1 < n && h.before(h.list[j+1], h.list[j]) {
			j++
		}
		if !h.before(h.list[j], last) {
			break
		}
		h.list[i] = h.list[j]
		i = j
	}
	h.list[i] = last
	return v
}

type work struct {
	seen       []uint32
	epoch      uint32
	next, best heap
}

func (g *Graph) layer(w *work, q *Quant, starts []int, level, ef int, accept func(int) bool) []candidate {
	if cap(w.seen) < len(g.Nodes) {
		w.seen = slices.Grow(w.seen, len(g.Nodes)-len(w.seen))
	}
	w.seen = w.seen[:len(g.Nodes)]
	w.epoch++
	if w.epoch == 0 {
		clear(w.seen)
		w.epoch++
	}
	w.next.list = w.next.list[:0]
	w.best.list = w.best.list[:0]
	w.best.worst = true
	for _, start := range starts {
		first := candidate{start, distance(q, &g.Nodes[start].Quant, g.Metric)}
		w.next.push(first)
		if accept == nil || accept(start) {
			w.best.push(first)
		}
		w.seen[start] = w.epoch
	}
	for len(w.next.list) > 0 {
		cur := w.next.pop()
		if len(w.best.list) == ef && compare(cur, w.best.list[0]) > 0 {
			break
		}
		for _, id := range g.Nodes[cur.id].Links[level] {
			if w.seen[id] == w.epoch {
				continue
			}
			w.seen[id] = w.epoch
			c := candidate{id, distance(q, &g.Nodes[id].Quant, g.Metric)}
			if len(w.best.list) < ef || compare(c, w.best.list[0]) < 0 {
				w.next.push(c)
				if accept != nil && !accept(id) {
					continue
				}
				w.best.push(c)
				if len(w.best.list) > ef {
					w.best.pop()
				}
			}
		}
	}
	slices.SortFunc(w.best.list, compare)
	return w.best.list
}
func (g *Graph) greedy(q *Quant, id, level int) int {
	best := candidate{id, distance(q, &g.Nodes[id].Quant, g.Metric)}
	for {
		prev := best
		for _, i := range g.Nodes[prev.id].Links[level] {
			c := candidate{i, distance(q, &g.Nodes[i].Quant, g.Metric)}
			if compare(c, best) < 0 {
				best = c
			}
		}
		if prev.id == best.id {
			return best.id
		}
	}
}
func NewGraph(metric string) *Graph {
	return &Graph{Metric: metric, Level: -1, rng: 0x243f6a8885a308d3}
}
func (g *Graph) workspace() *work {
	if w := g.scratch.Get(); w != nil {
		return w.(*work)
	}
	return &work{}
}
func (g *Graph) Add(key string, raw []float32) {
	x := g.rng
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	g.rng = x
	level := bits.TrailingZeros64(x) / 4
	node := Node{key, raw, Quantize(raw, g.Metric), make([][]int, level+1)}
	id := len(g.Nodes)
	q := &node.Quant
	if id == 0 {
		g.Nodes = append(g.Nodes, node)
		g.Entry = 0
		g.Level = level
		return
	}
	w := g.workspace()
	defer g.scratch.Put(w)
	entry := g.Entry
	for l := g.Level; l > level; l-- {
		entry = g.greedy(q, entry, l)
	}
	for l := min(level, g.Level); l >= 0; l-- {
		choices := g.layer(w, q, []int{entry}, l, Construction, nil)
		entry = choices[0].id
		selected := &node.Links[l]
		for _, c := range choices {
			diverse := true
			for _, nb := range *selected {
				if distance(&g.Nodes[c.id].Quant, &g.Nodes[nb].Quant, g.Metric) < c.dist {
					diverse = false
					break
				}
			}
			if diverse {
				*selected = append(*selected, c.id)
				if len(*selected) == Degree {
					break
				}
			}
		}
		if len(*selected) < Degree {
			for _, c := range choices {
				if !slices.Contains(*selected, c.id) {
					*selected = append(*selected, c.id)
					if len(*selected) == Degree {
						break
					}
				}
			}
		}
		for _, nb := range *selected {
			links := g.Nodes[nb].Links[l]
			limit := Degree
			if l == 0 {
				limit *= 2
			}
			if len(links) < limit {
				g.Nodes[nb].Links[l] = append(links, id)
				continue
			}
			var candidates [2*Degree + 1]candidate
			for j, v := range links {
				candidates[j] = candidate{v, distance(&g.Nodes[nb].Quant, &g.Nodes[v].Quant, g.Metric)}
			}
			candidates[len(links)] = candidate{id, distance(&g.Nodes[nb].Quant, q, g.Metric)}
			nearest := candidates[:len(links)+1]
			slices.SortFunc(nearest, compare)
			quantOf := func(i int) *Quant {
				if i == id {
					return q
				}
				return &g.Nodes[i].Quant
			}
			kept := links[:0]
			for _, c := range nearest {
				good := true
				for _, other := range kept {
					if distance(quantOf(c.id), quantOf(other), g.Metric) < c.dist {
						good = false
						break
					}
				}
				if good {
					kept = append(kept, c.id)
					if len(kept) == limit {
						break
					}
				}
			}
			for _, c := range nearest {
				if len(kept) == limit {
					break
				}
				if !slices.Contains(kept, c.id) {
					kept = append(kept, c.id)
				}
			}
			g.Nodes[nb].Links[l] = kept
		}
	}
	g.Nodes = append(g.Nodes, node)
	if level > g.Level {
		g.Level = level
		g.Entry = id
	}
}

type Overlay struct {
	Base  *Graph
	Mask  map[string]bool
	Added map[string][]float32
}

func (v Overlay) Search(ctx context.Context, q []float32, k int, exact bool, eligible map[string]bool) ([]fts.Hit, error) {
	g := v.Base
	if k == 0 {
		return nil, nil
	}
	hits := make([]fts.Hit, 0, min(k, len(g.Nodes)))
	accept := func(key string) bool { return eligible == nil || eligible[key] }
	add := func(key string, raw []float32) {
		if accept(key) {
			hits = append(hits, fts.Hit{Key: key, Score: simd.Score(q, raw, g.Metric)})
		}
	}
	flat := exact || k >= len(g.Nodes)/4 || eligible != nil && len(eligible) <= max(4*k, (len(g.Nodes)+99)/100)
	if !flat && len(g.Nodes) > 0 {
		w := g.workspace()
		defer g.scratch.Put(w)
		quant := Quantize(q, g.Metric)
		entry := g.Entry
		starts := []int{entry}
		for l := g.Level; l > 0; l-- {
			choices := g.layer(w, &quant, starts, l, SearchWidth, nil)
			starts = starts[:0]
			for _, c := range choices[:min(Degree, len(choices))] {
				starts = append(starts, c.id)
			}
		}
		width := min(len(g.Nodes), max(SearchWidth, 4*k))
		var permitted func(int) bool
		if eligible != nil || len(v.Mask) > 0 {
			permitted = func(id int) bool { key := g.Nodes[id].Key; return !v.Mask[key] && accept(key) }
		}
		for _, c := range g.layer(w, &quant, starts, 0, width, permitted) {
			n := &g.Nodes[c.id]
			add(n.Key, n.Raw)
		}
		if len(hits) < k {
			flat = true
		}
	}
	if flat {
		hits = hits[:0]
		if eligible != nil && len(eligible) < len(g.Nodes)/8 {
			for key := range eligible {
				if v.Mask[key] {
					continue
				}
				i, ok := slices.BinarySearchFunc(g.Nodes, key, func(n Node, k string) int { return cmp.Compare(n.Key, k) })
				if ok {
					add(key, g.Nodes[i].Raw)
				}
			}
		} else {
			for i := range g.Nodes {
				if i%1024 == 0 {
					if e := ctx.Err(); e != nil {
						return nil, e
					}
				}
				n := &g.Nodes[i]
				if !v.Mask[n.Key] {
					add(n.Key, n.Raw)
				}
			}
		}
	}
	for key, raw := range v.Added {
		add(key, raw)
	}
	fts.Rank(hits, g.Metric == simd.Dot)
	return hits[:min(k, len(hits))], ctx.Err()
}

func (g *Graph) Valid(dim int, metric string) bool {
	if g == nil || g.Metric != metric {
		return false
	}
	if len(g.Nodes) == 0 {
		return g.Level == -1
	}
	if g.Entry < 0 || g.Entry >= len(g.Nodes) || g.Level < 0 || g.Level >= 16 || len(g.Nodes[g.Entry].Links) != g.Level+1 {
		return false
	}
	for i, n := range g.Nodes {
		if n.Key == "" || i > 0 && n.Key <= g.Nodes[i-1].Key || Check(n.Raw, dim, metric) != nil || len(n.Quant.Codes) != dim || len(n.Quant.Sign) != (dim+63)/64 || !(n.Quant.Scale > 0) || len(n.Links) == 0 || len(n.Links) > g.Level+1 {
			return false
		}
		for level, edges := range n.Links {
			for _, j := range edges {
				if j < 0 || j >= len(g.Nodes) || len(g.Nodes[j].Links) <= level {
					return false
				}
			}
		}
	}
	return true
}
