package columnar

import (
	"math"

	"github.com/mayahiro/aether-go/internal/record"
)

type Builder struct {
	Table  *record.TableSchema
	Limit  uint64
	rows   []Row
	bound  uint64
	Groups []*Group
}

func (b *Builder) Flush() {
	if len(b.rows) != 0 {
		b.Groups = append(b.Groups, NewGroup(b.Table, b.rows))
		b.rows = nil
	}
	b.bound = 0
}
func (b *Builder) Add(r Row) error {
	limit := b.Limit
	if limit == 0 {
		limit = math.MaxUint32
	}
	if len(b.rows) == MaxRows {
		b.Flush()
	}
	cost := uint64(48 + len(r.Key)*3)
	for _, v := range r.Values {
		cost += 400 + 3*uint64(len(v.Text))
	}
	candidate := append(b.rows, r)
	if b.bound+cost > limit {
		g := NewGroup(b.Table, candidate)
		size, _, _ := g.plan()
		if size > limit {
			if len(b.rows) == 0 {
				return ErrGroup
			}
			b.Flush()
			return b.Add(r)
		}
	}
	b.rows = candidate
	b.bound += cost
	return nil
}
