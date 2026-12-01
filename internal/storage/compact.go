package storage

import (
	"context"
	"errors"
	"math"

	"github.com/mayahiro/aether-go/internal/chunk"
)

var (
	ErrCompactUnsupported = errors.New("aether: storage does not support compaction")
	ErrCompactUnknown     = errors.New("aether: replacement outcome unknown")
	ErrMultipleHardLinks  = errors.New("aether: database has multiple hard links")
)

// CompactFS is an optional extension to FS for durable, same-volume replacement.
type CompactFS interface {
	FS
	// RecoverCompact cleans verified work belonging to this owned file.
	RecoverCompact(File) error
	// BeginCompact exclusively creates and durably identifies a candidate.
	BeginCompact(File) (CompactWork, error)
}

// CompactWork owns the namespace operations for an identified candidate.
type CompactWork interface {
	// Candidate returns a new, owned file. The caller closes it or adopts it.
	Candidate() File
	// Replace rechecks identity and link count, replaces the name and makes it durable.
	// An uncertain result must wrap ErrCompactUnknown and preserve recovery records.
	Replace() error
	// Cleanup removes only verified work files and persists their removal.
	Cleanup() error
}

type markTable struct {
	table      *table
	data, refs []uint64
}

type marks struct {
	tables []markTable
	live   uint64
}

func newMarks(index *Index) marks {
	var m marks
	for ; index != nil; index = index.older {
		n := (len(index.top.slots) + 63) / 64
		m.tables = append(m.tables, markTable{&index.top, make([]uint64, n), make([]uint64, n)})
	}
	return m
}

func (m *marks) locate(h Hash) (data, refs *uint64, mask uint64) {
	for _, t := range m.tables {
		i := t.table.probe(h)
		if t.table.slots[i].hash == h {
			return &t.data[i/64], &t.refs[i/64], uint64(1) << (i % 64)
		}
	}
	return nil, nil, 0
}

// CopyPlan records role-specific reachability and the physical copy order.
type CopyPlan struct {
	parentCapacity, treeDepth int
	marks
	order, refNodes, heads []Hash
	source                 *Store
	ctx                    context.Context
}

func (p *CopyPlan) visit(h Hash, refs bool) (chunk.View, error) {
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	data, ref, mask := p.locate(h)
	if mask == 0 {
		return nil, chunk.ErrCorrupt
	}
	if (*data|*ref)&mask == 0 {
		p.live++
		if refs {
			p.refNodes = append(p.refNodes, h)
		} else {
			p.order = append(p.order, h)
		}
	}
	set := data
	if refs {
		set = ref
	}
	if *set&mask != 0 {
		return nil, nil
	}
	*set |= mask
	return p.source.Borrow(h)
}

func (p *CopyPlan) tree(h Hash, refs bool) error {
	if h == (Hash{}) {
		return nil
	}
	v, err := p.visit(h, refs)
	if err != nil || v == nil {
		return err
	}
	p.treeDepth = max(p.treeDepth, int(v.Level())+1)
	switch v.Kind() {
	case chunk.Internal:
		for i := range v.Len() {
			if err := p.tree(v.Item(i).Hash, refs); err != nil {
				return err
			}
		}
	case chunk.Leaf:
		for i := range v.Len() {
			val, blob := v.Value(i)
			if refs {
				if blob || len(val) != 32 {
					return chunk.ErrCorrupt
				}
				p.heads = append(p.heads, Hash(val))
			} else if blob {
				raw, err := p.visit(Hash(val), false)
				if err != nil {
					return err
				}
				if raw != nil && raw.Kind() != chunk.Blob {
					return chunk.ErrCorrupt
				}
			}
		}
	default:
		return chunk.ErrCorrupt
	}
	return nil
}

func (p *CopyPlan) commit(h Hash, parents []Hash) ([]Hash, error) {
	v, err := p.visit(h, false)
	if err != nil || v == nil {
		return parents, err
	}
	if v.Kind() != chunk.Commit {
		return nil, chunk.ErrCorrupt
	}
	if err = p.tree(v.Root(), false); err != nil {
		return nil, err
	}
	for i := v.Len() - 1; i >= 0; i-- {
		parents = append(parents, v.Parent(i))
	}
	p.parentCapacity = max(p.parentCapacity, cap(parents))
	return parents, nil
}

// Mark traces each tree role independently and orders branch data ahead of history.
func Mark(ctx context.Context, s *Store) (*CopyPlan, error) {
	if s.Generation == math.MaxUint64 {
		return nil, ErrGenerationOverflow
	}
	p := &CopyPlan{ctx: ctx, source: s, marks: newMarks(s.index)}
	if err := p.tree(s.Refs, true); err != nil {
		return nil, err
	}
	var parents []Hash
	var err error
	for _, h := range p.heads {
		parents, err = p.commit(h, parents)
		if err != nil {
			return nil, err
		}
	}
	for len(parents) > 0 {
		last := len(parents) - 1
		parents, err = p.commit(parents[last], parents[:last])
		if err != nil {
			return nil, err
		}
	}
	p.order = append(p.order, p.refNodes...)
	return p, nil
}

// Copier keeps the physical order and index of the last verified candidate.
type Copier struct {
	File    File
	written table
	order   []Hash
	tail    uint64
}

func (c *Copier) append(p *CopyPlan, h Hash) (slot, error) {
	v, err := p.source.Borrow(h)
	if err != nil {
		return slot{}, err
	}
	size := uint64(len(v))
	end := (c.tail + size + 7) &^ 7
	if end > math.MaxInt64 {
		return slot{}, chunk.ErrCorrupt
	}
	loc := slot{hash: h, offset: c.tail, length: uint32(size)}
	if err = WriteAt(c.File, v, int64(c.tail)); err != nil {
		return slot{}, err
	}
	if pad := end - c.tail - size; pad > 0 {
		var zeros [7]byte
		if err = WriteAt(c.File, zeros[:pad], int64(c.tail+size)); err != nil {
			return slot{}, err
		}
	}
	c.tail = end
	return loc, nil
}

func (c *Copier) retain(p *CopyPlan) error {
	if len(c.order) == 0 {
		c.tail = DataStart
		return nil
	}
	var kept table
	order := c.order[:0]
	c.tail = DataStart
	for _, h := range c.order {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		data, refs, mask := p.locate(h)
		if mask == 0 || (*data|*refs)&mask == 0 {
			continue
		}
		loc, _ := c.written.get(h)
		if loc.offset == c.tail {
			c.tail = (c.tail + uint64(loc.length) + 7) &^ 7
		} else {
			var err error
			loc, err = c.append(p, h)
			if err != nil {
				return err
			}
		}
		kept.insert(loc)
		order = append(order, h)
	}
	c.written, c.order = kept, order
	return nil
}

// Prepare fills missing records, writes both superblocks and validates the installed image.
func (c *Copier) Prepare(p *CopyPlan) (*Store, map[string]Hash, uint64, error) {
	if err := c.retain(p); err != nil {
		return nil, nil, 0, err
	}
	for _, h := range p.order {
		if err := p.ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		if _, ok := c.written.get(h); ok {
			continue
		}
		loc, err := c.append(p, h)
		if err != nil {
			return nil, nil, 0, err
		}
		c.written.insert(loc)
		c.order = append(c.order, h)
	}
	if err := p.ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	if err := c.File.Truncate(int64(c.tail)); err != nil {
		return nil, nil, 0, err
	}
	super := Super{Refs: p.source.Refs, Tail: c.tail}
	var block [BlockSize]byte
	for _, g := range [...]uint64{p.source.Generation, p.source.Generation + 1} {
		super.Generation = g
		super.encode(&block)
		if err := WriteAt(c.File, block[:], super.offset()); err != nil {
			return nil, nil, 0, err
		}
	}
	if err := c.File.Sync(); err != nil {
		return nil, nil, 0, err
	}
	next, names, err := recoverFile(p.ctx, c.File, &super)
	if err != nil {
		return nil, nil, 0, err
	}
	return next, names, p.live, nil
}
