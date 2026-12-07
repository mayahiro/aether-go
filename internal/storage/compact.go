package storage

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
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
	tables             []markTable
	disk               *diskIndex
	diskData, diskRefs []uint64
	live               uint64
}

func newMarks(index *Index, disk *diskIndex) marks {
	m := marks{disk: disk}
	if disk != nil {
		n := (uint64(disk.count) + 63) / 64
		m.diskData, m.diskRefs = make([]uint64, n), make([]uint64, n)
	}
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
	if i, ok := m.disk.find(h); ok {
		return &m.diskData[i/64], &m.diskRefs[i/64], uint64(1) << (i & 63)
	}
	return nil, nil, 0
}

// CopyPlan records role-specific reachability and the physical copy order.
type CopyPlan struct {
	parentCapacity, treeDepth int
	marks
	order, refNodes, heads []Hash
	stage                  Stage
	super                  Super
	retention              *retainedHistory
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
	return p.stage.Borrow(h)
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
			if !refs && p.stage.Base.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ChildRole, Slot: uint16(i)}, v.Item(i).Hash) {
				continue
			}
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
				if p.stage.Base.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.BlobRole, Slot: uint16(i)}, Hash(val)) {
					continue
				}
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
	for _, r := range [...]struct {
		role byte
		h    Hash
	}{{chunk.RawRole, v.Root()}, {chunk.TableRole, v.TableRoot()}} {
		if !p.stage.Base.Meta.Skip(chunk.Edge{Owner: h, Role: r.role}, r.h) {
			if err = p.tree(r.h, false); err != nil {
				return nil, err
			}
		}
	}
	if sh := v.SchemaHash(); sh != (Hash{}) && !p.stage.Base.Meta.Missing(chunk.Edge{Owner: h, Role: chunk.SchemaRole}, sh) {
		if _, err = p.visit(sh, false); err != nil {
			return nil, err
		}
	}
	for i := v.Len() - 1; i >= 0; i-- {
		parent := v.Parent(i)
		edge := chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}
		if p.retention != nil && !p.retention.keep[parent] {
			p.retention.cut(p.stage.Base.Meta, edge, parent)
			continue
		}
		if !p.stage.Base.Meta.Skip(edge, parent) {
			parents = append(parents, parent)
		}
	}
	p.parentCapacity = max(p.parentCapacity, cap(parents))
	return parents, nil
}

// Mark traces each tree role independently and orders branch data ahead of history.
func Mark(ctx context.Context, s *Store) (*CopyPlan, error) {
	return MarkWithRetention(ctx, s, 0, 0, 0)
}

func MarkWithRetention(ctx context.Context, s *Store, count int, age time.Duration, now int64) (*CopyPlan, error) {
	if s.Generation == math.MaxUint64 {
		return nil, ErrGenerationOverflow
	}
	return newCopyPlan(ctx, s).mark(count, age, now)
}

func newCopyPlan(ctx context.Context, s *Store) *CopyPlan {
	return &CopyPlan{ctx: ctx, stage: Stage{Base: s, Meta: EditMeta(s.Meta)}, super: s.Super}
}

func MarkForExport(ctx context.Context, s *Store, names map[string]Hash, branches []string, count int, age time.Duration, now int64) (*CopyPlan, error) {
	p := newCopyPlan(ctx, s)
	p.super.Generation = 1
	e := p.stage.Meta
	for k := range e.Entries("\x05") {
		e.Delete(k)
	}
	if len(branches) != 0 {
		for k := range e.Entries("\x04") {
			if _, keep := slices.BinarySearch(branches, k[35:len(k)-64]); !keep {
				e.Delete(k)
			}
		}
		if s.Refs != (Hash{}) && len(branches) < len(names) {
			ms := make([]prolly.Mutation, 0, len(branches))
			for _, name := range branches {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				h := names[name]
				ms = append(ms, prolly.Mutation{Key: []byte(name), Val: h[:]})
			}
			root, err := prolly.Apply(&p.stage, Hash{}, ms)
			if err != nil {
				return nil, err
			}
			p.super.Refs = root
		}
	}
	return p.mark(count, age, now)
}

func (p *CopyPlan) mark(count int, age time.Duration, now int64) (*CopyPlan, error) {
	s := p.stage.Base
	index := s.index
	if p.stage.additions.used > 0 {
		index = &Index{top: p.stage.additions, older: index}
	}
	p.marks = newMarks(index, s.disk)
	if err := p.tree(p.super.Refs, true); err != nil {
		return nil, err
	}
	p.heads = append(p.heads, p.stage.Meta.Heads()...)
	var err error
	if count > 0 || age > 0 {
		p.retention, err = planHistory(p.ctx, s, p.stage.Meta, p.heads, count, age, now)
		if err != nil {
			return nil, err
		}
	}
	var parents []Hash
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
	if s.MetaRoot != (Hash{}) || p.retention != nil || p.stage.additions.used > 0 {
		if err := p.markMetadata(); err != nil {
			return nil, err
		}
	}
	p.order = append(p.order, p.refNodes...)
	return p, nil
}

func (p *CopyPlan) markMetadata() error {
	e := p.stage.Meta
	for _, kind := range []byte{2, 3} {
		for key := range e.Entries(string([]byte{kind})) {
			owner := Hash([]byte(key[1:33]))
			data, _, mask := p.locate(owner)
			if mask == 0 || *data&mask == 0 {
				e.Delete(key)
			}
		}
	}
	if !e.Changed() && p.stage.additions.used == 0 {
		return p.tree(p.super.MetaRoot, false)
	}
	retained := e.Metadata
	stage := &p.stage
	if err := stage.FinalizeMetadataContext(p.ctx); err != nil {
		return err
	}
	p.super.MetaRoot = stage.metaRoot
	p.super.Flags = e.Flags()
	seen := map[Hash]bool{}
	var walk func(Hash) error
	walk = func(h Hash) error {
		if h == (Hash{}) || seen[h] {
			return nil
		}
		seen[h] = true
		v, err := stage.Borrow(h)
		if err != nil {
			return err
		}
		data, refs, mask := p.locate(h)
		if mask == 0 || (*data|*refs)&mask == 0 {
			p.order = append(p.order, h)
			p.live++
		}
		for _, child := range v.Edges(h) {
			if err = walk(child); err != nil {
				return err
			}
		}
		return nil
	}
	// A transient management node can now be reachable through a retained data edge.
	for _, loc := range stage.additions.slots {
		if loc.hash != (Hash{}) && retained.Target(loc.hash) {
			if err := walk(loc.hash); err != nil {
				return err
			}
		}
	}
	return walk(p.super.MetaRoot)
}

// Copier keeps the physical order and index of the last verified candidate.
type Copier struct {
	File    File
	written table
	order   []Hash
	tail    uint64
}

func (c *Copier) append(p *CopyPlan, h Hash) (slot, error) {
	v, err := p.stage.Borrow(h)
	if err != nil {
		return slot{}, err
	}
	size := uint64(len(v))
	end := (c.tail + size + 7) &^ 7
	if end > math.MaxInt64-65535 {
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
	super := p.super
	super.Tail = c.tail
	return finishCandidate(p.ctx, c.File, super, p.live)
}

func finishCandidate(ctx context.Context, f File, super Super, live uint64) (*Store, map[string]Hash, uint64, error) {
	var block [BlockSize]byte
	for _, g := range [...]uint64{super.Generation, super.Generation + 1} {
		super.Generation = g
		super.encode(&block)
		if err := WriteAt(f, block[:], super.offset()); err != nil {
			return nil, nil, 0, err
		}
	}
	if err := f.Sync(); err != nil {
		return nil, nil, 0, err
	}
	next, names, err := readGeneration(ctx, f, &super, false, false, RecoveryOptions{})
	if err != nil {
		return nil, nil, 0, err
	}
	return next, names, live, nil
}
