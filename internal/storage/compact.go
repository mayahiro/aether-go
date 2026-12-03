package storage

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
)

var (
	ErrRetentionUnsupported = errors.New("aether: retention limit unsupported")
	ErrCompactUnsupported   = errors.New("aether: storage does not support compaction")
	ErrCompactUnknown       = errors.New("aether: replacement outcome unknown")
	ErrMultipleHardLinks    = errors.New("aether: database has multiple hard links")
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
	metaStage              *Stage
	retention              *retainedHistory
	metaRoot               Hash
	flags                  uint64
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
			if !refs && p.source.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ChildRole, Slot: uint16(i)}, v.Item(i).Hash) {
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
				if p.source.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.BlobRole, Slot: uint16(i)}, Hash(val)) {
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
		if !p.source.Meta.Skip(chunk.Edge{Owner: h, Role: r.role}, r.h) {
			if err = p.tree(r.h, false); err != nil {
				return nil, err
			}
		}
	}
	if sh := v.SchemaHash(); sh != (Hash{}) && !p.source.Meta.Missing(chunk.Edge{Owner: h, Role: chunk.SchemaRole}, sh) {
		if _, err = p.visit(sh, false); err != nil {
			return nil, err
		}
	}
	for i := v.Len() - 1; i >= 0; i-- {
		parent := v.Parent(i)
		edge := chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}
		if p.retention != nil && !p.retention.keep[parent] {
			p.retention.cut(p.source.Meta, edge, parent)
			continue
		}
		if !p.source.Meta.Skip(edge, parent) {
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
	if (count > 0 || age > 0) && s.Format != 2 {
		return nil, ErrRetentionUnsupported
	}
	if s.Generation == math.MaxUint64 {
		return nil, ErrGenerationOverflow
	}
	p := &CopyPlan{ctx: ctx, source: s, marks: newMarks(s.index), metaRoot: s.MetaRoot, flags: s.Flags}
	if err := p.tree(s.Refs, true); err != nil {
		return nil, err
	}
	if s.MetaRoot != (Hash{}) {
		p.heads = append(p.heads, s.Meta.Heads()...)
	}
	var err error
	if count > 0 || age > 0 {
		p.retention, err = planHistory(ctx, s, p.heads, count, age, now)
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
	if s.MetaRoot != (Hash{}) || p.retention != nil {
		if err := p.markMetadata(); err != nil {
			return nil, err
		}
	}
	p.order = append(p.order, p.refNodes...)
	return p, nil
}

func (p *CopyPlan) markMetadata() error {
	var e *MetaEdit
	if p.retention != nil {
		e = p.retention.edits
	} else {
		e = EditMeta(p.source.Meta)
	}
	for _, kind := range []byte{2, 3} {
		for key := range e.Entries(string([]byte{kind})) {
			owner := Hash([]byte(key[1:33]))
			data, _, mask := p.locate(owner)
			if mask == 0 || *data&mask == 0 {
				e.Delete(key)
			}
		}
	}
	if !e.Changed() {
		return p.tree(p.metaRoot, false)
	}
	retained := e.Metadata
	stage := &Stage{Base: p.source, Meta: e}
	if err := stage.FinalizeMetadata(); err != nil {
		return err
	}
	p.metaStage = stage
	p.metaRoot = stage.metaRoot
	p.flags = e.Flags()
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
	return walk(p.metaRoot)
}

// Copier keeps the physical order and index of the last verified candidate.
type Copier struct {
	File    File
	written table
	order   []Hash
	tail    uint64
}

func (c *Copier) append(p *CopyPlan, h Hash) (slot, error) {
	var v chunk.View
	var err error
	if p.metaStage != nil {
		v, err = p.metaStage.Borrow(h)
	} else {
		v, err = p.source.Borrow(h)
	}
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
	super := p.source.Super
	super.Tail = c.tail
	super.MetaRoot = p.metaRoot
	super.Flags = p.flags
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
	next, names, err := recoverFile(ctx, f, &super, super.Format)
	if err != nil {
		return nil, nil, 0, err
	}
	return next, names, live, nil
}
