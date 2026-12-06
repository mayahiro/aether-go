package graph

import (
	"bytes"
	"context"
	"encoding/binary"
	"iter"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
)

type Boundaries interface {
	Skip(chunk.Edge, Hash) bool
	Missing(chunk.Edge, Hash) bool
	HasMissingRole(Hash, byte) bool
	Entries(string) iter.Seq2[string, string]
}
type treeWait struct {
	root       Hash
	schema     Hash
	table      bool
	level      int
	count      uint64
	max, lower string
	bounded    bool
}
type blobWait struct {
	schema Hash
	table  uint32
}
type Tracker struct {
	cache                  *Cache
	visitedCommits, isRoot map[Hash]bool
	childrenOf             map[Hash]map[Hash]struct{}
	directCommitOwners     map[Hash]map[Hash]struct{}
	treeChecks             map[Hash]map[treeWait]struct{}
	blobChecks             map[Hash]map[blobWait]struct{}
}

func NewTracker() *Tracker {
	return &Tracker{
		cache:              NewCache(),
		visitedCommits:     make(map[Hash]bool),
		isRoot:             make(map[Hash]bool),
		childrenOf:         make(map[Hash]map[Hash]struct{}),
		directCommitOwners: make(map[Hash]map[Hash]struct{}),
		treeChecks:         make(map[Hash]map[treeWait]struct{}),
		blobChecks:         make(map[Hash]map[blobWait]struct{}),
	}
}
func remember[T comparable](m map[Hash]map[T]struct{}, h Hash, v T) {
	if m[h] == nil {
		m[h] = map[T]struct{}{}
	}
	m[h][v] = struct{}{}
}
func (t *Tracker) Visited(h Hash) bool { return t.visitedCommits[h] }
func (t *Tracker) AddRoots(ctx context.Context, r prolly.Reader, m Boundaries, roots []Hash) error {
	var local []Hash
	for _, h := range roots {
		if h == (Hash{}) || t.isRoot[h] {
			continue
		}
		t.isRoot[h] = true
		if m.HasMissingRole(h, chunk.ParentRole) {
			remember(t.directCommitOwners, h, h)
		} else {
			local = append(local, h)
		}
	}
	return t.indexCommits(ctx, r, m, local)
}
func (t *Tracker) indexCommits(ctx context.Context, r prolly.Reader, m Boundaries, stack []Hash) error {
	trees := map[treeKey]bool{}
	groups := map[treeKey][]Hash{}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		h := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if t.visitedCommits[h] {
			continue
		}
		raw, err := r.Borrow(h)
		if err != nil {
			return err
		}
		if raw.Kind() != chunk.Commit {
			return chunk.ErrCorrupt
		}
		t.visitedCommits[h] = true
		for e, target := range raw.Edges(h) {
			missing := m.Missing(e, target)
			switch e.Role {
			case chunk.ParentRole:
				if !missing && m.Skip(e, target) {
					continue
				}
				if missing {
					remember(t.directCommitOwners, target, h)
				} else {
					remember(t.childrenOf, target, h)
					if !t.visitedCommits[target] {
						stack = append(stack, target)
					}
				}
			case chunk.SchemaRole:
				if missing {
					remember(t.directCommitOwners, target, h)
				} else if _, err := (verifier{c: t.cache, r: r}).schema(target); err != nil {
					return err
				}
			case chunk.RawRole, chunk.TableRole:
				key := treeKey{h: target, table: e.Role == chunk.TableRole}
				if key.table {
					key.schema = raw.SchemaHash()
				}
				if missing {
					w := treeWait{table: key.table, schema: key.schema, level: -1}
					if key.table {
						w.root = target
					}
					remember(t.treeChecks, target, w)
				} else if !trees[key] {
					trees[key] = true
					key.h = Hash{}
					groups[key] = append(groups[key], target)
				}
			}
		}
	}
	if len(trees) == 0 {
		return nil
	}
	var previous Hash
	for k := range m.Entries("\x02") {
		if err := ctx.Err(); err != nil {
			return err
		}
		if k[33] != chunk.ChildRole && k[33] != chunk.BlobRole {
			continue
		}
		owner := Hash([]byte(k[1:33]))
		if owner == previous {
			continue
		}
		previous = owner
		raw, err := r.Borrow(owner)
		if err != nil {
			return err
		}
		slot := int(binary.LittleEndian.Uint16([]byte(k[34:])))
		if slot >= raw.Len() {
			return chunk.ErrCorrupt
		}
		for key, roots := range groups {
			for _, root := range roots {
				key.h = root
				found, err := t.locate(ctx, r, m, key, owner, raw, raw.Key(slot))
				if err != nil {
					return err
				}
				if found && raw.Kind() == chunk.Leaf {
					break
				}
			}
		}
	}
	return nil
}
func (t *Tracker) locate(ctx context.Context, r prolly.Reader, m Boundaries, k treeKey, owner Hash, raw chunk.View, key []byte) (bool, error) {
	w := treeWait{table: k.table, schema: k.schema, level: -1}
	if k.table {
		w.root = k.h
	}
	h := k.h
	for h != owner {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		node, err := r.Borrow(h)
		if err != nil {
			return false, err
		}
		if node.Kind() != chunk.Internal {
			return false, nil
		}
		i := node.LowerBound(key)
		if i == node.Len() {
			return false, nil
		}
		target := node.Item(i).Hash
		if m.Skip(chunk.Edge{Owner: h, Role: chunk.ChildRole, Slot: uint16(i)}, target) {
			return false, nil
		}
		if i > 0 {
			w.bounded = true
			w.lower = string(node.Key(i - 1))
		}
		h = target
	}
	for e, target := range raw.Edges(owner) {
		if !m.Missing(e, target) {
			continue
		}
		if e.Role == chunk.ChildRole {
			remember(t.treeChecks, target, w.child(raw, int(e.Slot)))
		} else {
			b, err := w.blob(raw.Key(int(e.Slot)))
			if err != nil {
				return false, err
			}
			remember(t.blobChecks, target, b)
		}
	}
	return true, nil
}
func (w treeWait) child(node chunk.View, i int) treeWait {
	e := node.Item(i)
	w.level = int(node.Level()) - 1
	w.max = string(e.Key)
	w.count = e.Count
	if i > 0 {
		w.lower = string(node.Key(i - 1))
		w.bounded = true
	}
	return w
}
func (w treeWait) blob(key []byte) (blobWait, error) {
	if !w.table {
		return blobWait{}, nil
	}
	if len(key) < 6 || key[0] != 1 {
		return blobWait{}, chunk.ErrCorrupt
	}
	return blobWait{w.schema, binary.BigEndian.Uint32(key[1:])}, nil
}
func (t *Tracker) checkRow(b blobWait, value []byte) error {
	if schema := t.cache.schemas[b.schema]; schema != nil {
		table := schema.Table(b.table)
		if table == nil {
			return chunk.ErrCorrupt
		}
		if _, err := record.Parse(table, value); err != nil {
			return chunk.ErrCorrupt
		}
	}
	return nil
}
func (t *Tracker) checkTree(ctx context.Context, r prolly.Reader, m Boundaries, h Hash, node chunk.View, w treeWait, defs indexDefinitions) error {
	if node.Kind() != chunk.Leaf && node.Kind() != chunk.Internal {
		return chunk.ErrCorrupt
	}
	if w.level >= 0 && (w.level != int(node.Level()) || node.Count() != w.count || string(node.Key(node.Len()-1)) != w.max) {
		return chunk.ErrCorrupt
	}
	if w.bounded && bytes.Compare(node.Key(0), []byte(w.lower)) <= 0 {
		return chunk.ErrCorrupt
	}
	for i := range node.Len() {
		if err := ctx.Err(); err != nil {
			return err
		}
		e := node.Item(i)
		if node.Kind() == chunk.Internal {
			child := w.child(node, i)
			if m.Missing(chunk.Edge{Owner: h, Role: chunk.ChildRole, Slot: uint16(i)}, e.Hash) {
				remember(t.treeChecks, e.Hash, child)
				continue
			}
			v, err := r.Borrow(e.Hash)
			if err != nil {
				return err
			}
			if err = t.checkTree(ctx, r, m, e.Hash, v, child, defs); err != nil {
				return err
			}
			continue
		}
		if w.table {
			if w.schema == (Hash{}) {
				return chunk.ErrCorrupt
			}
			if _, err := defs.leaf(t.cache.schemas[w.schema], e); err != nil {
				return err
			}
			if e.Key[0] != 1 {
				continue
			}
		}
		b, err := w.blob(e.Key)
		if err != nil {
			return err
		}
		if schema := t.cache.schemas[b.schema]; schema != nil && schema.Table(b.table) == nil {
			return chunk.ErrCorrupt
		}
		value := e.Val
		if e.Hash != (Hash{}) {
			if m.Missing(chunk.Edge{Owner: h, Role: chunk.BlobRole, Slot: uint16(i)}, e.Hash) {
				remember(t.blobChecks, e.Hash, b)
				continue
			}
			raw, err := r.Borrow(e.Hash)
			if err != nil {
				return err
			}
			if raw.Kind() != chunk.Blob {
				return chunk.ErrCorrupt
			}
			value = raw.Payload()
		}
		if err = t.checkRow(b, value); err != nil {
			return err
		}
	}
	return nil
}

// VerifyAdded checks every indexed use after resolving h. Discard the tracker on error.
func (t *Tracker) VerifyAdded(ctx context.Context, r prolly.Reader, m Boundaries, h Hash, v chunk.View) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	kind := v.Kind()
	if len(t.blobChecks[h]) > 0 && kind != chunk.Blob ||
		len(t.treeChecks[h]) > 0 && kind != chunk.Internal && kind != chunk.Leaf ||
		len(t.directCommitOwners[h]) > 0 && kind != chunk.Commit && kind != chunk.Schema {
		return chunk.ErrCorrupt
	}
	switch kind {
	case chunk.Blob:
		for w := range t.blobChecks[h] {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := t.checkRow(w, v.Payload()); err != nil {
				return err
			}
		}
		delete(t.blobChecks, h)
	case chunk.Internal, chunk.Leaf:
		for w := range t.treeChecks[h] {
			var defs indexDefinitions
			if w.table {
				check := verifier{c: t.cache, r: r, skip: m.Skip}
				schema := t.cache.schemas[w.schema]
				var err error
				defs, _, err = check.definitions(w.root, schema)
				if err != nil {
					return err
				}
				if w.level >= 0 && bytes.Compare(v.Key(v.Len()-1), []byte{3}) >= 0 && (!w.bounded || w.lower < "\x04") {
					if _, err = check.taggedRange(w.root, 2, func(e chunk.Item) error { _, err := defs.leaf(schema, e); return err }); err != nil {
						return err
					}
				}
			}
			if err := t.checkTree(ctx, r, m, h, v, w, defs); err != nil {
				return err
			}
		}
		delete(t.treeChecks, h)
	case chunk.Commit, chunk.Schema:
		var queue []Hash
		for owner := range t.directCommitOwners[h] {
			queue = append(queue, owner)
		}
		seen := map[Hash]bool{}
		for len(queue) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			c := queue[0]
			queue = queue[1:]
			if seen[c] {
				continue
			}
			seen[c] = true
			if t.isRoot[c] {
				if err := t.cache.Verify(r, c, m.Skip); err != nil {
					return err
				}
			}
			for child := range t.childrenOf[c] {
				queue = append(queue, child)
			}
		}
		if kind == chunk.Commit {
			for owner := range t.directCommitOwners[h] {
				if owner != h {
					remember(t.childrenOf, h, owner)
				}
			}
		}
		delete(t.directCommitOwners, h)
		if kind == chunk.Commit {
			return t.indexCommits(ctx, r, m, []Hash{h})
		}
	}
	return nil
}
