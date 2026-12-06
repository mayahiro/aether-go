// Package graph verifies typed edges between immutable chunks.
package graph

import (
	"bytes"
	"errors"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/merge"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
)

type Hash = chunk.Hash32
type Skip func(chunk.Edge, Hash) bool
type treeKey struct {
	h, schema, indexDefsHash, pendingRoot Hash
	table                                 bool
}
type summary struct {
	min, max []byte
	count    uint64
	level    byte
	complete bool
}
type Cache struct {
	trees   map[treeKey]summary
	commits map[Hash]Hash
	schemas map[Hash]*record.Schema
}

func NewCache() *Cache {
	return &Cache{make(map[treeKey]summary), make(map[Hash]Hash), make(map[Hash]*record.Schema)}
}

func (c *Cache) CommitVerified(h Hash) bool {
	_, ok := c.commits[h]
	return ok
}

type partialCommit struct {
	schema                        Hash
	historyComplete, dataComplete bool
}

type verifier struct {
	defs              indexDefinitions
	r                 prolly.Reader
	c                 *Cache
	skip              Skip
	incompleteCommits map[Hash]partialCommit
	incompleteTrees   map[treeKey]summary
}

func (v verifier) skips(e chunk.Edge, h Hash) bool { return v.skip != nil && v.skip(e, h) }
func (v verifier) schema(h Hash) (*record.Schema, error) {
	if h == (Hash{}) {
		return nil, nil
	}
	if s := v.c.schemas[h]; s != nil {
		return s, nil
	}
	raw, err := v.r.Borrow(h)
	if err != nil {
		return nil, err
	}
	if raw.Kind() != chunk.Schema {
		return nil, chunk.ErrCorrupt
	}
	s, err := record.Decode(raw.Payload(), raw.Len())
	if err != nil {
		return nil, chunk.ErrCorrupt
	}
	v.c.schemas[h] = s
	return s, nil
}

func (c *Cache) Verify(r prolly.Reader, head Hash, skip Skip) error {
	v := verifier{r: r, c: c, skip: skip}
	if skip != nil {
		v.incompleteCommits = map[Hash]partialCommit{}
		v.incompleteTrees = map[treeKey]summary{}
	}
	type visit struct {
		h   Hash
		raw chunk.View
	}
	visiting := make(map[Hash]bool)
	stack := []visit{{h: head}}
	for len(stack) > 0 {
		last := len(stack) - 1
		entry := stack[last]
		stack = stack[:last]
		if _, ok := c.commits[entry.h]; ok {
			continue
		}
		if _, ok := v.incompleteCommits[entry.h]; ok {
			continue
		}
		if entry.raw != nil {
			delete(visiting, entry.h)
			if err := v.verifyCommit(entry.h, entry.raw); err != nil {
				return err
			}
			continue
		}
		if visiting[entry.h] {
			return chunk.ErrCorrupt
		}
		visiting[entry.h] = true
		raw, err := r.Borrow(entry.h)
		if err != nil {
			return err
		}
		if raw.Kind() != chunk.Commit {
			return chunk.ErrCorrupt
		}
		stack = append(stack, visit{entry.h, raw})
		for i := raw.Len() - 1; i >= 0; i-- {
			parent := raw.Parent(i)
			if !v.skips(chunk.Edge{Owner: entry.h, Role: chunk.ParentRole, Slot: uint16(i)}, parent) {
				stack = append(stack, visit{h: parent})
			}
		}
	}
	return nil
}
func (v verifier) verifyCommit(h Hash, raw chunk.View) error {
	sh := raw.SchemaHash()
	var schema *record.Schema
	var err error
	schemaKnown := !v.skips(chunk.Edge{Owner: h, Role: chunk.SchemaRole}, sh)
	if schemaKnown {
		schema, err = v.schema(sh)
		if err != nil {
			return err
		}
	}
	historyComplete, dataComplete := schemaKnown, true
	for _, t := range [...]struct {
		role byte
		root Hash
	}{{chunk.RawRole, raw.Root()}, {chunk.TableRole, raw.TableRoot()}} {
		if t.root == (Hash{}) {
			continue
		}
		if v.skips(chunk.Edge{Owner: h, Role: t.role}, t.root) {
			dataComplete = false
			continue
		}
		key := treeKey{h: t.root, table: t.role == chunk.TableRole}
		var sub summary
		if key.table {
			if sh == (Hash{}) {
				return chunk.ErrCorrupt
			}
			key.schema = sh
			sub, err = v.tableTree(key, schema)
		} else {
			sub, err = v.tree(key, schema, -1)
		}
		if err != nil {
			return err
		}
		dataComplete = dataComplete && sub.complete
	}
	var parents [2]Hash
	parentsKnown := schemaKnown
	for i := range raw.Len() {
		p := raw.Parent(i)
		if v.skips(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
			historyComplete = false
			parentsKnown = false
			continue
		}
		ps, ok := v.c.commits[p]
		if !ok {
			partial, found := v.incompleteCommits[p]
			if !found {
				return chunk.ErrCorrupt
			}
			ps = partial.schema
			historyComplete = historyComplete && partial.historyComplete
			dataComplete = dataComplete && partial.dataComplete
		}
		if ps != (Hash{}) && v.c.schemas[ps] == nil {
			parentsKnown = false
		}
		parents[i] = ps
	}
	if parentsKnown {
		switch raw.Len() {
		case 0:
			if schema != nil && schema.Version != 1 {
				return chunk.ErrCorrupt
			}
		case 1:
			if parents[0] != sh {
				old, err := v.schema(parents[0])
				if err != nil {
					return err
				}
				if record.Evolution(old, schema, true) != nil {
					return chunk.ErrCorrupt
				}
			}
		case 2:
			if sh != parents[0] && sh != parents[1] {
				return chunk.ErrCorrupt
			}
			if parents[0] != parents[1] {
				if historyComplete {
					base, e := merge.Base(v.r, raw.Parent(0), raw.Parent(1))
					if errors.Is(e, merge.ErrNoCommonAncestor) || errors.Is(e, chunk.ErrHistoryBoundary) {
						return chunk.ErrCorrupt
					}
					if e != nil {
						return e
					}
					bc, e := v.r.Borrow(base)
					if e != nil {
						return e
					}
					if bc.SchemaHash() != parents[0] && bc.SchemaHash() != parents[1] {
						return chunk.ErrCorrupt
					}
					if bc.SchemaHash() == sh {
						return chunk.ErrCorrupt
					}
				}
				other := parents[0]
				if other == sh {
					other = parents[1]
				}
				old, err := v.schema(other)
				if err != nil {
					return err
				}
				if record.Evolution(old, schema, false) != nil {
					return chunk.ErrCorrupt
				}
			}
		}
	}
	if historyComplete && dataComplete {
		v.c.commits[h] = sh
	} else {
		v.incompleteCommits[h] = partialCommit{sh, historyComplete, dataComplete}
	}
	return nil
}

func (v verifier) tree(k treeKey, s *record.Schema, level int) (summary, error) {
	if sub, ok := v.incompleteTrees[k]; ok {
		return sub, nil
	}
	if sub, ok := v.c.trees[k]; ok {
		return sub, nil
	}
	var sub summary
	raw, err := v.r.Borrow(k.h)
	if err != nil {
		return sub, err
	}
	if (level >= 0 && int(raw.Level()) != level) || raw.Kind() != chunk.Leaf && raw.Kind() != chunk.Internal {
		return sub, chunk.ErrCorrupt
	}
	sub = summary{min: raw.Key(0), max: raw.Key(raw.Len() - 1), count: raw.Count(), level: raw.Level(), complete: !k.table || s != nil && !v.defs.pending}
	for i := range raw.Len() {
		e := raw.Item(i)
		if raw.Kind() == chunk.Internal {
			if v.skips(chunk.Edge{Owner: k.h, Role: chunk.ChildRole, Slot: uint16(i)}, e.Hash) {
				sub.complete = false
				continue
			}
			child := k
			child.h = e.Hash
			c, err := v.tree(child, s, int(raw.Level())-1)
			if err != nil {
				return sub, err
			}
			if int(c.level)+1 != int(sub.level) || c.count != e.Count || !bytes.Equal(c.max, e.Key) || (i > 0 && c.min != nil && bytes.Compare(raw.Key(i-1), c.min) >= 0) {
				return sub, chunk.ErrCorrupt
			}
			if i == 0 {
				sub.min = c.min
			}
			sub.complete = sub.complete && c.complete
			continue
		}
		var table *record.TableSchema
		if k.table {
			table, err = v.defs.leaf(s, e)
			if err != nil {
				return sub, err
			}
		}
		value := e.Val
		if e.Hash != (Hash{}) {
			if v.skips(chunk.Edge{Owner: k.h, Role: chunk.BlobRole, Slot: uint16(i)}, e.Hash) {
				sub.complete = false
				continue
			}
			blob, err := v.r.Borrow(e.Hash)
			if err != nil {
				return sub, err
			}
			if blob.Kind() != chunk.Blob {
				return sub, chunk.ErrCorrupt
			}
			value = blob.Payload()
		}
		if table != nil {
			if _, err := record.Parse(table, value); err != nil {
				return sub, chunk.ErrCorrupt
			}
		}
	}
	if sub.complete {
		sub.min = bytes.Clone(sub.min)
		sub.max = bytes.Clone(sub.max)
		v.c.trees[k] = sub
	} else {
		v.incompleteTrees[k] = sub
	}
	return sub, nil
}

func Ancestor(r prolly.Reader, ancestor, head Hash) (bool, error) {
	var boundary error
	seen := map[Hash]bool{}
	stack := []Hash{head}
	for len(stack) > 0 {
		last := len(stack) - 1
		h := stack[last]
		stack = stack[:last]
		if h == ancestor {
			return true, nil
		}
		if seen[h] {
			continue
		}
		seen[h] = true
		v, err := r.Borrow(h)
		if err != nil {
			return false, err
		}
		if v.Kind() != chunk.Commit {
			return false, chunk.ErrCorrupt
		}
		for i := range v.Len() {
			parent := v.Parent(i)
			if pr, ok := r.(interface {
				Parent(Hash, chunk.View, int) (Hash, error)
			}); ok {
				var e error
				parent, e = pr.Parent(h, v, i)
				if errors.Is(e, chunk.ErrHistoryBoundary) {
					boundary = e
					continue
				}
				if e != nil {
					return false, e
				}
			}
			if parent == ancestor {
				return true, nil
			}
			stack = append(stack, parent)
		}
	}
	return false, boundary
}
