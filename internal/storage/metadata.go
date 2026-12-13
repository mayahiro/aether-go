package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"iter"
	"maps"
	"slices"
	"strings"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/protocol"
)

// radix is a path-compressed immutable byte trie. Generations share untouched paths.
type radix struct {
	prefix, value string
	present       bool
	children      []*radix
}

func (n *radix) child(c byte) (int, bool) {
	return slices.BinarySearchFunc(n.children, c, func(x *radix, b byte) int { return int(x.prefix[0]) - int(b) })
}
func (n *radix) find(k string) *radix {
	for n != nil && strings.HasPrefix(k, n.prefix) {
		k = k[len(n.prefix):]
		if len(k) == 0 {
			return n
		}
		i, ok := n.child(k[0])
		if !ok {
			return nil
		}
		n = n.children[i]
	}
	return nil
}
func (n *radix) change(k, v string, add bool) *radix {
	if n == nil {
		if !add {
			return nil
		}
		return &radix{prefix: k, value: v, present: true}
	}
	i := 0
	for i < len(k) && i < len(n.prefix) && k[i] == n.prefix[i] {
		i++
	}
	if i < len(n.prefix) {
		if !add {
			return n
		}
		old := *n
		old.prefix = n.prefix[i:]
		parent := radix{prefix: k[:i], children: []*radix{&old}}
		return parent.change(k, v, true)
	}
	out := *n
	k = k[i:]
	if len(k) == 0 {
		out.value = v
		out.present = add
	} else {
		i, exists := n.child(k[0])
		var old *radix
		if exists {
			old = n.children[i]
		}
		next := old.change(k, v, add)
		out.children = slices.Clone(n.children)
		switch {
		case exists && next == nil:
			out.children = slices.Delete(out.children, i, i+1)
		case exists:
			out.children[i] = next
		case next != nil:
			out.children = slices.Insert(out.children, i, next)
		}
	}
	if !out.present {
		switch len(out.children) {
		case 0:
			return nil
		case 1:
			child := *out.children[0]
			child.prefix = out.prefix + child.prefix
			return &child
		}
	}
	return &out
}
func (n *radix) walk(prefix, key string, yield func(string, string) bool) bool {
	if n == nil {
		return true
	}
	key += n.prefix
	if !strings.HasPrefix(key, prefix) {
		if !strings.HasPrefix(prefix, key) {
			return true
		}
		i, ok := n.child(prefix[len(key)])
		return !ok || n.children[i].walk(prefix, key, yield)
	}
	if n.present && !yield(key, n.value) {
		return false
	}
	for _, c := range n.children {
		if !c.walk(prefix, key, yield) {
			return false
		}
	}
	return true
}

type Metadata struct {
	entries, reverse    *radix
	Remote              Hash
	missing, boundaries int
}

func (m *Metadata) Flags() uint64 {
	var v uint64
	if m == nil {
		return 0
	}
	if m.missing > 0 {
		v |= 1
	}
	if m.boundaries > 0 {
		v |= 2
	}
	return v
}
func (m *Metadata) Get(key string) (string, bool) {
	if m != nil {
		if n := m.entries.find(key); n != nil && n.present {
			return n.value, true
		}
	}
	return "", false
}
func (m *Metadata) Entries(prefix string) iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		if m != nil {
			m.entries.walk(prefix, "", yield)
		}
	}
}
func (m *Metadata) Target(h Hash) bool {
	if m == nil {
		return false
	}
	found := false
	m.reverse.walk(string(h[:]), "", func(k, v string) bool { found = true; return false })
	return found
}

func (m *Metadata) missingEdges(h Hash) iter.Seq[chunk.Edge] {
	return func(yield func(chunk.Edge) bool) {
		if m == nil || m.missing == 0 {
			return
		}
		m.reverse.walk(string(h[:]), "", func(k, _ string) bool {
			return yield(chunk.Edge{Owner: Hash([]byte(k[33:65])), Role: k[65], Slot: binary.LittleEndian.Uint16([]byte(k[66:]))})
		})
	}
}
func (m *Metadata) AcceptsKind(h Hash, kind byte) bool {
	for e := range m.missingEdges(h) {
		switch e.Role {
		case chunk.BlobRole:
			if kind != chunk.Blob {
				return false
			}
		case chunk.SchemaRole:
			if kind != chunk.Schema {
				return false
			}
		case chunk.ParentRole:
			if kind != chunk.Commit {
				return false
			}
		case chunk.TableRole, chunk.RawRole, chunk.ChildRole:
			if kind != chunk.Leaf && kind != chunk.Internal {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (m *Metadata) HasMissingRole(h Hash, role byte) bool {
	for e := range m.missingEdges(h) {
		if e.Role == role {
			return true
		}
	}
	return false
}
func (m *Metadata) MissingCommitOwners(h Hash) []Hash {
	var owners []Hash
	for e := range m.missingEdges(h) {
		switch e.Role {
		case chunk.ParentRole, chunk.SchemaRole, chunk.RawRole, chunk.TableRole:
			if len(owners) == 0 || owners[len(owners)-1] != e.Owner {
				owners = append(owners, e.Owner)
			}
		}
	}
	return owners
}

func EdgeKey(e chunk.Edge) string {
	p := make([]byte, 1, 36)
	p[0] = 2
	p = append(p, e.Owner[:]...)
	p = append(p, e.Role)
	return string(binary.LittleEndian.AppendUint16(p, e.Slot))
}
func HistoryKey(h Hash, slot uint16) string {
	p := append([]byte{3}, h[:]...)
	return string(binary.LittleEndian.AppendUint16(p, slot))
}
func (m *Metadata) Cut(e chunk.Edge, h Hash) bool {
	if m == nil || m.boundaries == 0 || e.Role != chunk.ParentRole {
		return false
	}
	v, ok := m.Get(HistoryKey(e.Owner, e.Slot))
	return ok && v == string(h[:])
}
func (m *Metadata) Missing(e chunk.Edge, h Hash) bool {
	if m == nil || m.missing == 0 {
		return false
	}
	v, ok := m.Get(EdgeKey(e))
	return ok && v == string(h[:])
}
func BranchKey(kind byte, id Hash, branch string) string {
	p := append([]byte{kind}, id[:]...)
	p = binary.LittleEndian.AppendUint16(p, uint16(len(branch)))
	return string(append(p, branch...))
}
func validHash(s string) bool { return len(s) == 32 && Hash([]byte(s)) != (Hash{}) }
func validEntry(k, v string) bool {
	if k == "" {
		return false
	}
	switch k[0] {
	case 1:
		return len(k) == 1 && validHash(v)
	case 2:
		return len(k) == 36 && validHash(k[1:33]) && k[33] >= 1 && k[33] <= 6 && (k[33] >= 4 || k[34:] == "\x00\x00") && validHash(v)
	case 3:
		return len(k) == 35 && validHash(k[1:33]) && validHash(v)
	case 4, 5:
		if len(k) < 35 || !validHash(k[1:33]) {
			return false
		}
		end := 35 + int(binary.LittleEndian.Uint16([]byte(k[33:35])))
		if end > len(k) || !chunk.ValidName([]byte(k[35:end])) {
			return false
		}
		if k[0] == 4 {
			return len(k) == end+64 && validHash(k[end:end+32]) && validHash(k[end+32:]) && v == ""
		}
		if len(k) != end || len(v) < 50 || !validHash(v[:32]) || [16]byte([]byte(v[32:48])) == ([16]byte{}) {
			return false
		}
		n := int(binary.LittleEndian.Uint16([]byte(v[48:50])))
		return len(v) == 50+n && (n == 0 || protocol.ValidTag(v[50:]))
	}
	return false
}
func (m *Metadata) set(k, v string, add bool) {
	old, exists := m.Get(k)
	if exists == add && old == v {
		return
	}
	m.entries = m.entries.change(k, v, add)
	switch k[0] {
	case 1:
		m.Remote = Hash{}
		if add {
			m.Remote = Hash([]byte(v))
		}
	case 2:
		if exists {
			m.reverse = m.reverse.change(old+k, "", false)
			m.missing--
		}
		if add {
			m.reverse = m.reverse.change(v+k, "", true)
			m.missing++
		}
	case 3:
		if exists {
			m.boundaries--
		}
		if add {
			m.boundaries++
		}
	}
}

type MetaEdit struct {
	Metadata
	changes map[string]prolly.Mutation
}

func EditMeta(m *Metadata) *MetaEdit {
	e := &MetaEdit{changes: make(map[string]prolly.Mutation)}
	if m != nil {
		e.Metadata = *m
	}
	return e
}
func (e *MetaEdit) Set(k, v string) {
	if old, ok := e.Get(k); ok && v == old {
		return
	}
	e.set(k, v, true)
	e.changes[k] = prolly.Mutation{Key: []byte(k), Val: []byte(v)}
}
func (e *MetaEdit) Delete(k string) {
	if _, ok := e.Get(k); !ok {
		return
	}
	e.set(k, "", false)
	e.changes[k] = prolly.Mutation{Key: []byte(k), Delete: true}
}
func (e *MetaEdit) Resolve(h Hash) bool {
	before := e.missing
	e.reverse.walk(string(h[:]), "", func(k, v string) bool {
		e.Delete(k[32:])
		return true
	})
	return e.missing < before
}
func (e *MetaEdit) Changed() bool { return len(e.changes) > 0 }

func (e *MetaEdit) Merge(next *MetaEdit) {
	e.Metadata = next.Metadata
	maps.Copy(e.changes, next.changes)
}

type metadataWriter struct {
	*Stage
	ctx context.Context
}

func (w metadataWriter) Borrow(h Hash) (chunk.View, error) {
	if err := w.ctx.Err(); err != nil {
		return nil, err
	}
	return w.Stage.Borrow(h)
}

func (w metadataWriter) Put(raw []byte) (Hash, error) {
	if err := w.ctx.Err(); err != nil {
		return Hash{}, err
	}
	h, err := w.Stage.Put(raw)
	if err == nil && w.Meta.missing > 0 {
		w.resolve(h)
	}
	return h, err
}

func (s *Stage) writeMetadata(ctx context.Context) error {
	e := s.Meta
	s.metaRoot = s.Base.MetaRoot
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.missing == 0 {
			e.Delete("\x01")
		}
		if !e.Changed() {
			return nil
		}
		ms := slices.Collect(maps.Values(e.changes))
		slices.SortFunc(ms, func(a, b prolly.Mutation) int { return bytes.Compare(a.Key, b.Key) })
		// A new management node can also be a deferred data node. Apply its deletions to this root.
		clear(e.changes)
		root, err := prolly.Apply(metadataWriter{s, ctx}, s.metaRoot, ms)
		if err != nil {
			return &BaseError{err}
		}
		s.metaRoot = root
	}
}
