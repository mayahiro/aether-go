package aether

import (
	"bytes"
	"slices"

	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/storage"
)

type snapshot struct {
	db         *DB
	g          *generation
	reader     prolly.Reader
	tableRoot  Hash32
	schemaID   Hash32
	schema     *Schema
	head, root Hash32
}

func (s *snapshot) CommitHash() Hash32 { return s.head }
func (s *snapshot) Close() error {
	if g := s.g; g != nil {
		s.g = nil
		return g.release()
	}
	return nil
}

func (s *snapshot) Get(k []byte) ([]byte, bool, error) {
	if s.g == nil {
		return nil, false, ErrClosed
	}
	return prolly.Get(s.reader, s.root, k)
}

func (s *snapshot) Count() (uint64, error) {
	if s.g == nil {
		return 0, ErrClosed
	}
	if lazy, ok := s.reader.(*lazy); ok {
		return lazy.count(s.root)
	}
	return prolly.Count(s.reader, s.root)
}

func (s *snapshot) Scan(start, end []byte, yield func(Entry) bool) error {
	if s.g == nil {
		return ErrClosed
	}
	return prolly.Scan(s.reader, s.root, start, end, func(k, v []byte) bool { return yield(Entry{k, v}) })
}

func (s *snapshot) ReverseScan(start, end []byte, yield func(Entry) bool) error {
	if s.g == nil {
		return ErrClosed
	}
	return prolly.ReverseScan(s.reader, s.root, start, end, func(k, v []byte) bool { return yield(Entry{k, v}) })
}

type transaction struct {
	indexes               map[uint32][]IndexDefinition
	noIndexes             bool
	base                  *storage.Store
	schema                *Schema
	schemaHash, tableRoot Hash32
	schemaRaw             []byte
	rows                  *transaction
	baseSchema            *Schema
	head, root            Hash32
	changes               map[string]prolly.Mutation
	scanning              int
	closed                bool
}

func (t *transaction) BaseCommitHash() Hash32 { return t.head }
func (t *transaction) Get(k []byte) ([]byte, bool, error) {
	if t.closed {
		return nil, false, ErrClosed
	}
	if m, ok := t.changes[string(k)]; ok {
		if m.Delete {
			return nil, false, nil
		}
		return m.Val, true, nil
	}
	return prolly.Get(t.base, t.root, k)
}

func (t *transaction) Put(k, v []byte) error      { return t.mutate(k, v, false, false) }
func (t *transaction) Delete(k []byte) error      { return t.mutate(k, nil, true, true) }
func (t *transaction) putOwned(k, v []byte) error { return t.mutate(k, v, false, true) }
func (t *transaction) mutate(k, v []byte, del, owned bool) error {
	if t.closed {
		return ErrClosed
	}
	if t.scanning != 0 {
		return ErrTxMutateDuringScan
	}
	if len(k) > MaxKeyBytes {
		return ErrKeyTooLarge
	}
	if len(v) > MaxBlobBytes {
		return ErrValueTooLarge
	}
	if !owned {
		v = bytes.Clone(v)
	}
	t.changes[string(k)] = prolly.Mutation{Key: bytes.Clone(k), Val: v, Delete: del}
	return nil
}

func (t *transaction) sorted() []prolly.Mutation {
	ms := make([]prolly.Mutation, 0, len(t.changes))
	for _, m := range t.changes {
		ms = append(ms, m)
	}
	slices.SortFunc(ms, func(a, b prolly.Mutation) int { return bytes.Compare(a.Key, b.Key) })
	return ms
}

func (t *transaction) Count() (uint64, error) {
	if t.closed {
		return 0, ErrClosed
	}
	n, err := prolly.Count(t.base, t.root)
	if err != nil {
		return 0, err
	}
	for _, m := range t.changes {
		_, exists, err := prolly.Get(t.base, t.root, m.Key)
		if err != nil {
			return 0, err
		}
		if m.Delete && exists {
			n--
		}
		if !m.Delete && !exists {
			n++
		}
	}
	return n, nil
}

func (t *transaction) Scan(start, end []byte, yield func(Entry) bool) error {
	return t.scan(start, end, false, yield)
}

func (t *transaction) ReverseScan(start, end []byte, yield func(Entry) bool) error {
	return t.scan(start, end, true, yield)
}

func (t *transaction) scan(start, end []byte, desc bool, yield func(Entry) bool) error {
	if t.closed {
		return ErrClosed
	}
	t.scanning++
	defer func() { t.scanning-- }()
	ms := t.sorted()
	lo, hi := 0, len(ms)
	locate := func(key []byte) int {
		i, _ := slices.BinarySearchFunc(ms, key, func(m prolly.Mutation, k []byte) int { return bytes.Compare(m.Key, k) })
		return i
	}
	if start != nil {
		lo = locate(start)
	}
	if end != nil {
		hi = locate(end)
	}
	if lo > hi {
		return nil
	}
	ms = ms[lo:hi]
	stopped := false
	emit := func(m prolly.Mutation) bool { return m.Delete || yield(Entry{m.Key, m.Val}) }
	scan := prolly.Scan
	if desc {
		slices.Reverse(ms)
		scan = prolly.ReverseScan
	}
	err := scan(t.base, t.root, start, end, func(k, v []byte) bool {
		for len(ms) > 0 {
			cmp := bytes.Compare(ms[0].Key, k)
			if (!desc && cmp > 0) || (desc && cmp < 0) {
				break
			}
			m := ms[0]
			ms = ms[1:]
			if !emit(m) {
				stopped = true
				return false
			}
			if cmp == 0 {
				return true
			}
		}
		stopped = !yield(Entry{k, v})
		return !stopped
	})
	if err != nil || stopped {
		return err
	}
	for _, m := range ms {
		if !emit(m) {
			break
		}
	}
	return nil
}
