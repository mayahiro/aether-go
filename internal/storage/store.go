package storage

import (
	"bytes"
	"errors"
	"math"
	"sync/atomic"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

type region struct {
	Mapping
	refs atomic.Int64
	live bool
}

func newRegion(m Mapping) *region {
	_, live := m.(interface{ liveAppend() })
	r := &region{Mapping: m, live: live}
	r.refs.Store(1)
	return r
}

func (r *region) release() error {
	if r.refs.Add(-1) == 0 {
		return r.Close()
	}
	return nil
}

type Store struct {
	Super
	index  *Index
	region *region
	// OnBorrow can inject a read error or record addresses in deterministic tests.
	OnBorrow func(Hash) error
}

func (s *Store) Release() error { return s.region.release() }
func (s *Store) Retain()        { s.region.refs.Add(1) }
func (s *Store) Borrow(h Hash) (chunk.View, error) {
	v, err := s.Lookup(h)
	if err == ErrChunkNotFound {
		return nil, chunk.ErrCorrupt
	}
	return v, err
}

func (s *Store) Lookup(h Hash) (chunk.View, error) {
	if s.OnBorrow != nil {
		if err := s.OnBorrow(h); err != nil {
			return nil, err
		}
	}
	loc, ok := s.index.get(h)
	if !ok {
		return nil, ErrChunkNotFound
	}
	end := loc.offset + uint64(loc.length)
	if end > s.Tail {
		return nil, chunk.ErrCorrupt
	}
	return chunk.View(s.region.Bytes()[loc.offset:end:end]), nil
}

type Stage struct {
	Base      *Store
	additions table
	log       []byte
}

func (s *Stage) Has(h Hash) (bool, error) {
	if _, ok := s.additions.get(h); ok {
		return true, nil
	}
	_, ok := s.Base.index.get(h)
	return ok, nil
}

func (s *Stage) Get(h Hash) ([]byte, error) {
	if ok, _ := s.Has(h); !ok {
		return nil, ErrChunkNotFound
	}
	v, err := s.Borrow(h)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(v), nil
}

func (s *Stage) Borrow(h Hash) (chunk.View, error) {
	loc, ok := s.additions.get(h)
	if !ok {
		return s.Base.Borrow(h)
	}
	start := loc.offset - s.Base.Tail
	end := start + uint64(loc.length)
	return chunk.View(s.log[start:end:end]), nil
}

func (s *Stage) Put(raw []byte) (Hash, error) {
	if _, err := chunk.Decode(raw); err != nil {
		return Hash{}, err
	}
	h := Hash(blake3.Sum256(raw))
	if h == (Hash{}) {
		return Hash{}, chunk.ErrCorrupt
	}
	if has, _ := s.Has(h); has {
		return h, nil
	}
	offset := s.Base.Tail + uint64(len(s.log))
	s.log = append(s.log, raw...)
	padding := (-len(raw)) & 7
	s.log = append(s.log, make([]byte, padding)...)
	s.additions.insert(slot{hash: h, offset: offset, length: uint32(len(raw))})
	return h, nil
}

var ErrCommitUnknown = errors.New("aether: commit outcome unknown")
var ErrGenerationOverflow = errors.New("aether: generation overflow")

func (s *Stage) Persist(f File, refs Hash, block *[BlockSize]byte) (*Store, error) {
	base := s.Base
	if base.Generation == math.MaxUint64 {
		return nil, ErrGenerationOverflow
	}
	tail := base.Tail + uint64(len(s.log))
	if tail > math.MaxInt64-65535 || tail < base.Tail {
		return nil, chunk.ErrCorrupt
	}
	length := int64(tail)
	old := base.region
	next := &Store{Super: Super{base.Generation + 1, refs, tail}, index: publishTable(base.index, s.additions)}
	next.Super.encode(block)
	if old.live && length > int64(len(old.Bytes())) {
		length = (length + 65535) &^ 65535
		if err := f.Truncate(length); err != nil {
			return nil, err
		}
	}
	if len(s.log) > 0 {
		if err := WriteAt(f, s.log, int64(base.Tail)); err != nil {
			return nil, err
		}
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	var r *region
	if old.live && tail <= uint64(len(old.Bytes())) {
		old.refs.Add(1)
		r = old
	} else {
		m, err := f.MapReadOnly(length)
		if err != nil {
			return nil, err
		}
		if m == nil {
			return nil, chunk.ErrCorrupt
		}
		if uint64(len(m.Bytes())) < tail {
			m.Close()
			return nil, chunk.ErrCorrupt
		}
		r = newRegion(m)
	}
	next.region = r
	err := WriteAt(f, block[:], next.Super.offset())
	if err == nil {
		err = f.Sync()
	}
	if err != nil {
		r.release()
		return nil, errors.Join(ErrCommitUnknown, err)
	}
	return next, nil
}
