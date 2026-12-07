package storage

import (
	"bytes"
	"context"
	"encoding/binary"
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
	anchors
	fullyVerified atomic.Bool
	disk          *diskIndex
	Meta          *Metadata
	index         *Index
	region        *region
	// OnBorrow can inject a read error or record addresses in deterministic tests.
	OnBorrow func(Hash) error
}

func (s *Store) Release() error {
	err := s.region.release()
	if s.disk != nil {
		err = errors.Join(err, s.disk.release())
	}
	return err
}
func (s *Store) Retain() {
	s.region.refs.Add(1)
	if s.disk != nil {
		s.disk.refs.Add(1)
	}
}
func (s *Store) FullyVerified() bool     { return s.fullyVerified.Load() }
func (s *Store) IndexedGeneration() bool { return s.disk != nil && s.disk.super == s.Super }
func (s *Store) locate(h Hash) (slot, bool) {
	if loc, ok := s.index.get(h); ok {
		return loc, true
	}
	if i, ok := s.disk.find(h); ok {
		return s.disk.entry(i), true
	}
	return slot{}, false
}
func (s *Store) Borrow(h Hash) (chunk.View, error) {
	v, err := s.Lookup(h)
	if err == ErrChunkNotFound {
		if s.Meta.Target(h) {
			return nil, &MissingChunksError{[]Hash{h}}
		}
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
		i, found := s.disk.find(h)
		if !found {
			return nil, ErrChunkNotFound
		}
		loc = s.disk.entry(i)
		if !s.disk.known(i) && !s.FullyVerified() {
			if err := s.checkFrame(loc); err != nil {
				return nil, err
			}
			s.disk.mark(i)
		}
	}
	end := loc.offset + uint64(loc.length)
	if end > s.Tail {
		return nil, chunk.ErrCorrupt
	}
	return chunk.View(s.region.Bytes()[loc.offset:end:end]), nil
}

type Stage struct {
	anchors
	Base            *Store
	Meta            *MetaEdit
	metaRoot        Hash
	resolvedMissing bool
	finalized       bool
	additions       table
	log             []byte
}

func (s *Stage) Has(h Hash) (bool, error) {
	if _, ok := s.additions.get(h); ok {
		return true, nil
	}
	_, ok := s.Base.locate(h)
	return ok, nil
}

func (s *Stage) ResolvedMissing() bool { return s.resolvedMissing }

func (s *Stage) resolve(h Hash) {
	if s.Meta.Resolve(h) || s.Base.Meta.Target(h) {
		s.resolvedMissing = true
	}
}

// FinalizeMetadata reconciles every staged chunk, including the new refs, before publication.
func (s *Stage) FinalizeMetadata() error {
	return s.FinalizeMetadataContext(context.Background())
}

type BaseError struct{ Err error }

func (e *BaseError) Error() string { return e.Err.Error() }
func (e *BaseError) Unwrap() error { return e.Err }

func (s *Stage) FinalizeMetadataContext(ctx context.Context) error {
	if s.finalized {
		return errors.New("aether: stage already finalized")
	}
	s.finalized = true
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.Meta == nil {
		if s.Base.Flags&1 == 0 {
			return nil
		}
		s.Meta = EditMeta(s.Base.Meta)
	}
	sources := s.Meta.Metadata
	if sources.missing > 0 || s.Base.Flags&1 != 0 {
		for _, loc := range s.additions.slots {
			if err := ctx.Err(); err != nil {
				return err
			}
			if loc.hash == (Hash{}) {
				continue
			}
			s.resolve(loc.hash)
			raw, err := s.Borrow(loc.hash)
			if err != nil {
				return err
			}
			for edge, h := range raw.Edges(loc.hash) {
				if err := ctx.Err(); err != nil {
					return err
				}
				if has, _ := s.Has(h); has || s.Meta.Skip(edge, h) {
					continue
				}
				if err := s.inheritEdge(ctx, &sources, raw, edge, h); err != nil {
					return err
				}
			}
		}
	}
	return s.writeMetadata(ctx)
}

func (s *Stage) inheritEdge(ctx context.Context, sources *Metadata, raw chunk.View, edge chunk.Edge, h Hash) error {
	matched := false
	var err error
	sources.reverse.walk(string(h[:]), "", func(k, _ string) bool {
		if err = ctx.Err(); err != nil {
			return false
		}
		old := k[32:]
		if old[33] != edge.Role {
			return true
		}
		if edge.Role == chunk.ChildRole {
			var owner chunk.View
			ownerID := Hash([]byte(old[1:33]))
			owner, err = s.Borrow(ownerID)
			if err != nil {
				if _, staged := s.additions.get(ownerID); !staged {
					err = &BaseError{err}
				}
			}
			if err != nil {
				return false
			}
			slot := int(binary.LittleEndian.Uint16([]byte(old[34:])))
			before, after := owner.Item(slot), raw.Item(int(edge.Slot))
			if owner.Level() != raw.Level() || before.Count != after.Count || !bytes.Equal(before.Key, after.Key) {
				return true
			}
			if edge.Slot > 0 && (slot == 0 || bytes.Compare(raw.Key(int(edge.Slot)-1), owner.Key(slot-1)) > 0) {
				return true
			}
		}
		matched = true
		return false
	})
	if err != nil {
		return err
	}
	if !matched {
		if !sources.Target(h) {
			return chunk.ErrCorrupt
		}
		return &MissingChunksError{[]Hash{h}}
	}
	s.Meta.Set(EdgeKey(edge), string(h[:]))
	return nil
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

func (s *Stage) Lookup(h Hash) (chunk.View, error) {
	if _, ok := s.additions.get(h); ok {
		return s.Borrow(h)
	}
	return s.Base.Lookup(h)
}
func (s *Stage) VerifyBorrow(h Hash) (chunk.View, error) {
	raw, err := s.Lookup(h)
	if err == ErrChunkNotFound {
		meta := s.Base.Meta
		if s.Meta != nil {
			meta = &s.Meta.Metadata
		}
		if meta.Target(h) {
			return nil, &MissingChunksError{[]Hash{h}}
		}
		return nil, chunk.ErrCorrupt
	}
	if err != nil {
		return nil, &BaseError{err}
	}
	return raw, nil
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
	if _, ok := s.additions.get(h); ok {
		return h, nil
	}
	if _, ok := s.Base.locate(h); ok {
		if s.Base.disk != nil && !s.Base.FullyVerified() {
			if _, err := s.Base.Lookup(h); err != nil {
				return Hash{}, err
			}
		}
		return h, nil
	}
	offset := s.Base.Tail + uint64(len(s.log))
	s.log = append(s.log, raw...)
	padding := (-len(raw)) & 7
	s.log = append(s.log, make([]byte, padding)...)
	loc := slot{hash: h, offset: offset, length: uint32(len(raw))}
	s.additions.insert(loc)
	s.anchors.append(loc)
	return h, nil
}

var ErrMissingLocalChunks = errors.New("aether: missing local chunks")
var ErrHistoryBoundary = chunk.ErrHistoryBoundary

type MissingChunksError struct{ Hashes []Hash }

func (e *MissingChunksError) Error() string { return ErrMissingLocalChunks.Error() }
func (e *MissingChunksError) Unwrap() error { return ErrMissingLocalChunks }
func (s *Store) Parent(owner Hash, v chunk.View, i int) (Hash, error) {
	h := v.Parent(i)
	if s.Meta.Cut(chunk.Edge{Owner: owner, Role: chunk.ParentRole, Slot: uint16(i)}, h) {
		return Hash{}, ErrHistoryBoundary
	}
	return h, nil
}

var ErrCommitUnknown = errors.New("aether: commit outcome unknown")
var ErrGenerationOverflow = errors.New("aether: generation overflow")

func (s *Stage) Persist(f File, refs Hash, block *[BlockSize]byte) (*Store, error) {
	return s.PersistGeneration(f, refs, block, s.Base.Generation+1, true)
}

func (s *Stage) PersistGeneration(f File, refs Hash, block *[BlockSize]byte, generation uint64, syncData bool) (*Store, error) {
	base := s.Base
	if generation <= base.Generation {
		return nil, ErrGenerationOverflow
	}
	tail := base.Tail + uint64(len(s.log))
	if tail > math.MaxInt64-65535 || tail < base.Tail {
		return nil, chunk.ErrCorrupt
	}
	length := int64(tail)
	old := base.region
	next := &Store{Super: base.Super, index: publishTable(base.index, s.additions), Meta: base.Meta}
	next.anchors = base.anchors
	if s.first.length != 0 {
		next.anchors.append(s.first)
		next.last = s.last
	}
	next.fullyVerified.Store(base.FullyVerified())
	next.Generation = generation
	next.Refs = refs
	next.Tail = tail
	if s.Meta != nil && s.metaRoot != base.MetaRoot {
		metadata := s.Meta.Metadata
		next.Meta = &metadata
		next.MetaRoot = s.metaRoot
		next.Flags = metadata.Flags()
	}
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
	if syncData {
		if err := f.Sync(); err != nil {
			return nil, err
		}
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
		r = newRegion(m)
	}
	owned := true
	defer func() {
		if owned {
			r.release()
		}
	}()
	if uint64(len(r.Bytes())) < tail {
		return nil, chunk.ErrCorrupt
	}
	next.region = r
	err := WriteAt(f, block[:], next.Super.offset())
	if err == nil && syncData {
		err = f.Sync()
	}
	if err != nil {
		return nil, errors.Join(ErrCommitUnknown, err)
	}
	next.disk = base.disk
	if next.disk != nil {
		next.disk.refs.Add(1)
	}
	owned = false
	return next, nil
}
