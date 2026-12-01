package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

const BlockSize = 4096
const DataStart = 2 * BlockSize

type Super struct {
	Generation uint64
	Refs       Hash
	Tail       uint64
}

func (s Super) offset() int64 { return int64((s.Generation+1)&1) * BlockSize }
func (s Super) encode(block *[BlockSize]byte) {
	clear(block[:])
	copy(block[:], "AETHERDB")
	le := binary.LittleEndian
	le.PutUint32(block[8:], 1)
	le.PutUint64(block[16:], s.Generation)
	copy(block[24:], s.Refs[:])
	le.PutUint64(block[56:], s.Tail)
	hash := blake3.Sum256(block[:72])
	copy(block[72:], hash[:])
}

func parseSuper(p []byte, off, size int64) (Super, bool) {
	le := binary.LittleEndian
	s := Super{le.Uint64(p[16:]), Hash(p[24:56]), le.Uint64(p[56:])}
	ok := string(p[:8]) == "AETHERDB" && le.Uint32(p[8:]) == 1 && le.Uint32(p[12:]) == 0 && s.Generation != 0 && s.offset() == off && s.Tail >= DataStart && s.Tail <= uint64(size) && s.Tail%8 == 0 && le.Uint64(p[64:]) == 0 && Hash(p[72:104]) == blake3.Sum256(p[:72]) && bytes.Count(p[104:], []byte{0}) == len(p)-104
	return s, ok
}

func Recover(f File) (*Store, map[string]Hash, error) {
	return recoverFile(context.Background(), f, nil)
}

func recoverFile(ctx context.Context, f File, expected *Super) (*Store, map[string]Hash, error) {
	recoverTail := expected == nil
	size, err := f.Size()
	if err != nil {
		return nil, nil, err
	}
	var s Super
	if size == 0 && recoverTail {
		if err = f.Truncate(DataStart); err != nil {
			return nil, nil, err
		}
		s = Super{Generation: 1, Tail: DataStart}
		var p [BlockSize]byte
		s.encode(&p)
		if err = WriteAt(f, p[:], 0); err != nil {
			return nil, nil, err
		}
	} else {
		if size < DataStart {
			return nil, nil, chunk.ErrCorrupt
		}
		var p [DataStart]byte
		if _, err = io.ReadFull(io.NewSectionReader(f, 0, DataStart), p[:]); err != nil {
			return nil, nil, err
		}
		for off := 0; off < DataStart; off += BlockSize {
			v, ok := parseSuper(p[off:off+BlockSize], int64(off), size)
			if expected != nil {
				want := *expected
				if want.offset() != int64(off) {
					want.Generation--
				}
				if !ok || v != want {
					return nil, nil, chunk.ErrCorrupt
				}
			}
			if ok && v.Generation > s.Generation {
				s = v
			}
		}
		if s.Generation == 0 {
			return nil, nil, chunk.ErrCorrupt
		}
	}
	m, err := f.MapReadOnly(int64(s.Tail))
	if err != nil {
		return nil, nil, err
	}
	if m == nil {
		return nil, nil, chunk.ErrCorrupt
	}
	store := &Store{Super: s, region: newRegion(m)}
	if ctx.Done() != nil {
		store.OnBorrow = func(Hash) error { return ctx.Err() }
	}
	names, err := store.recoverIndex(ctx)
	store.OnBorrow = nil
	if recoverTail && err == nil && size > int64(s.Tail) {
		err = f.Truncate(int64(s.Tail))
	}
	if recoverTail && err == nil {
		err = f.Sync()
	}
	if err != nil {
		store.Release()
		return nil, nil, err
	}
	return store, names, nil
}

func (s *Store) recoverIndex(ctx context.Context) (map[string]Hash, error) {
	data := s.region.Bytes()
	if uint64(len(data)) < s.Tail {
		return nil, chunk.ErrCorrupt
	}
	var index table
	for pos := uint64(DataStart); pos < s.Tail; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.Tail-pos < 16 {
			return nil, chunk.ErrCorrupt
		}
		size := 16 + uint64(binary.LittleEndian.Uint32(data[pos+8:]))
		end := pos + size
		next := (end + 7) &^ 7
		if next > s.Tail {
			return nil, chunk.ErrCorrupt
		}
		raw := data[pos:end]
		if _, err := chunk.Decode(raw); err != nil {
			return nil, err
		}
		for _, b := range data[end:next] {
			if b != 0 {
				return nil, chunk.ErrCorrupt
			}
		}
		h := Hash(blake3.Sum256(raw))
		if h == (Hash{}) {
			return nil, chunk.ErrCorrupt
		}
		if _, present := index.get(h); !present {
			index.insert(slot{hash: h, offset: pos, length: uint32(size)})
		}
		pos = next
	}
	s.index = publishTable(nil, index)
	return verify(s)
}
