package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

const FormatVersion = 1
const BlockSize = 4096
const DataStart = 2 * BlockSize

type Super struct {
	Generation uint64
	Refs       Hash
	Tail       uint64
	Flags      uint64
	MetaRoot   Hash
}

func (s Super) offset() int64 { return int64((s.Generation+1)&1) * BlockSize }
func (s Super) encode(block *[BlockSize]byte) {
	clear(block[:])
	copy(block[:], "AETHERDB")
	le := binary.LittleEndian
	le.PutUint32(block[8:], FormatVersion)
	le.PutUint64(block[16:], s.Generation)
	copy(block[24:], s.Refs[:])
	le.PutUint64(block[56:], s.Tail)
	le.PutUint64(block[64:], s.Flags)
	copy(block[72:], s.MetaRoot[:])
	hash := blake3.Sum256(block[:104])
	copy(block[104:], hash[:])
}

func parseSuper(p []byte, off, size int64) (Super, bool) {
	le := binary.LittleEndian
	s := Super{Generation: le.Uint64(p[16:]), Refs: Hash(p[24:56]), Tail: le.Uint64(p[56:]), Flags: le.Uint64(p[64:]), MetaRoot: Hash(p[72:104])}
	ok := string(p[:8]) == "AETHERDB" && le.Uint32(p[8:]) == FormatVersion && le.Uint32(p[12:]) == 0 &&
		s.Generation != 0 && s.offset() == off && s.Tail >= DataStart && s.Tail <= uint64(size) && s.Tail%8 == 0 &&
		s.Flags <= 3 && Hash(p[104:136]) == blake3.Sum256(p[:104]) && bytes.Count(p[136:], []byte{0}) == BlockSize-136
	return s, ok
}

func Recover(f File) (*Store, map[string]Hash, error) {
	return RecoverDatabase(f, false)
}
func RecoverDatabase(f File, fallback bool) (*Store, map[string]Hash, error) {
	return RecoverIndexed(f, fallback, RecoveryOptions{})
}

type RecoveryOptions struct {
	IndexFS  ChunkIndexFS
	Lazy     bool
	OnBorrow func(Hash) error
}

func RecoverIndexed(f File, fallback bool, opts RecoveryOptions) (*Store, map[string]Hash, error) {
	return readGeneration(context.Background(), f, nil, true, fallback, opts)
}

func CheckSuperFormat(f File) error {
	size, err := f.Size()
	if err != nil || size == 0 {
		return err
	}
	_, _, err = readSupers(f, size, nil)
	return err
}

func readSupers(f File, size int64, expected *Super) (Super, Super, error) {
	var s, older Super
	if size < DataStart {
		return Super{}, Super{}, chunk.ErrCorrupt
	}
	var p [DataStart]byte
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, DataStart), p[:]); err != nil {
		return Super{}, Super{}, err
	}
	for off := 0; off < DataStart; off += BlockSize {
		block := p[off : off+BlockSize]
		if string(block[:8]) == "AETHERDB" && binary.LittleEndian.Uint32(block[8:]) > FormatVersion {
			return Super{}, Super{}, chunk.ErrCorrupt
		}
		v, ok := parseSuper(block, int64(off), size)
		if expected != nil {
			want := *expected
			if want.offset() != int64(off) {
				want.Generation--
			}
			if !ok || v != want {
				return Super{}, Super{}, chunk.ErrCorrupt
			}
		}
		if ok {
			if v.Generation > s.Generation {
				older, s = s, v
			} else {
				older = v
			}
		}
	}
	if s.Generation == 0 {
		return Super{}, Super{}, chunk.ErrCorrupt
	}
	return s, older, nil
}

func readGeneration(ctx context.Context, f File, expected *Super, recoverTail, fallback bool, opts RecoveryOptions) (*Store, map[string]Hash, error) {
	size, err := f.Size()
	if err != nil {
		return nil, nil, err
	}
	var s, older Super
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
		s, older, err = readSupers(f, size, expected)
		if err != nil {
			return nil, nil, err
		}
	}
	store, names, err := verifyGeneration(ctx, f, s, opts)
	if fallback && older.Generation != 0 && errors.Is(err, chunk.ErrCorrupt) {
		store, names, err = verifyGeneration(ctx, f, older, opts)
		if err == nil {
			err = WriteAt(f, []byte{0}, s.offset())
			s = older
		}
	}
	if store == nil {
		return nil, nil, err
	}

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

func verifyGeneration(ctx context.Context, f File, s Super, opts RecoveryOptions) (*Store, map[string]Hash, error) {
	m, err := f.MapReadOnly(int64(s.Tail))
	if err != nil {
		return nil, nil, err
	}
	if m == nil {
		return nil, nil, chunk.ErrCorrupt
	}
	store := &Store{Super: s, region: newRegion(m), OnBorrow: opts.OnBorrow}
	if ctx.Done() != nil {
		store.OnBorrow = func(h Hash) error {
			if err := ctx.Err(); err != nil || opts.OnBorrow == nil {
				return err
			}
			return opts.OnBorrow(h)
		}
	}
	names, err := store.recoverWithIndex(ctx, f, opts.IndexFS, opts.Lazy)
	store.OnBorrow = nil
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var index table
	workers := min(runtime.GOMAXPROCS(0), 64)
	if s.Tail <= DataStart || s.Tail-DataStart < 256<<10 || workers == 1 {
		for pos := uint64(DataStart); pos < s.Tail; {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			frame, next, err := readFrame(data, pos, s.Tail)
			if err != nil {
				return nil, err
			}
			h, err := frame.hash(data)
			if err != nil {
				return nil, err
			}
			frame.insert(&index, &s.anchors, h)
			pos = next
		}
	} else if err := recoverBatches(ctx, data, s.Tail, workers, &index, &s.anchors); err != nil {
		return nil, err
	}
	s.index = publishTable(nil, index)
	names, err := verify(s, false)
	if err == nil {
		s.fullyVerified.Store(true)
	}
	return names, err
}

type logFrame struct {
	offset uint64
	length uint32
}

func readFrame(data []byte, pos, tail uint64) (logFrame, uint64, error) {
	if tail-pos < 16 {
		return logFrame{}, 0, chunk.ErrCorrupt
	}
	body := uint64(binary.LittleEndian.Uint32(data[pos+8:]))
	if body > chunk.MaxBlobBytes || body > tail-pos-16 {
		return logFrame{}, 0, chunk.ErrCorrupt
	}
	end := pos + 16 + body
	next := (end + 7) &^ 7
	if next < end || next > tail {
		return logFrame{}, 0, chunk.ErrCorrupt
	}
	return logFrame{pos, uint32(16 + body)}, next, nil
}
func (f logFrame) hash(data []byte) (Hash, error) {
	end := f.offset + uint64(f.length)
	raw := data[f.offset:end:end]
	if _, err := chunk.Decode(raw); err != nil {
		return Hash{}, chunk.ErrCorrupt
	}
	for _, b := range data[end : (end+7)&^7] {
		if b != 0 {
			return Hash{}, chunk.ErrCorrupt
		}
	}
	h := Hash(blake3.Sum256(raw))
	if h == (Hash{}) {
		return h, chunk.ErrCorrupt
	}
	return h, nil
}
func (f logFrame) insert(idx *table, a *anchors, h Hash) {
	e := slot{hash: h, offset: f.offset, length: f.length}
	a.append(e)
	if _, ok := idx.get(h); !ok {
		idx.insert(e)
	}
}
func recoverBatches(ctx context.Context, data []byte, tail uint64, workers int, index *table, a *anchors) error {
	const maxFrames = 4096
	frames := make([]logFrame, 0, maxFrames)
	hashes := make([]Hash, maxFrames)
	for pos := uint64(DataStart); pos < tail; {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := pos
		stride := 16
		frames = frames[:0]
		for pos < tail && len(frames) < maxFrames {
			frame, next, err := readFrame(data, pos, tail)
			if err != nil {
				return err
			}
			if len(frames) > 0 && next-start > 32<<20 {
				break
			}
			if frame.length > chunk.MaxChunkBytes {
				stride = 1
			}
			frames = append(frames, frame)
			pos = next
		}
		if len(frames) < workers*stride {
			stride = 1
		}
		if err := hashFrames(ctx, data, frames, hashes, workers, stride); err != nil {
			return err
		}
		for i, frame := range frames {
			frame.insert(index, a, hashes[i])
		}
	}
	return nil
}
func hashFrames(ctx context.Context, data []byte, frames []logFrame, hashes []Hash, workers, stride int) error {
	var cursor atomic.Int64
	var corrupt atomic.Bool
	var wg sync.WaitGroup
	for range min(workers, len(frames)) {
		wg.Go(func() {
			for {
				first := int(cursor.Add(int64(stride))) - stride
				if first >= len(frames) {
					return
				}
				for i := first; i < min(first+stride, len(frames)); i++ {
					if corrupt.Load() || ctx.Err() != nil {
						return
					}
					h, err := frames[i].hash(data)
					if err != nil {
						corrupt.Store(true)
						return
					}
					hashes[i] = h
				}
			}
		})
	}
	wg.Wait()
	if corrupt.Load() {
		return chunk.ErrCorrupt
	}
	return ctx.Err()
}
