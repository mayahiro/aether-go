package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
	"sync/atomic"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

const chunkIndexMagic = "AETHERIX"
const headerSize = 320
const entrySize = 44

var ErrChunkIndexUnsupported = errors.New("aether: storage does not support chunk index")

type ChunkIndexFS interface {
	OpenChunkIndex(source File) (File, error)
	BeginChunkIndex(source File, output string) (ChunkIndexWork, error)
	RemoveChunkIndex(source File) (bool, error)
}

type ChunkIndexWork interface {
	Candidate() File
	Publish(ctx context.Context, installed File) error
	Cleanup() error
}

type anchors struct{ first, last slot }

func (a *anchors) append(s slot) {
	if a.first.length == 0 {
		a.first = s
	}
	a.last = s
}

func fanoutBits(n uint64) uint32 {
	switch {
	case n < 64:
		return 0
	case n < 4096:
		return 8
	case n < 65536:
		return 12
	default:
		return 16
	}
}

func entriesOffset(bits uint32) uint64 {
	directoryBytes := ((uint64(1) << bits) + 1) * 4
	return headerSize + ((directoryBytes + 7) &^ 7)
}

func ChunkIndexSize(n uint64) uint64 { return entriesOffset(fanoutBits(n)) + n*entrySize }

func bucket(h Hash, bits uint32) uint32 {
	return uint32(binary.BigEndian.Uint16(h[:2])) >> (16 - bits)
}

type diskIndex struct {
	*region
	super Super
	anchors
	dir, entries []byte
	bits, count  uint32
	verified     []atomic.Uint64
}

func (d *diskIndex) entry(i uint32) slot {
	p := d.entries[uint64(i)*entrySize:]
	return slot{hash: Hash(p[:32]), offset: binary.LittleEndian.Uint64(p[32:]), length: binary.LittleEndian.Uint32(p[40:])}
}

func (d *diskIndex) bound(b uint32) uint32 {
	return binary.LittleEndian.Uint32(d.dir[uint64(b)*4:])
}

func (d *diskIndex) find(h Hash) (uint32, bool) {
	if d == nil {
		return 0, false
	}
	b := bucket(h, d.bits)
	lo, end := d.bound(b), d.bound(b+1)
	hi := end
	for lo < hi {
		mid := lo + (hi-lo)/2
		p := d.entries[uint64(mid)*entrySize:][:32]
		if bytes.Compare(p, h[:]) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < end && Hash(d.entries[uint64(lo)*entrySize:][:32]) == h
}

func (d *diskIndex) known(i uint32) bool {
	return d.verified == nil || d.verified[uint64(i)>>6].Load()&(uint64(1)<<(i&63)) != 0
}

func (d *diskIndex) mark(i uint32) {
	d.verified[uint64(i)>>6].Or(uint64(1) << (i & 63))
}

func validLocation(s slot, tail uint64) bool {
	return s.offset >= DataStart && s.offset%8 == 0 && s.offset <= tail &&
		s.length >= 16 && s.length <= 16+chunk.MaxBlobBytes && uint64(s.length) <= tail-s.offset
}

func (a anchors) valid(tail, count uint64) bool {
	if tail == DataStart {
		return count == 0 && a == (anchors{})
	}
	f, l := a.first, a.last
	if count == 0 || f.hash == (Hash{}) || l.hash == (Hash{}) || !validLocation(f, tail) || !validLocation(l, tail) ||
		(l.offset+uint64(l.length)+7)&^7 != tail {
		return false
	}
	if l.offset == DataStart {
		return f == l
	}
	return (f.offset+uint64(f.length)+7)&^7 <= l.offset
}

func validIndexHeader(p []byte) bool {
	return len(p) == headerSize && string(p[:8]) == chunkIndexMagic && binary.LittleEndian.Uint32(p[8:]) == 1 &&
		binary.LittleEndian.Uint64(p[112:]) == 0 && allZero(p[232:288]) && Hash(p[288:]) == blake3.Sum256(p[:288])
}

func parseIndexHeader(p []byte, super Super, size int64) (*diskIndex, error) {
	le := binary.LittleEndian
	if size < headerSize+8 || !validIndexHeader(p) {
		return nil, chunk.ErrCorrupt
	}
	bound := Super{Generation: le.Uint64(p[16:]), Refs: Hash(p[24:56]), Tail: le.Uint64(p[56:]), Flags: le.Uint64(p[64:]), MetaRoot: Hash(p[72:104])}
	n, bits := le.Uint64(p[104:]), le.Uint32(p[12:])
	if bound != super || bound.Generation == 0 || bound.Tail < DataStart || bound.Tail > math.MaxInt64 || bound.Tail%8 != 0 ||
		bound.Flags > 3 || n > math.MaxUint32 || n > (bound.Tail-DataStart)/16 || bits > 16 {
		return nil, chunk.ErrCorrupt
	}
	expected := entriesOffset(bits) + n*entrySize
	if expected > math.MaxInt || uint64(size) != expected {
		return nil, chunk.ErrCorrupt
	}
	a := anchors{first: slot{hash: Hash(p[168:200]), length: le.Uint32(p[152:])}, last: slot{hash: Hash(p[200:232]), offset: le.Uint64(p[160:]), length: le.Uint32(p[156:])}}
	if bound.Tail != DataStart {
		a.first.offset = DataStart
	}
	if !a.valid(bound.Tail, n) {
		return nil, chunk.ErrCorrupt
	}
	return &diskIndex{super: bound, anchors: a, bits: bits, count: uint32(n)}, nil
}

func allZero(p []byte) bool {
	for _, b := range p {
		if b != 0 {
			return false
		}
	}
	return true
}

func readDiskIndex(ctx context.Context, f File, s *Store, lazy bool) (*diskIndex, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	var header [headerSize]byte
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, headerSize), header[:]); err != nil {
		return nil, err
	}
	d, err := parseIndexHeader(header[:], s.Super, size)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	m, err := f.MapReadOnly(size)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, chunk.ErrCorrupt
	}
	d.region = newRegion(m)
	err = d.validate(ctx, header[:], s)
	if err != nil {
		d.release()
		return nil, err
	}
	if lazy {
		d.verified = make([]atomic.Uint64, (uint64(d.count)+63)/64)
	}
	return d, nil
}

func (d *diskIndex) validate(ctx context.Context, header []byte, s *Store) error {
	p := d.Bytes()
	start := entriesOffset(d.bits)
	if uint64(len(p)) != start+uint64(d.count)*entrySize || !bytes.Equal(p[:headerSize], header) ||
		Hash(header[120:152]) != blake3.Sum256(p[headerSize:]) {
		return chunk.ErrCorrupt
	}
	buckets := uint32(1) << d.bits
	end := headerSize + (uint64(buckets)+1)*4
	d.dir, d.entries = p[headerSize:end], p[start:]
	if d.bound(0) != 0 || d.bound(buckets) != d.count || !allZero(p[end:start]) {
		return chunk.ErrCorrupt
	}
	var prev Hash
	for b := range buckets {
		lo, hi := d.bound(b), d.bound(b+1)
		if hi < lo || hi > d.count {
			return chunk.ErrCorrupt
		}
		for i := lo; i < hi; i++ {
			if i%1024 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := d.entry(i)
			if bytes.Compare(e.hash[:], prev[:]) <= 0 || bucket(e.hash, d.bits) != b || !validLocation(e, s.Tail) {
				return chunk.ErrCorrupt
			}
			prev = e.hash
		}
	}
	if d.count == 0 {
		return nil
	}
	i, ok := d.find(d.first.hash)
	if !ok || d.entry(i) != d.first {
		return chunk.ErrCorrupt
	}
	if _, ok = d.find(d.last.hash); !ok {
		return chunk.ErrCorrupt
	}
	if err := s.checkFrame(d.first); err != nil {
		return err
	}
	if d.last != d.first {
		return s.checkFrame(d.last)
	}
	return nil
}

func (s *Store) checkFrame(e slot) error {
	data := s.region.Bytes()
	if uint64(len(data)) < s.Tail || !validLocation(e, s.Tail) {
		return chunk.ErrCorrupt
	}
	f, _, err := readFrame(data, e.offset, s.Tail)
	if err != nil || f.length != e.length {
		return chunk.ErrCorrupt
	}
	h, err := f.hash(data)
	if err != nil || h != e.hash {
		return chunk.ErrCorrupt
	}
	return nil
}

func (s *Store) entryCount() uint64 {
	var n uint64
	for t := s.index; t != nil; t = t.older {
		n += uint64(t.top.used)
	}
	if s.disk != nil {
		n += uint64(s.disk.count)
	}
	return n
}

func (s *Store) encodeChunkIndex(ctx context.Context) ([]byte, []atomic.Uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	n := s.entryCount()
	if n > math.MaxUint32 || ChunkIndexSize(n) > math.MaxInt {
		return nil, nil, chunk.ErrCorrupt
	}
	var verified []atomic.Uint64
	if !s.FullyVerified() {
		verified = make([]atomic.Uint64, (n+63)/64)
	}
	bits := fanoutBits(n)
	p := make([]byte, ChunkIndexSize(n))
	le := binary.LittleEndian
	copy(p, chunkIndexMagic)
	le.PutUint32(p[8:], 1)
	le.PutUint32(p[12:], bits)
	le.PutUint64(p[16:], s.Generation)
	copy(p[24:], s.Refs[:])
	le.PutUint64(p[56:], s.Tail)
	le.PutUint64(p[64:], s.Flags)
	copy(p[72:], s.MetaRoot[:])
	le.PutUint64(p[104:], n)
	le.PutUint32(p[152:], s.first.length)
	le.PutUint32(p[156:], s.last.length)
	le.PutUint64(p[160:], s.last.offset)
	copy(p[168:], s.first.hash[:])
	copy(p[200:], s.last.hash[:])
	var old uint32
	if s.disk != nil {
		old = s.disk.count
	}
	delta := make([]slot, 0, n-uint64(old))
	for t := s.index; t != nil; t = t.older {
		for i, e := range t.top.slots {
			if i%1024 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, nil, err
				}
			}
			if e.hash != (Hash{}) {
				delta = append(delta, e)
			}
		}
	}
	slices.SortFunc(delta, func(a, b slot) int { return bytes.Compare(a.hash[:], b.hash[:]) })
	entries := p[entriesOffset(bits):]
	var di, nextBucket uint32
	var mi int
	for i := uint64(0); i < n; i++ {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		var e slot
		if di < old {
			e = s.disk.entry(di)
		}
		fromDelta := mi < len(delta) && (di == old || bytes.Compare(delta[mi].hash[:], e.hash[:]) < 0)
		if verified != nil && (fromDelta || s.disk.known(di)) {
			verified[i>>6].Or(uint64(1) << (i & 63))
		}
		if fromDelta {
			e = delta[mi]
			mi++
		} else {
			di++
		}
		for b := bucket(e.hash, bits); nextBucket <= b; nextBucket++ {
			le.PutUint32(p[headerSize+nextBucket*4:], uint32(i))
		}
		dest := entries[i*entrySize:]
		copy(dest, e.hash[:])
		le.PutUint64(dest[32:], e.offset)
		le.PutUint32(dest[40:], e.length)
	}
	for ; nextBucket <= 1<<bits; nextBucket++ {
		le.PutUint32(p[headerSize+nextBucket*4:], uint32(n))
	}
	tableHash := blake3.Sum256(p[headerSize:])
	copy(p[120:], tableHash[:])
	headerHash := blake3.Sum256(p[:288])
	copy(p[288:], headerHash[:])
	return p, verified, ctx.Err()
}

func ChunkIndexInfo(f File) (gen, count uint64, size int64, err error) {
	var p [headerSize]byte
	if _, err = io.ReadFull(io.NewSectionReader(f, 0, headerSize), p[:]); err != nil {
		return
	}
	if !validIndexHeader(p[:]) {
		return 0, 0, 0, chunk.ErrCorrupt
	}
	size, err = f.Size()
	return binary.LittleEndian.Uint64(p[16:]), binary.LittleEndian.Uint64(p[104:]), size, err
}
