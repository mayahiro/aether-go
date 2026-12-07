package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
)

type indexBytes struct {
	File
	raw  []byte
	size int64
	maps int
}

func (f *indexBytes) ReadAt(p []byte, off int64) (int, error) {
	return bytes.NewReader(f.raw).ReadAt(p, off)
}
func (f *indexBytes) Size() (int64, error) { return f.size, nil }
func (f *indexBytes) MapReadOnly(n int64) (Mapping, error) {
	f.maps++
	if n != int64(len(f.raw)) {
		return nil, io.ErrUnexpectedEOF
	}
	return logMapping(f.raw), nil
}
func (f *indexBytes) Close() error { return nil }
func (f *indexBytes) Sync() error  { return nil }
func (f *indexBytes) WriteAt(p []byte, off int64) (int, error) {
	if off != 0 {
		return 0, os.ErrInvalid
	}
	f.raw = bytes.Clone(p)
	f.size = int64(len(p))
	return len(p), nil
}

type memoryIndex struct {
	ChunkIndexFS
	ChunkIndexWork
	f *indexBytes
}

func (m memoryIndex) Candidate() File                   { return m.f }
func (m memoryIndex) OpenChunkIndex(File) (File, error) { return m.f, nil }

type indexFixture struct {
	Name, Log, Index  string
	Generation, Count uint64
	Bits              uint32 `json:"fanout_bits"`
}

func fixtures(t *testing.T) (map[string]indexFixture, []struct {
	Name, Base string
	Size       int
	Patches    []struct {
		Offset int
		Hex    string
	}
}) {
	t.Helper()
	var v struct {
		Valid   []indexFixture
		Invalid []struct {
			Name, Base string
			Size       int
			Patches    []struct {
				Offset int
				Hex    string
			}
		}
	}
	p, err := os.ReadFile("../../spec/vectors/chunk_index_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(p, &v); err != nil {
		t.Fatal(err)
	}
	out := map[string]indexFixture{}
	for _, c := range v.Valid {
		out[c.Name] = c
	}
	return out, v.Invalid
}
func unhex(t *testing.T, x string) []byte {
	t.Helper()
	p, err := hex.DecodeString(x)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func (c indexFixture) store(t *testing.T) (*Store, *indexBytes) {
	t.Helper()
	p := append(make([]byte, DataStart), unhex(t, c.Log)...)
	s := &Store{Super: Super{Generation: c.Generation, Tail: uint64(len(p))}, region: newRegion(logMapping(p))}
	raw := unhex(t, c.Index)
	return s, &indexBytes{raw: raw, size: int64(len(raw))}
}

func TestChunkIndexVectors(t *testing.T) {
	v, bad := fixtures(t)
	for name, c := range v {
		t.Run(name, func(t *testing.T) {
			s, f := c.store(t)
			defer s.Release()
			if _, err := s.recoverIndex(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := s.entryCount(); got != c.Count {
				t.Fatal(got, c.Count)
			}
			if c.Bits == fanoutBits(c.Count) {
				p, _, err := s.encodeChunkIndex(t.Context())
				if err != nil || !bytes.Equal(p, f.raw) {
					t.Fatal("writer differs", err)
				}
			}
			d, err := readDiskIndex(t.Context(), f, s, true)
			if err != nil {
				t.Fatal(err)
			}
			defer d.release()
			if d.anchors != s.anchors || d.bits != c.Bits || f.maps != 1 {
				t.Fatal(d.anchors, d.bits, f.maps)
			}
			for i := range d.count {
				e := d.entry(i)
				pos, ok := d.find(e.hash)
				got, found := s.locate(e.hash)
				if !ok || !found || pos != i || got != e || d.known(i) {
					t.Fatal(e, i)
				}
			}
		})
	}
	for _, c := range bad {
		t.Run(c.Name, func(t *testing.T) {
			s, f := v[c.Base].store(t)
			defer s.Release()
			f.raw = slices.Grow(f.raw, max(0, c.Size-len(f.raw)))[:c.Size]
			for _, p := range c.Patches {
				copy(f.raw[p.Offset:], unhex(t, p.Hex))
			}
			f.size = int64(c.Size)
			d, err := readDiskIndex(t.Context(), f, s, true)
			if err == nil {
				d.release()
				t.Fatal("accepted invalid index")
			}
		})
	}
	for _, v := range []struct {
		n    uint64
		bits uint32
	}{{0, 0}, {63, 0}, {64, 8}, {4095, 8}, {4096, 12}, {65535, 12}, {65536, 16}, {1<<32 - 1, 16}} {
		if fanoutBits(v.n) != v.bits {
			t.Fatal(v)
		}
	}
	s, f := v["small"].store(t)
	defer s.Release()
	f.size = 1 << 50
	if _, err := readDiskIndex(t.Context(), f, s, true); err == nil || f.maps != 0 {
		t.Fatal("mapped impossible length", f.maps, err)
	}
}

func TestChunkIndexFirstReadAndDedup(t *testing.T) {
	v, _ := fixtures(t)
	for _, at := range []int{0, 24, 28, -1} {
		t.Run(fmt.Sprintf("flip_%d", at), func(t *testing.T) {
			s, f := v["small"].store(t)
			defer s.Release()
			_, err := s.recoverWithIndex(t.Context(), nil, memoryIndex{f: f}, true)
			if err != nil || s.FullyVerified() || s.disk == nil {
				t.Fatal(err)
			}
			p := s.region.Bytes()
			other := DataStart + 32
			raw := bytes.Clone(p[other : other+28])
			h := blake3.Sum256(raw)
			i, _ := s.disk.find(h)
			if s.disk.known(i) {
				t.Fatal("premature verification")
			}
			if at < 0 {
				if _, err = s.Borrow(h); err != nil || !s.disk.known(i) {
					t.Fatal(err)
				}
				p[other+28] ^= 1
				if allocs := testing.AllocsPerRun(50, func() {
					if _, err := s.Borrow(h); err != nil {
						panic(err)
					}
				}); allocs != 0 {
					t.Fatal(allocs)
				}
				return
			}
			p[other+at] ^= 1
			if _, err = s.Borrow(h); !errors.Is(err, chunk.ErrCorrupt) || s.disk.known(i) {
				t.Fatal(at, err)
			}
			stage := Stage{Base: s}
			if _, err = stage.Put(raw); !errors.Is(err, chunk.ErrCorrupt) {
				t.Fatal("duplicate", err)
			}
			if err = s.Verify(t.Context()); !errors.Is(err, chunk.ErrCorrupt) || s.FullyVerified() {
				t.Fatal("promotion", err)
			}
		})
	}
}

func TestChunkIndexMergeVerifiedSlots(t *testing.T) {
	v, _ := fixtures(t)
	s, f := v["small"].store(t)
	defer s.Release()
	if _, err := s.recoverWithIndex(t.Context(), nil, memoryIndex{f: f}, true); err != nil {
		t.Fatal(err)
	}
	known := map[Hash]bool{}
	for i := range s.disk.count {
		if i%2 == 0 {
			h := s.disk.entry(i).hash
			if _, err := s.Borrow(h); err != nil {
				t.Fatal(err)
			}
			known[h] = true
		}
	}
	stage := Stage{Base: s}
	for i := range 64 {
		h, err := stage.Put(chunk.EncodeTree(0, []chunk.Item{{Key: []byte{byte(i)}}}))
		if err != nil {
			t.Fatal(err)
		}
		known[h] = true
	}
	p := append(bytes.Clone(s.region.Bytes()), stage.log...)
	next := &Store{Super: s.Super, region: newRegion(logMapping(p)), anchors: anchors{s.first, stage.last}, disk: s.disk, index: publishTable(nil, stage.additions)}
	next.Generation++
	next.Tail = uint64(len(p))
	s.disk.refs.Add(1)
	defer next.Release()
	prep, err := next.PrepareChunkIndex(t.Context(), memoryIndex{f: &indexBytes{}})
	if err != nil {
		t.Fatal(err)
	}
	installed := prep.Adopt(next)
	defer installed.Release()
	for i := range installed.disk.count {
		h := installed.disk.entry(i).hash
		if installed.disk.known(i) != known[h] {
			t.Fatal("new slot", h, i)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = installed.Verify(ctx); !errors.Is(err, context.Canceled) || installed.FullyVerified() {
		t.Fatal(err)
	}
	if err = installed.Verify(t.Context()); err != nil || !installed.FullyVerified() || s.FullyVerified() {
		t.Fatal(err)
	}
}

func TestChunkIndexPhysicalBindingAndCompleteness(t *testing.T) {
	v, _ := fixtures(t)
	s, f := v["small"].store(t)
	defer s.Release()
	data := s.region.Bytes()[DataStart:]
	first := bytes.Clone(data[:32])
	copy(data[:32], data[32:64])
	copy(data[32:64], first)
	if _, err := s.recoverWithIndex(t.Context(), nil, memoryIndex{f: f}, true); err != nil || !s.FullyVerified() || s.disk != nil {
		t.Fatal("physical fallback", err)
	}
	original, index := v["small"].store(t)
	defer original.Release()
	target := blake3.Sum256(original.region.Bytes()[DataStart+32 : DataStart+32+28])
	pos := bytes.Index(index.raw[328:], target[:]) + 328
	if pos < 328 {
		t.Fatal("fixture hash missing")
	}
	index.raw = slices.Delete(index.raw, pos, pos+entrySize)
	binary.LittleEndian.PutUint64(index.raw[104:], 4)
	binary.LittleEndian.PutUint32(index.raw[324:], 4)
	tableHash := blake3.Sum256(index.raw[320:])
	copy(index.raw[120:], tableHash[:])
	headerHash := blake3.Sum256(index.raw[:288])
	copy(index.raw[288:], headerHash[:])
	index.size = int64(len(index.raw))
	fs := memoryIndex{f: index}
	if _, err := original.recoverWithIndex(t.Context(), nil, fs, true); err != nil || original.FullyVerified() {
		t.Fatal(err)
	}
	if _, err := original.Borrow(target); !errors.Is(err, chunk.ErrCorrupt) {
		t.Fatal("missing", err)
	}
	if err := original.Verify(t.Context()); !errors.Is(err, chunk.ErrCorrupt) || original.FullyVerified() {
		t.Fatal("incomplete index", err)
	}
	eager := &Store{Super: original.Super, region: original.region}
	if _, err := eager.recoverWithIndex(t.Context(), nil, fs, false); err != nil || !eager.FullyVerified() || eager.disk != nil {
		t.Fatal("eager fallback", err)
	}
	if _, err := eager.Borrow(target); err != nil {
		t.Fatal(err)
	}
}

func TestEagerChunkIndexChecksAllEntries(t *testing.T) {
	fixtures, _ := fixtures(t)
	s, f := fixtures["small"].store(t)
	defer s.Release()
	_, err := s.recoverWithIndex(t.Context(), nil, memoryIndex{f: f}, false)
	if err != nil || !s.FullyVerified() || s.disk == nil || s.disk.verified != nil || s.index != nil {
		t.Fatal("eager disk index", err)
	}
	second := blake3.Sum256(s.region.Bytes()[DataStart+32 : DataStart+32+28])
	i, ok := s.disk.find(second)
	if !ok {
		t.Fatal("missing second frame")
	}
	raw := bytes.Clone(f.raw)
	binary.LittleEndian.PutUint64(raw[entriesOffset(0)+uint64(i)*44+32:], DataStart)
	tableHash := blake3.Sum256(raw[320:])
	copy(raw[120:], tableHash[:])
	headerHash := blake3.Sum256(raw[:288])
	copy(raw[288:], headerHash[:])
	mismatch := &Store{Super: s.Super, region: s.region}
	_, err = mismatch.recoverWithIndex(t.Context(), nil, memoryIndex{f: &indexBytes{raw: raw, size: int64(len(raw))}}, false)
	if err != nil || mismatch.disk != nil || !mismatch.FullyVerified() {
		t.Fatal("eager physical disagreement", err)
	}
}
