package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/record"
)

type logMapping []byte

func TestStageVerifyBorrowUsesEffectiveMetadata(t *testing.T) {
	h := Hash{2}
	meta := EditMeta(nil)
	meta.Set(EdgeKey(chunk.Edge{Owner: Hash{1}, Role: chunk.BlobRole}), string(h[:]))
	stage := &Stage{Base: &Store{Meta: &meta.Metadata}}
	if _, err := stage.VerifyBorrow(h); !errors.Is(err, ErrMissingLocalChunks) {
		t.Fatal("base missing edge", err)
	}
	stage.Meta = EditMeta(stage.Base.Meta)
	stage.Meta.Resolve(h)
	if _, err := stage.VerifyBorrow(h); !errors.Is(err, chunk.ErrCorrupt) || errors.Is(err, ErrMissingLocalChunks) {
		t.Fatal("resolved missing edge", err)
	}
}

func (m logMapping) Bytes() []byte { return m }
func (m logMapping) Close() error  { return nil }
func appendFrame(data []byte, raw chunk.View) []byte {
	data = append(data, raw...)
	return append(data, make([]byte, (-len(raw))&7)...)
}
func recoverLog(ctx context.Context, data []byte, tail int) (*Store, error) {
	s := &Store{Super: Super{Generation: 1, Tail: uint64(tail)}, region: newRegion(logMapping(data))}
	_, err := s.recoverIndex(ctx)
	return s, err
}

type cancelReads struct {
	context.Context
	left atomic.Int64
}

func (c *cancelReads) Err() error {
	if c.left.Add(-1) <= 0 {
		return context.Canceled
	}
	return nil
}
func TestRecoverLogBatches(t *testing.T) {
	leaf := chunk.EncodeTree(0, []chunk.Item{{Key: []byte("a")}})
	schema, err := chunk.EncodeSchema(record.Schema{Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, count := range []int{2, 17000} {
		data := make([]byte, DataStart)
		for i := range count {
			if i%2 == 0 {
				data = appendFrame(data, leaf)
			} else {
				data = appendFrame(data, schema)
			}
		}
		if count > 2 {
			large := chunk.EncodeBlob(make([]byte, 8<<20))
			for range 5 {
				data = appendFrame(data, large)
				data = appendFrame(data, leaf)
			}
		}
		serial := runtime.GOMAXPROCS(1)
		a, err := recoverLog(t.Context(), data, len(data))
		runtime.GOMAXPROCS(serial)
		if err != nil {
			t.Fatal(err)
		}
		b, err := recoverLog(t.Context(), data, len(data))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(a.index.top.slots, b.index.top.slots) || len(b.index.top.slots) > 8 {
			t.Fatal("index order or duplicate growth")
		}
		loc, _ := b.index.get(blake3.Sum256(leaf))
		if loc.offset != DataStart {
			t.Fatal(loc)
		}
		a.Release()
		b.Release()
	}
	data := make([]byte, DataStart)
	for range 14000 {
		data = appendFrame(data, leaf)
	}
	bad := func(name string, p []byte, tail int) {
		t.Helper()
		if _, err := recoverLog(t.Context(), p, tail); !errors.Is(err, chunk.ErrCorrupt) {
			t.Fatal(name, err)
		}
	}
	bad("short mapping", data, len(data)+1)
	bad("short tail", data, len(data)-1)
	for _, i := range []int{0, 2048, 4095, 4096, 13999} {
		p := bytes.Clone(data)
		pos := DataStart + i*((len(leaf)+7)&^7)
		p[pos] = 0
		bad("invalid frame", p, len(p))
		p[pos] = data[pos]
		p[pos+len(leaf)] = 1
		bad("padding", p, len(p))
	}
	for _, size := range []int{chunk.MaxBlobBytes + 1, 32<<20 + 1} {
		p := bytes.Clone(data)
		binary.LittleEndian.PutUint32(p[DataStart+8:], uint32(size))
		bad("oversize", p, len(p))
	}
	for _, n := range []int64{0, 200} {
		ctx := &cancelReads{Context: t.Context()}
		ctx.left.Store(n)
		if _, err := recoverLog(ctx, data, len(data)); err != context.Canceled {
			t.Fatal(err)
		}
	}
}
func BenchmarkRecoveryBatch(b *testing.B) {
	leaf := chunk.EncodeTree(0, []chunk.Item{{Key: []byte("a")}})
	schema, _ := chunk.EncodeSchema(record.Schema{Version: 1})
	for _, layout := range []string{"small", "mixed", "schema"} {
		data := []byte{}
		var frames []logFrame
		for i := range 4096 {
			raw := leaf
			if layout == "mixed" && i < 3 {
				raw = chunk.EncodeBlob(make([]byte, 8<<20))
			}
			if layout == "schema" {
				raw = schema
			}
			frames = append(frames, logFrame{uint64(len(data)), uint32(len(raw))})
			data = appendFrame(data, raw)
		}
		for _, stride := range []int{1, 16} {
			b.Run(fmt.Sprintf("%s/%d", layout, stride), func(b *testing.B) {
				hashes := make([]Hash, len(frames))
				b.ReportAllocs()
				b.SetBytes(int64(len(data)))
				for b.Loop() {
					if err := hashFrames(b.Context(), data, frames, hashes, runtime.GOMAXPROCS(0), stride); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkRecoverIndexEntries(b *testing.B) {
	const frames = 8192
	for _, unique := range []int{1, frames} {
		b.Run(fmt.Sprintf("distinct-%d", unique), func(b *testing.B) {
			data := make([]byte, DataStart)
			for i := range frames {
				key := binary.BigEndian.AppendUint64(nil, uint64(i%unique))
				data = appendFrame(data, chunk.EncodeTree(0, []chunk.Item{{Key: key}}))
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(data) - DataStart))
			var slots int
			for b.Loop() {
				s, err := recoverLog(b.Context(), data, len(data))
				if err != nil {
					b.Fatal(err)
				}
				slots = len(s.index.top.slots)
				s.Release()
			}
			b.ReportMetric(float64(slots), "index-slots")
		})
	}
}
