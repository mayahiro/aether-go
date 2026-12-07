package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func benchmarkIndexDB(b *testing.B) (full, lazy string, head Hash32) {
	b.Helper()
	dir := b.TempDir()
	lazy, full = filepath.Join(dir, "indexed"), filepath.Join(dir, "full")
	db := indexedDB(b, lazy, Options{PersistChunkIndex: true, Clock: &dst.Clock{Time: 123}})
	value := make([]byte, 6656)
	for batch := range 16 {
		var err error
		head, err = db.Update("main", func(tx WriteTx) error {
			for j := range 512 {
				var k [4]byte
				id := uint32(batch*512 + j)
				binary.BigEndian.PutUint32(k[:], id)
				binary.BigEndian.PutUint32(value, id)
				if err := tx.Put(k[:], value); err != nil {
					return err
				}
			}
			return nil
		})
		requireOK(b, err)
	}
	requireOK(b, db.Close())
	requireOK(b, os.Link(lazy, full))
	return
}

func heapAfterGC() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

func BenchmarkChunkIndex(b *testing.B) {
	full, lazy, head := benchmarkIndexDB(b)
	var key [4]byte
	binary.BigEndian.PutUint32(key[:], 4096)
	ctx := context.Background()
	for _, mode := range []VerifyMode{VerifyOnOpen, VerifyLazy} {
		name, path := "Full", full
		var ropts storage.RecoveryOptions
		if mode == VerifyLazy {
			name, path = "Lazy", lazy
			ropts = storage.RecoveryOptions{IndexFS: storage.OSFS{}, Lazy: true}
		}
		open := func(b *testing.B) *ReadOnlyDB {
			r, err := OpenReadOnlyWithOptions(ctx, path, ReadOnlyOptions{VerifyMode: mode})
			requireOK(b, err)
			if r.db.current.Load().store.FullyVerified() != (mode == VerifyOnOpen) {
				b.Fatal("unexpected recovery path")
			}
			return r
		}
		b.Run("Open/"+name, func(b *testing.B) {
			var count int
			ropts.OnBorrow = func(Hash32) error { count++; return nil }
			o, err := storage.ObserveIndexed(ctx, path, ropts)
			requireOK(b, err)
			tail := o.Tail
			o.Close()
			before := heapAfterGC()
			r := open(b)
			retained := heapAfterGC() - before
			runtime.KeepAlive(r)
			requireOK(b, r.Close())
			var minor, major int64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var first, last syscall.Rusage
				requireOK(b, syscall.Getrusage(syscall.RUSAGE_SELF, &first))
				r := open(b)
				requireOK(b, syscall.Getrusage(syscall.RUSAGE_SELF, &last))
				minor += int64(last.Minflt - first.Minflt)
				major += int64(last.Majflt - first.Majflt)
				b.StopTimer()
				requireOK(b, r.Close())
				b.StartTimer()
			}
			b.ReportMetric(float64(count), "borrows/open")
			b.ReportMetric(float64(tail)/(1<<20), "MiB/db")
			b.ReportMetric(float64(retained), "retained-B/open")
			b.ReportMetric(float64(minor)/float64(b.N), "minflt/open")
			b.ReportMetric(float64(major)/float64(b.N), "majflt/open")
		})
		get := func(b *testing.B, s Snapshot) {
			v, ok, err := s.Get(key[:])
			if err != nil || !ok || len(v) != 6656 || !bytes.Equal(v[:4], key[:]) {
				b.Fatal(ok, err)
			}
		}
		b.Run("FirstGet/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				r := open(b)
				s, err := r.SnapshotAt(head)
				requireOK(b, err)
				b.StartTimer()
				get(b, s)
				b.StopTimer()
				requireOK(b, s.Close())
				requireOK(b, r.Close())
				b.StartTimer()
			}
		})
		b.Run("WarmGet/"+name, func(b *testing.B) {
			r := open(b)
			defer r.Close()
			s, err := r.SnapshotAt(head)
			requireOK(b, err)
			defer s.Close()
			get(b, s)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				get(b, s)
			}
		})
	}
}

func BenchmarkChunkIndexUpdate(b *testing.B) {
	for _, persist := range []bool{false, true} {
		b.Run(fmt.Sprintf("persist_%t", persist), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "data")
			db := indexedDB(b, path, Options{PersistChunkIndex: persist, Clock: &dst.Clock{Time: 1}})
			mustPut(b, db, "main", "initial", nil)
			requireOK(b, db.WriteChunkIndex(b.Context()))
			before, err := os.Stat(path + ".cidx")
			requireOK(b, err)
			k := []byte("key")
			v := []byte("value")
			put := func(tx WriteTx) error { return tx.Put(k, v) }
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := db.Update("main", put); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			after, err := os.Stat(path + ".cidx")
			requireOK(b, err)
			if !os.SameFile(before, after) || before.ModTime() != after.ModTime() {
				b.Fatal("sidecar rewritten")
			}
			b.ReportMetric(0, "index-writes/op")
			requireOK(b, db.Close())
		})
	}
}
