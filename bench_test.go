package aether

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/storage"
)

func numberKey(i int) []byte {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], uint64(i))
	return k[:]
}

var inlineValue = bytes.Repeat([]byte{0x5a}, 48)
var blobValue = bytes.Repeat([]byte{0xa5}, 2049)

func benchValue(i int) []byte {
	if i%256 == 0 {
		return blobValue
	}
	return inlineValue
}

func populate(b *testing.B, n int, fs FS) (*DB, Hash32) {
	b.Helper()
	db, err := Open(filepath.Join(b.TempDir(), "bench.aether"), &Options{FS: fs})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := db.Close(); err != nil {
			b.Error(err)
		}
	})
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := 0; i < n; i++ {
			if err := tx.Put(numberKey(i), benchValue(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	return db, h
}

func BenchmarkSnapshotGet(b *testing.B) {
	db, h := populate(b, 100000, nil)
	s, err := db.SnapshotAt(h)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	keys := [2][]byte{numberKey(512), numberKey(513)}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		j := i & 1
		v, ok, err := s.Get(keys[j])
		if err != nil || !ok || !bytes.Equal(v, benchValue(512+j)) {
			b.Fatal("get", err)
		}
		i++
	}
}

func BenchmarkSnapshotScan(b *testing.B) {
	db, h := populate(b, 100000, nil)
	s, err := db.SnapshotAt(h)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	start, end := numberKey(1024), numberKey(1536)
	pos := 0
	consume := func(e Entry) bool {
		if binary.BigEndian.Uint64(e.Key) != uint64(pos) || !bytes.Equal(e.Value, benchValue(pos)) {
			b.Fatal("scan row", pos)
		}
		pos++
		return true
	}
	b.ReportAllocs()
	for b.Loop() {
		pos = 1024
		if err := s.Scan(start, end, consume); err != nil || pos != 1536 {
			b.Fatal("scan", pos, err)
		}
	}
}

type timedFS struct{ file *timedFile }
type timedFile struct {
	File
	measuring bool
	elapsed   time.Duration
	calls     int
	mappings  int
}

func (f *timedFile) MapReadOnly(length int64) (Mapping, error) {
	f.mappings++
	return f.File.MapReadOnly(length)
}

func (fs *timedFS) OpenOwned(path string) (File, error) {
	f, err := (storage.OSFS{}).OpenOwned(path)
	if err != nil {
		return nil, err
	}
	fs.file = &timedFile{File: f}
	return fs.file, nil
}

func (f *timedFile) Sync() error {
	if !f.measuring {
		return f.File.Sync()
	}
	start := time.Now()
	err := f.File.Sync()
	f.elapsed += time.Since(start)
	f.calls++
	return err
}

func BenchmarkBranch(b *testing.B) {
	fs := new(timedFS)
	db, _ := populate(b, 1000000, fs)
	file := fs.file
	runtime.GC()
	g := db.current.Load()
	base, names := g.store, g.names
	base.Retain()
	defer base.Release()
	var other [storage.BlockSize]byte
	off := int64(base.Generation&1) * storage.BlockSize
	if _, err := file.ReadAt(other[:], off); err != nil {
		b.Fatal(err)
	}
	restore := func() {
		if err := storage.WriteAt(file, other[:], off); err != nil {
			b.Fatal(err)
		}
		if err := file.Sync(); err != nil {
			b.Fatal(err)
		}
		base.Retain()
		db.current.Swap(db.generation(base, names)).release()
	}
	mappings := file.mappings
	base.OnBorrow = func(h Hash32) error {
		if h != base.Refs {
			b.Fatalf("branch accessed a non-refs chunk: %x", h)
		}
		return nil
	}
	if err := db.Branch("branch-ffffffff", "main"); err != nil {
		b.Fatal(err)
	}
	base.OnBorrow = nil
	newMappings := file.mappings - mappings
	restore()
	iteration := 0
	name := "branch-00000000"
	var elapsed, syncTime time.Duration
	b.ReportAllocs()
	for b.Loop() {
		file.calls = 0
		file.elapsed = 0
		file.measuring = true
		start := time.Now()
		err := db.Branch(name, "main")
		elapsed += time.Since(start)
		file.measuring = false
		syncTime += file.elapsed
		if file.calls != 2 || err != nil {
			b.Fatal("branch", file.calls, err)
		}
		b.StopTimer()
		restore()
		iteration++
		name = fmt.Sprintf("branch-%08x", iteration)
		b.StartTimer()
	}
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N), "with-sync-ns/op")
	b.ReportMetric(float64((elapsed-syncTime).Nanoseconds())/float64(b.N), "no-sync-ns/op")
	b.ReportMetric(float64(newMappings), "mappings/branch")
}
