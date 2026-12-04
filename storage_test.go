package aether

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestFixedDiskImage(t *testing.T) {
	fs := dst.New(1)
	db := openTest(t, fs)
	initial := append(refSuper(1, Hash32{}, 8192), make([]byte, 4096)...)
	if !bytes.Equal(initial, fs.Image("test")) {
		t.Fatal("initial image")
	}
	h, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("key"), []byte("data")) })
	if err != nil {
		t.Fatal(err)
	}
	o := oracle{}
	root := o.tree([]Entry{{[]byte("key"), []byte("data")}})
	want := o.commit(root, Hash32{}, 123)
	refs := o.tree([]Entry{{[]byte("main"), want[:]}})
	if h != want {
		t.Fatalf("commit %x, want %x", h, want)
	}
	log := refLog(o[root], o[want], o[refs])
	image := append(bytes.Clone(initial), log...)
	copy(image[4096:], refSuper(2, refs, uint64(len(image))))
	if !bytes.Equal(image, fs.Image("test")) {
		t.Fatal("generation 2 binary")
	}
	if err = db.Branch("b", "main"); err != nil {
		t.Fatal(err)
	}
	r := o.tree([]Entry{{[]byte("b"), want[:]}, {[]byte("main"), want[:]}})
	image = append(image, refLog(o[r])...)
	copy(image, refSuper(3, r, uint64(len(image))))
	if !bytes.Equal(image, fs.Image("test")) {
		t.Fatal("generation 3 binary")
	}
}

func TestSuperblockSelectionAndPreservation(t *testing.T) {
	o := oracle{}
	h := o.commit(Hash32{}, Hash32{}, 1)
	refs := o.tree([]Entry{{[]byte("main"), h[:]}})
	log := refLog(o[h], o[refs])
	tail := uint64(8192 + len(log))
	for _, tc := range []struct {
		name  string
		alter func([]byte)
	}{
		{"checksum", func(b []byte) { b[104] ^= 255 }}, {"reserved", func(b []byte) { b[136] = 1 }},
		{"flags", func(b []byte) { b[64] = 4 }}, {"reserved-word", func(b []byte) { b[12] = 1 }}, {"version", func(b []byte) { b[8] = 0 }}, {"magic", func(b []byte) { b[0] = 0 }},
		{"parity", func(b []byte) { little.PutUint64(b[16:], 3) }}, {"overflow", func(b []byte) { little.PutUint64(b[56:], math.MaxUint64) }}, {"unaligned", func(b []byte) { little.PutUint64(b[56:], 8193) }}, {"short", func(b []byte) { little.PutUint64(b[56:], 4096) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := dst.New(1)
			b := refSuper(2, refs, tail)
			tc.alter(b)
			if tc.name != "checksum" {
				sum := blake3.Sum256(b[:104])
				copy(b[104:], sum[:])
			}
			image := append(refSuper(1, Hash32{}, 8192), b...)
			image = append(image, log...)
			fs.Restore("test", image)
			db := openTest(t, fs)
			if db.current.Load().store.Generation != 1 || len(fs.Image("test")) != 8192 {
				t.Fatal("fallback tail")
			}
			db.Close()
			image[0] = 0
			fs.Restore("test", image)
			_, err := Open("test", &Options{FS: fs})
			wantErr(t, err, ErrCorrupt)
			if !bytes.Equal(fs.Image("test"), image) {
				t.Fatal("double corruption changed file")
			}
		})
	}
}

func TestCorruptSelectedGeneration(t *testing.T) {
	o := oracle{}
	leaf := o.tree([]Entry{{[]byte("k"), []byte("v")}})
	blob := o.save(chunk.EncodeBlob(blobValue))
	missing := Hash32{128}
	parent := func(count uint64, k string, child Hash32, level byte) Hash32 {
		return o.save(chunk.EncodeTree(level, []chunk.Item{{Key: []byte(k), Hash: child, Count: count}}))
	}
	overlapLeaf := o.tree([]Entry{{[]byte("a"), nil}, {[]byte("z"), nil}})
	overlap := o.save(chunk.EncodeTree(1, []chunk.Item{{Key: []byte("k"), Hash: leaf, Count: 1}, {Key: []byte("z"), Hash: overlapLeaf, Count: 2}}))
	for _, root := range []Hash32{missing, blob, parent(2, "k", leaf, 1), parent(1, "q", leaf, 1), parent(1, "k", leaf, 2), parent(1, "k", blob, 1), overlap, o.save(chunk.EncodeTree(0, []chunk.Item{{Key: nil, Hash: missing}})), o.save(chunk.EncodeTree(0, []chunk.Item{{Key: nil, Hash: leaf}}))} {
		h := o.commit(root, Hash32{}, 1)
		refs := o.tree([]Entry{{[]byte("main"), h[:]}})
		assertCorruptGraph(t, o, refs)
	}
	badCommit := o.commit(leaf, missing, 2)
	assertCorruptGraph(t, o, o.tree([]Entry{{[]byte("main"), badCommit[:]}}))
	for _, row := range []Entry{{[]byte("main"), missing[:]}, {[]byte("main"), leaf[:]}, {[]byte("main"), nil}, {nil, leaf[:]}, {[]byte{255}, leaf[:]}} {
		assertCorruptGraph(t, o, o.tree([]Entry{row}))
	}
	for _, p := range [][]byte{make([]byte, 8), append(refLog(o[leaf])[:len(refLog(o[leaf]))-1], 1)} {
		image := append(refSuper(1, Hash32{}, 8192), refSuper(2, Hash32{}, uint64(8192+len(p)))...)
		image = append(image, p...)
		fs := dst.New(7)
		fs.Restore("test", image)
		_, err := Open("test", &Options{FS: fs})
		wantErr(t, err, ErrCorrupt)
	}
}

func assertCorruptGraph(t *testing.T, o oracle, refs Hash32) {
	t.Helper()
	var log []byte
	for _, p := range o {
		log = append(log, refLog(p)...)
	}
	image := append(refSuper(1, Hash32{}, 8192), refSuper(2, refs, uint64(8192+len(log)))...)
	image = append(image, log...)
	image = append(image, 77)
	fs := dst.New(1)
	fs.Restore("test", image)
	_, err := Open("test", &Options{FS: fs})
	wantErr(t, err, ErrCorrupt)
	if !bytes.Equal(image, fs.Image("test")) {
		t.Fatal("truncated corrupt selected log")
	}
}

func TestOverflowAndDeduplication(t *testing.T) {
	fs := dst.New(1)
	fs.Restore("test", append(refSuper(math.MaxUint64, Hash32{}, 8192), make([]byte, 4096)...))
	db := openTest(t, fs)
	writes := fs.Writes
	_, err := db.Update("main", nil)
	wantErr(t, err, ErrGenerationOverflow)
	if writes != fs.Writes {
		t.Fatal("wrote on overflow")
	}
	stage := storage.Stage{Base: db.current.Load().store}
	p := chunk.EncodeBlob(blobValue)
	h, err := stage.Put(p)
	if err != nil {
		t.Fatal(err)
	}
	again, err := stage.Put(bytes.Clone(p))
	if err != nil || h != again {
		t.Fatal(again, err)
	}
	if ok, _ := stage.Has(h); !ok {
		t.Fatal("staged hash missing")
	}
	data, err := stage.Get(h)
	if err != nil || !bytes.Equal(data, p) {
		t.Fatal(err)
	}
}

type shortWrite struct{ File }

func (f shortWrite) WriteAt(p []byte, off int64) (int, error) {
	return f.File.WriteAt(p[:len(p)-1], off)
}

func TestPrepublicationIOFailures(t *testing.T) {
	for _, point := range []string{"short-log", "after-log", "before-sync", "before-map", "mid-super"} {
		t.Run(point, func(t *testing.T) {
			fs := dst.New(1)
			db := openTest(t, fs)
			failure := io.ErrUnexpectedEOF
			if point == "short-log" {
				db.file = shortWrite{db.file}
				failure = io.ErrShortWrite
			} else {
				fs.Hook = func(p string) error {
					if p == point {
						return failure
					}
					return nil
				}
			}
			h, err := db.Update("main", func(tx WriteTx) error { return tx.Put(nil, nil) })
			wantErr(t, err, failure)
			if point == "mid-super" {
				wantErr(t, err, ErrCommitUnknown)
				if h == (Hash32{}) {
					t.Fatal("candidate missing")
				}
			} else if h != (Hash32{}) || errors.Is(err, ErrCommitUnknown) {
				t.Fatal(h, err)
			}
			_, err = db.Head("main")
			wantErr(t, err, ErrNeedsRecovery)
			db.Close()
			fs.Hook = nil
			fs.Crash(dst.Drop)
			db = openTest(t, fs)
			head, err := db.Head("main")
			if err != nil || head != (Hash32{}) {
				t.Fatal(head, err)
			}
		})
	}
}

type preflightFS struct {
	storage.OSFS
	fault        string
	recoverCalls int
}
type preflightFile struct {
	File
	fault string
}

func (fs *preflightFS) OpenOwned(path string) (File, error) {
	f, err := fs.OSFS.OpenOwned(path)
	if err != nil {
		return nil, err
	}
	return preflightFile{f, fs.fault}, nil
}
func (fs *preflightFS) RecoverCompact(f File) error {
	fs.recoverCalls++
	return fs.OSFS.RecoverCompact(f.(preflightFile).File)
}
func (f preflightFile) Size() (int64, error) {
	if f.fault == "size" {
		return 0, io.ErrClosedPipe
	}
	return f.File.Size()
}
func (f preflightFile) ReadAt(p []byte, off int64) (int, error) {
	if f.fault == "read" {
		return 0, io.ErrClosedPipe
	}
	return f.File.ReadAt(p, off)
}

func TestOpenPreflightPreservesWorkspace(t *testing.T) {
	check := func(t *testing.T, data []byte, fault string, want error) {
		dir := t.TempDir()
		path := filepath.Join(dir, "db")
		data = append(data, []byte("uncommitted tail")...)
		requireOK(t, os.WriteFile(path, data, 0600))
		fs := &preflightFS{fault: fault}
		f, err := fs.OSFS.OpenOwned(path)
		requireOK(t, err)
		work, err := fs.BeginCompact(f)
		requireOK(t, err)
		requireOK(t, storage.WriteAt(work.Candidate(), []byte("candidate data"), 0))
		requireOK(t, work.Candidate().Close())
		requireOK(t, f.Close())
		snapshot := func() map[string][]byte {
			files := map[string][]byte{}
			requireOK(t, filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
				if err != nil {
					return err
				}
				if info.IsDir() {
					files[p] = nil
					return nil
				}
				files[p], err = os.ReadFile(p)
				return err
			}))
			return files
		}
		before := snapshot()
		_, err = Open(path, &Options{FS: fs})
		wantErr(t, err, want)
		after := snapshot()
		if len(before) != 5 || len(after) != len(before) || fs.recoverCalls != 0 {
			t.Fatal("workspace or recovery", len(before), len(after), fs.recoverCalls)
		}
		for p, b := range before {
			if a, ok := after[p]; !ok || !bytes.Equal(a, b) {
				t.Fatal("changed", p)
			}
		}
		f, err = fs.OSFS.OpenOwned(path)
		requireOK(t, err)
		requireOK(t, f.Close())
	}
	for _, version := range []byte{2, 3} {
		for slot := range 2 {
			for _, validChecksum := range []bool{false, true} {
				t.Run(fmt.Sprintf("v%d/slot%d/checksum%t", version, slot, validChecksum), func(t *testing.T) {
					image := append(refSuper(1, Hash32{}, 8192), refSuper(2, Hash32{}, 8192)...)
					block := image[slot*4096:][:4096]
					block[8] = version
					if validChecksum {
						sum := blake3.Sum256(block[:104])
						copy(block[104:], sum[:])
					}
					check(t, image, "", ErrCorrupt)
				})
			}
		}
	}
	t.Run("old-72-byte-header", func(t *testing.T) {
		var image []byte
		for _, n := range []uint64{1, 2} {
			b := refSuper(n, Hash32{}, 8192)
			clear(b[72:])
			sum := blake3.Sum256(b[:72])
			copy(b[72:], sum[:])
			image = append(image, b...)
		}
		check(t, image, "", ErrCorrupt)
	})
	for _, fault := range []string{"size", "read"} {
		t.Run(fault, func(t *testing.T) {
			check(t, append(refSuper(1, Hash32{}, 8192), make([]byte, 4096)...), fault, io.ErrClosedPipe)
		})
	}
}

func TestInvalidTableRootRecovery(t *testing.T) {
	v := chunk.EncodeCommitRoots(Hash32{}, Hash32{1}, Hash32{}, 0, nil)
	log := refLog(v)
	for _, mode := range []Durability{DurabilityFull, DurabilityNormal} {
		for _, older := range []bool{false, true} {
			before := refSuper(1, Hash32{}, 8192)
			if !older {
				clear(before)
			}
			data := append(before, refSuper(2, Hash32{}, uint64(8192+len(log)))...)
			data = append(data, log...)
			fs := dst.New(1)
			fs.Restore("db", data)
			db, err := Open("db", &Options{FS: fs, Durability: mode})
			if mode == DurabilityNormal && older {
				requireOK(t, err)
				if db.current.Load().store.Generation != 1 || len(fs.Image("db")) != 8192 {
					t.Fatal("fallback")
				}
				requireOK(t, db.Close())
			} else {
				wantErr(t, err, ErrCorrupt)
				if !slices.Equal(data, fs.Image("db")) {
					t.Fatal("changed corrupt file")
				}
			}
		}
	}
}
