package aether

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func openTest(t *testing.T, fs FS) *DB {
	t.Helper()
	db, err := Open("test", &Options{FS: fs, Clock: &dst.Clock{Time: 123}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func checkView(t *testing.T, db *DB, name string, n int, row func(int) Entry) {
	t.Helper()
	err := db.View(name, func(s Snapshot) error {
		count, err := s.Count()
		if err != nil || count != uint64(n) {
			return fmt.Errorf("count %d, want %d: %v", count, n, err)
		}
		pos := 0
		err = s.Scan(nil, nil, func(e Entry) bool {
			if pos >= n || !sameRow(e, row(pos)) {
				t.Fatalf("view %s row %d: %x", name, pos, e.Key)
			}
			pos++
			return true
		})
		if err == nil && pos != n {
			return fmt.Errorf("rows %d, want %d", pos, n)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestInitialMainAndTransactions(t *testing.T) {
	fs := dst.New(7)
	db := openTest(t, fs)
	names, err := db.Branches()
	if err != nil || !slices.Equal(names, []string{"main"}) {
		t.Fatal(names, err)
	}
	head, err := db.Head("main")
	if err != nil || head != (Hash32{}) {
		t.Fatal(head, err)
	}
	checkView(t, db, "main", 0, nil)
	_, err = db.Head("absent")
	wantErr(t, err, ErrBranchNotFound)
	wantErr(t, db.View("absent", nil), ErrBranchNotFound)
	_, err = db.Update("absent", nil)
	wantErr(t, err, ErrBranchNotFound)
	_, err = db.SnapshotAt(Hash32{})
	wantErr(t, err, ErrCommitNotFound)
	wantErr(t, db.BranchAt("b", Hash32{}), ErrCommitNotFound)
	wantErr(t, db.Branch("b", "main"), ErrNoCommit)
	wantErr(t, db.Branch("main", "main"), ErrBranchExists)
	for _, name := range []string{"", string([]byte{255}), string(make([]byte, 256))} {
		_, err = db.Head(name)
		wantErr(t, err, ErrInvalidBranchName)
	}
	start := fs.Writes
	aborted := errors.New("callback")
	var expired WriteTx
	_, err = db.Update("main", func(tx WriteTx) error { expired = tx; return aborted })
	wantErr(t, err, aborted)
	wantErr(t, expired.Delete(nil), ErrClosed)
	func() {
		defer func() {
			if recover() != aborted {
				t.Fatal("panic not propagated")
			}
		}()
		db.Update("main", func(tx WriteTx) error { tx.Put(nil, nil); panic(aborted) })
	}()
	if fs.Writes != start {
		t.Fatal("aborted transaction wrote to disk")
	}
	empty, err := db.Update("main", func(tx WriteTx) error { return nil })
	if empty == (Hash32{}) || err != nil {
		t.Fatal(empty, err)
	}
	h, err := db.Update("main", func(tx WriteTx) error {
		if tx.BaseCommitHash() != empty {
			t.Fatal("base")
		}
		k, v := []byte("key"), []byte("val")
		for _, e := range []error{tx.Put(nil, nil), tx.Put(k, v), tx.Delete(k), tx.Delete(k), tx.Put(k, v), tx.Delete([]byte("absent"))} {
			if e != nil {
				return e
			}
		}
		k[0] = 'x'
		v[0] = 'x'
		val, ok, err := tx.Get([]byte("key"))
		if err != nil || !ok || string(val) != "val" {
			t.Fatal("read own writes", val, ok, err)
		}
		count, err := tx.Count()
		if err != nil || count != 2 {
			t.Fatal(count, err)
		}
		n := 0
		err = tx.Scan(nil, nil, func(e Entry) bool { wantErr(t, tx.Put(nil, nil), ErrTxMutateDuringScan); n++; return true })
		if n != 2 {
			t.Fatal(n)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Branch("copy", "main"); err != nil {
		t.Fatal(err)
	}
	wantErr(t, db.Branch("copy", "main"), ErrBranchExists)
	if err = db.BranchAt("old", empty); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Update("copy", func(tx WriteTx) error { return tx.Delete(nil) }); err != nil {
		t.Fatal(err)
	}
	checkView(t, db, "main", 2, func(i int) Entry { return []Entry{{nil, nil}, {[]byte("key"), []byte("val")}}[i] })
	s, err := db.SnapshotAt(h)
	if err != nil {
		t.Fatal(err)
	}
	if s.CommitHash() != h {
		t.Fatal("commit hash")
	}
	g := db.current.Load()
	stage := storage.Stage{Base: g.store}
	owned, err := stage.Get(h)
	if err != nil {
		t.Fatal(err)
	}
	_, err = stage.Get(Hash32{})
	wantErr(t, err, ErrChunkNotFound)
	clone := bytes.Clone(owned)
	owned[0]++
	again, _ := stage.Get(h)
	if !bytes.Equal(again, clone) {
		t.Fatal("Get did not copy")
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = db.Head("main")
	wantErr(t, err, ErrClosed)
	_, err = Open("test", &Options{FS: fs})
	wantErr(t, err, ErrAlreadyOpen)
	if n, err := s.Count(); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	s.Close()
	s.Close()
	_, err = s.Count()
	wantErr(t, err, ErrClosed)
	_, _, err = s.Get(nil)
	wantErr(t, err, ErrClosed)
	wantErr(t, s.Scan(nil, nil, nil), ErrClosed)
	db = openTest(t, fs)
	names, err = db.Branches()
	if err != nil || !slices.Equal(names, []string{"copy", "main", "old"}) {
		t.Fatal(names, err)
	}
	if !bytes.Equal(again, clone) {
		t.Fatal("copied bytes after reopen")
	}
	db.Close()
	if fs.Maps != fs.Unmaps {
		t.Fatal(fs.Maps, fs.Unmaps)
	}
}

func TestLengthsAndReopen(t *testing.T) {
	fs := dst.New(12)
	db := openTest(t, fs)
	big := bytes.Repeat([]byte{42}, MaxBlobBytes)
	maxKey := bytes.Repeat([]byte{0xee}, MaxKeyBytes)
	badKey := make([]byte, MaxKeyBytes+1)
	_, err := db.Update("main", func(tx WriteTx) error {
		for i, n := range []int{0, 2048, 2049, MaxBlobBytes} {
			if err := tx.Put([]byte{byte(i)}, big[:n]); err != nil {
				return err
			}
		}
		wantErr(t, tx.Put(badKey, nil), ErrKeyTooLarge)
		wantErr(t, tx.Delete(badKey), ErrKeyTooLarge)
		wantErr(t, tx.Put(nil, make([]byte, MaxBlobBytes+1)), ErrValueTooLarge)
		return tx.Put(maxKey, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	db = openTest(t, fs)
	err = db.View("main", func(s Snapshot) error {
		for i, n := range []int{0, 2048, 2049, MaxBlobBytes} {
			v, ok, err := s.Get([]byte{byte(i)})
			if err != nil || !ok || !bytes.Equal(v, big[:n]) {
				t.Fatal(i, len(v), err)
			}
		}
		if _, ok, err := s.Get(badKey); ok || err != nil {
			t.Fatal(ok, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestOwnershipDuringAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, link := range []struct {
		name string
		make func(string, string) error
	}{{"hard", os.Link}, {"sym", os.Symlink}} {
		if err = link.make(path, filepath.Join(dir, link.name)); err != nil {
			t.Skip(err)
		}
	}
	t.Chdir(dir)
	f := &pauseFile{File: db.file, paused: make(chan struct{}), resume: make(chan struct{})}
	db.file = f
	done := make(chan error, 1)
	go func() {
		_, err := db.Update("main", func(tx WriteTx) error { return tx.Put(nil, []byte("v")) })
		done <- err
	}()
	<-f.paused
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{path, "./file", "hard", "sym"} {
		_, err := Open(alias, nil)
		wantErr(t, err, ErrAlreadyOpen)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("contender changed file", err)
	}
	close(f.resume)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

type pauseFile struct {
	File
	paused, resume chan struct{}
}

func (f *pauseFile) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	if off >= 8192 {
		close(f.paused)
		<-f.resume
	}
	return n, err
}

func TestGenerationReaders(t *testing.T) {
	for _, virtual := range []bool{true, false} {
		t.Run(fmt.Sprint(virtual), func(t *testing.T) {
			var db *DB
			var err error
			if virtual {
				db = openTest(t, dst.New(2))
			} else {
				db, err = Open(filepath.Join(t.TempDir(), "db"), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
			}
			stale := db.current.Load()
			h, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("key"), blobValue) })
			if err != nil {
				t.Fatal(err)
			}
			if db.retain(stale) {
				t.Fatal("resurrected generation")
			}
			s, err := db.SnapshotAt(h)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			data, ok, err := s.Get([]byte("key"))
			if !ok || err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					for range 400 {
						v, ok, err := s.Get([]byte("key"))
						if err != nil || !ok || !bytes.Equal(v, blobValue) || !bytes.Equal(data, blobValue) {
							t.Error("borrow changed")
							return
						}
						if _, err := db.Head("main"); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			for i := 0; i < 16; i++ {
				_, err = db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("key"), bytes.Repeat([]byte{byte(i)}, 21000)) })
				if err != nil {
					t.Fatal(err)
				}
			}
			wg.Wait()
			db.Close()
			if !bytes.Equal(data, blobValue) {
				t.Fatal("lost borrowed bytes")
			}
		})
	}
}

func TestBranchReadsOnlyRefs(t *testing.T) {
	db := openTest(t, dst.New(13))
	h, err := db.Update("main", func(tx WriteTx) error {
		for i := 0; i < 10000; i++ {
			if err := tx.Put(numberKey(i), benchValue(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	g := db.current.Load()
	root, _ := g.root(h)
	data := reachableData(t, g.store, root)
	reads := 0
	g.store.OnBorrow = func(h Hash32) error {
		reads++
		if _, bad := data[h]; bad {
			t.Fatal("branch read data", h)
		}
		return nil
	}
	if err = db.Branch("copy", "main"); err != nil || reads == 0 {
		t.Fatal(reads, err)
	}
}

func TestPublicSentinels(t *testing.T) {
	list := []error{ErrAlreadyOpen, ErrCorrupt, ErrClosed, ErrCommitNotFound, ErrNoCommit, ErrBranchNotFound, ErrBranchExists, ErrCommitUnknown, ErrNeedsRecovery, ErrKeyTooLarge, ErrValueTooLarge, ErrInvalidBranchName, ErrMaxTreeDepth, ErrGenerationOverflow, ErrTxMutateDuringScan, ErrChunkNotFound}
	for i, e := range list {
		if !errors.Is(fmt.Errorf("wrapped: %w", e), e) || slices.Contains(list[:i], e) {
			t.Fatal("sentinel", reflect.TypeOf(e))
		}
	}
}
