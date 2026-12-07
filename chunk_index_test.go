package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

func indexedDB(t testing.TB, path string, opts Options) *DB {
	t.Helper()
	db, err := Open(path, &opts)
	requireOK(t, err)
	return db
}

func TestChunkIndexModesAndNormalRollback(t *testing.T) {
	fs := dst.New(1)
	for _, opts := range []Options{{VerifyMode: 2}, {VerifyMode: VerifyLazy, Durability: DurabilityNormal}} {
		opts.FS = fs
		_, err := Open("never-created", &opts)
		wantErr(t, err, ErrInvalidVerifyMode)
	}
	if len(fs.Names()) != 0 {
		t.Fatal(fs.Names())
	}
	opts := Options{FS: fs, Durability: DurabilityNormal, PersistChunkIndex: true}
	db := indexedDB(t, "db", opts)
	old := mustPut(t, db, "main", "durable", nil)
	requireOK(t, db.SyncToDisk(t.Context()))
	tail := db.current.Load().store.Tail
	mustPut(t, db, "main", "latest", nil)
	if db.current.Load().store.Generation == db.durableGen {
		t.Fatal("expected unsynced generation")
	}
	requireOK(t, db.WriteChunkIndex(t.Context()))
	if db.current.Load().store.Generation != db.durableGen {
		t.Fatal("published before sync")
	}
	requireOK(t, db.Close())
	raw := fs.Image("db")
	raw[tail] ^= 1
	fs.Restore("db", raw)
	db = indexedDB(t, "db", opts)
	if h, err := db.Head("main"); err != nil || h != old || !db.current.Load().store.FullyVerified() || db.current.Load().store.IndexedGeneration() {
		t.Fatal(h, err)
	}
	requireOK(t, db.Close())
	db = indexedDB(t, "db", Options{FS: fs, VerifyMode: VerifyLazy})
	if db.current.Load().store.FullyVerified() {
		t.Fatal("rollback index not published")
	}
	requireOK(t, db.Verify(t.Context()))
	requireOK(t, db.Close())
	_, err := Open("never-opened", &Options{FS: struct{ FS }{}, PersistChunkIndex: true})
	wantErr(t, err, ErrChunkIndexUnsupported)
	custom := indexedDB(t, "custom", Options{FS: struct{ FS }{fs}, VerifyMode: VerifyLazy})
	if !custom.current.Load().store.FullyVerified() {
		t.Fatal("custom FS fallback")
	}
	wantErr(t, custom.WriteChunkIndex(t.Context()), ErrChunkIndexUnsupported)
	requireOK(t, custom.Close())
}

func removeIndexEntry(t *testing.T, p []byte, h Hash32) {
	t.Helper()
	le := binary.LittleEndian
	if le.Uint32(p[12:]) != 0 {
		t.Fatal("expected single bucket")
	}
	pos := -1
	for off := 328; off < len(p); off += 44 {
		if Hash32(p[off:off+32]) == h {
			pos = off
			break
		}
	}
	if pos < 0 {
		t.Fatal("entry missing")
	}
	p = slices.Delete(p, pos, pos+44)
	n := le.Uint64(p[104:]) - 1
	le.PutUint64(p[104:], n)
	le.PutUint32(p[324:], uint32(n))
	table := blake3.Sum256(p[320:])
	copy(p[120:], table[:])
	header := blake3.Sum256(p[:288])
	copy(p[288:], header[:])
}

func TestChunkIndexObservationFallback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source.db")
	db := indexedDB(t, path, Options{})
	mustPut(t, db, "main", "first", nil)
	val := bytes.Repeat([]byte("verify this payload"), 200)
	mustPut(t, db, "main", "blob", val)
	requireOK(t, db.WriteChunkIndex(t.Context()))
	requireOK(t, db.Close())
	index, err := os.ReadFile(path + ".cidx")
	requireOK(t, err)
	body, err := os.ReadFile(path)
	requireOK(t, err)
	for _, mode := range []string{"valid", "flipped", "truncated", "missing", "symlink", "stale", "management"} {
		t.Run(mode, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "db")
			requireOK(t, os.WriteFile(p, body, 0600))
			idx := bytes.Clone(index)
			switch mode {
			case "flipped":
				idx[len(idx)-1] ^= 1
			case "truncated":
				idx = idx[:319]
			case "symlink":
				requireOK(t, os.Symlink(path+".cidx", p+".cidx"))
			case "stale":
				next := indexedDB(t, p, Options{})
				mustPut(t, next, "main", "delta", nil)
				requireOK(t, next.Close())
			case "management":
				headRaw, err := storage.Observe(t.Context(), p)
				requireOK(t, err)
				head := headRaw.Names["main"]
				headRaw.Close()
				removeIndexEntry(t, idx, head)
				idx = idx[:len(idx)-44]
			}
			if mode != "missing" && mode != "symlink" {
				requireOK(t, os.WriteFile(p+".cidx", idx, 0600))
			}
			ro, err := OpenReadOnlyWithOptions(t.Context(), p, ReadOnlyOptions{VerifyMode: VerifyLazy})
			requireOK(t, err)
			if ro.db.current.Load().store.FullyVerified() != (mode != "valid") {
				t.Fatal("incorrect recovery path")
			}
			requireOK(t, ro.Verify(t.Context()))
			requireOK(t, ro.Close())
		})
	}
	i := bytes.Index(body, val)
	if i < storage.DataStart {
		t.Fatal("missing fixture blob")
	}
	body[i] ^= 1
	requireOK(t, os.WriteFile(path, body, 0600))
	ro, err := OpenReadOnlyWithOptions(t.Context(), path, ReadOnlyOptions{VerifyMode: VerifyLazy})
	requireOK(t, err)
	wantErr(t, ro.View("main", func(s Snapshot) error { _, _, err := s.Get([]byte("blob")); return err }), ErrCorrupt)
	wantErr(t, ro.Verify(t.Context()), ErrCorrupt)
	requireOK(t, ro.Close())
	_, err = OpenReadOnly(path)
	wantErr(t, err, ErrCorrupt)
	_, err = Open(path, nil)
	wantErr(t, err, ErrCorrupt)
}

type proofRemote struct {
	confirmingRemote
	valid bool
}

func (r *proofRemote) CompareAndSwapRef(ctx context.Context, branch string, u RefUpdate) (RefState, error) {
	cur, err := r.GetRef(ctx, branch)
	if err != nil && !errors.Is(err, ErrBranchNotFound) {
		return RefState{}, err
	}
	p, ok := protocol.MatchVerifiedCAS(ctx, &r.store, r.ID(), branch, cur, u)
	r.valid = ok && len(p.VerifyOnly) == 0
	return r.Remote.CompareAndSwapRef(ctx, branch, u)
}

func TestLazySyncBeforeAnyUpload(t *testing.T) {
	for _, direction := range []string{"push", "sync"} {
		for _, broken := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/corrupt_%t", direction, broken), func(t *testing.T) {
				fs := dst.New(2)
				db := indexedDB(t, "db", Options{FS: fs, PersistChunkIndex: true})
				mustPut(t, db, "main", "first", nil)
				val := bytes.Repeat([]byte("payload"), 777)
				mustPut(t, db, "main", "payload", val)
				requireOK(t, db.Close())
				if broken {
					p := fs.Image("db")
					pos := bytes.Index(p, val)
					if pos < 8192 {
						t.Fatal(pos)
					}
					p[pos] ^= 1
					fs.Restore("db", p)
				}
				db = indexedDB(t, "db", Options{FS: fs, VerifyMode: VerifyLazy})
				defer db.Close()
				if db.current.Load().store.FullyVerified() {
					t.Fatal("expected lazy path")
				}
				dest := dst.NewRemote()
				r := &proofRemote{confirmingRemote: confirmingRemote{Remote: dest}}
				send := db.Push
				if direction == "sync" {
					send = db.Sync
				}
				_, err := send(t.Context(), r, "main", SyncOptions{})
				if broken {
					wantErr(t, err, ErrCorrupt)
					if len(dest.Puts) != 0 || len(dest.Refs) != 0 || r.valid {
						t.Fatal(dest.Puts, dest.Refs, r.valid)
					}
				} else {
					requireOK(t, err)
					if !r.valid || len(dest.Gets) != 0 || len(dest.Puts) == 0 {
						t.Fatal(r.valid, dest.Gets, dest.Puts)
					}
				}
			})
		}
	}
}

func TestChunkIndexLazyPartialAndHistoryPull(t *testing.T) {
	ctx := t.Context()
	r := dst.NewRemote()
	fs := dst.New(7)
	src := indexedDB(t, "src", Options{FS: fs})
	defer src.Close()
	old := mustPut(t, src, "main", "a", nil)
	val := bytes.Repeat([]byte{'v'}, 4097)
	tip := mustPut(t, src, "main", "blob", val)
	_, err := src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	partial := indexedDB(t, "partial", Options{FS: fs, PersistChunkIndex: true})
	_, err = partial.Pull(ctx, r, "main", SyncOptions{Mode: SyncPartial})
	requireOK(t, err)
	requireOK(t, partial.Close())
	partial = indexedDB(t, "partial", Options{FS: fs, VerifyMode: VerifyLazy, Remote: r})
	defer partial.Close()
	if s := partial.current.Load().store; s.FullyVerified() || s.Flags&1 == 0 {
		t.Fatal("expected partial lazy open")
	}
	requireOK(t, partial.WriteChunkIndex(ctx))
	requireOK(t, partial.View("main", func(s Snapshot) error {
		v, ok, err := s.Get([]byte("blob"))
		if !ok || !bytes.Equal(v, val) {
			t.Fatal(ok, err)
		}
		return err
	}))
	requireOK(t, partial.Verify(ctx))
	_, err = src.ExportSnapshot(ctx, "cut", SnapshotExportOptions{Policy: RetentionPolicy{KeepLastCommits: 1}, WriteChunkIndex: true})
	requireOK(t, err)
	cut := indexedDB(t, "cut", Options{FS: fs, VerifyMode: VerifyLazy})
	defer cut.Close()
	if cut.current.Load().store.FullyVerified() {
		t.Fatal("expected lazy cut")
	}
	mustPut(t, src, "main", "new", nil)
	_, err = src.Push(ctx, r, "main", SyncOptions{})
	requireOK(t, err)
	_, err = cut.Pull(ctx, r, "main", SyncOptions{PreserveHistoryBoundaries: true})
	requireOK(t, err)
	if !cut.current.Load().store.Meta.Cut(chunk.Edge{Owner: tip, Role: chunk.ParentRole}, old) {
		t.Fatal("lost cut")
	}
	requireOK(t, cut.Verify(ctx))
}

func TestChunkIndexSnapshotPublication(t *testing.T) {
	for _, point := range []string{"cidx-file-mid-super", "cidx-file-before-sync", "snapshot-before-rename", "cidx-before-rename", "cidx-before-directory-sync"} {
		for _, cancelled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancel_%t", point, cancelled), func(t *testing.T) {
				fs := dst.New(3)
				db := indexedDB(t, "src", Options{FS: fs})
				defer db.Close()
				mustPut(t, db, "main", "old", nil)
				opts := SnapshotExportOptions{WriteChunkIndex: true}
				_, err := db.ExportSnapshot(t.Context(), "out", opts)
				requireOK(t, err)
				old, oldIndex := fs.Image("out"), fs.Image("out.cidx")
				tip := mustPut(t, db, "main", "new", nil)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cause := io.ErrClosedPipe
				fs.Hook = func(p string) error {
					if p == point {
						if cancelled {
							cancel()
							return context.Canceled
						}
						return cause
					}
					return nil
				}
				stats, err := db.ExportSnapshot(ctx, "out", opts)
				fs.Hook = nil
				if cancelled {
					cause = context.Canceled
				}
				if !errors.Is(err, cause) {
					t.Fatal(stats, err)
				}
				published := strings.HasPrefix(point, "cidx-before")
				if errors.Is(err, ErrChunkIndexPublish) != published || (stats.AfterBytes != 0) != published || bytes.Equal(old, fs.Image("out")) == published || errors.Is(err, ErrCompactUnknown) {
					t.Fatal(stats, err)
				}
				if !published && !bytes.Equal(oldIndex, fs.Image("out.cidx")) {
					t.Fatal("changed old index")
				}
				for _, name := range fs.Names() {
					if strings.HasPrefix(name, ".aether-") {
						t.Fatal("temporary file", name)
					}
				}
				if published {
					db2 := indexedDB(t, "out", Options{FS: fs})
					if h, _ := db2.Head("main"); h != tip || stats.AfterBytes != int64(db2.current.Load().store.Tail) {
						t.Fatal(stats, h)
					}
					requireOK(t, db2.WriteChunkIndex(t.Context()))
					requireOK(t, db2.Close())
					db2 = indexedDB(t, "out", Options{FS: fs, VerifyMode: VerifyLazy})
					if db2.current.Load().store.FullyVerified() {
						t.Fatal("index regeneration")
					}
					requireOK(t, db2.Close())
				}
			})
		}
	}
}

func TestChunkIndexCrash(t *testing.T) {
	for _, point := range []string{"cidx-file-mid-super", "cidx-file-before-sync", "cidx-before-rename", "cidx-before-directory-sync", "cidx-after-directory-sync"} {
		for _, mode := range []dst.Mode{dst.Drop, dst.Torn, dst.Reordered, dst.Full} {
			t.Run(fmt.Sprintf("%s/%d", point, mode), func(t *testing.T) {
				fs := dst.New(5)
				db := indexedDB(t, "db", Options{FS: fs})
				mustPut(t, db, "main", "old", nil)
				requireOK(t, db.WriteChunkIndex(t.Context()))
				h := mustPut(t, db, "main", "new", nil)
				fs.Hook = func(p string) error {
					if p == point {
						return dst.ErrInjectedCrash
					}
					return nil
				}
				if !stopped(func() { _ = db.WriteChunkIndex(t.Context()) }) {
					t.Fatal("checkpoint missed")
				}
				fs.Crash(mode)
				fs.Hook = nil
				recovered := indexedDB(t, "db", Options{FS: fs, VerifyMode: VerifyLazy})
				if got, _ := recovered.Head("main"); got != h {
					t.Fatal(got, h)
				}
				requireOK(t, recovered.Verify(t.Context()))
				requireOK(t, recovered.Close())
			})
		}
	}
}

func TestChunkIndexConcurrentPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	opts := Options{PersistChunkIndex: true}
	db := indexedDB(t, path, opts)
	head := mustPut(t, db, "main", "keep", []byte("pinned"))
	requireOK(t, db.Close())
	done := make(chan error, 32)
	opts.VerifyMode = VerifyLazy
	opts.AutoCompact = AutoCompactOptions{Enabled: true, MinFileSize: 1, GrowthFactor: 1.01, Cooldown: time.Hour, OnComplete: func(_ CompactStats, err error) { done <- err }}
	db = indexedDB(t, path, opts)
	pin, err := db.SnapshotAt(head)
	requireOK(t, err)
	var wg sync.WaitGroup
	for _, run := range []func() error{
		func() error {
			for range 6 {
				if err := db.WriteChunkIndex(t.Context()); err != nil {
					return err
				}
			}
			return nil
		},
		func() error {
			for range 5 {
				if _, err := db.Compact(t.Context(), RetentionPolicy{}); err != nil {
					return err
				}
			}
			return nil
		},
		func() error {
			for range 10 {
				if err := db.Verify(t.Context()); err != nil {
					return err
				}
			}
			return nil
		},
		func() error {
			for range 150 {
				if v, ok, e := pin.Get([]byte("keep")); e != nil || !ok || string(v) != "pinned" {
					return fmt.Errorf("pinned read %v %v", ok, e)
				}
			}
			return nil
		},
	} {
		wg.Go(func() {
			if e := run(); e != nil {
				t.Error(e)
			}
		})
	}
	for i := range 10 {
		mustPut(t, db, "main", fmt.Sprint(i), make([]byte, 4097))
	}
	wg.Wait()
	requireOK(t, db.Close())
	v, ok, e := pin.Get([]byte("keep"))
	if e != nil || !ok || string(v) != "pinned" {
		t.Fatal(v, ok, e)
	}
	requireOK(t, pin.Close())
}

func TestChunkIndexAutoCompact(t *testing.T) {
	fs := dst.New(4)
	done := make(chan error, 1)
	db := indexedDB(t, "db", Options{FS: fs, PersistChunkIndex: true, AutoCompact: AutoCompactOptions{Enabled: true, MinFileSize: 1, GrowthFactor: 1.01, OnComplete: func(_ CompactStats, e error) { done <- e }}})
	mustPut(t, db, "main", "key", make([]byte, 5000))
	requireOK(t, await(t, done))
	if !db.current.Load().store.IndexedGeneration() || !slices.Contains(fs.Names(), "db.cidx") {
		t.Fatal("auto index")
	}
	requireOK(t, db.Close())
}

func TestChunkIndexRetryAndCancel(t *testing.T) {
	for _, cancelBuild := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel_%t", cancelBuild), func(t *testing.T) {
			fs := dst.New(9)
			db := indexedDB(t, "db", Options{FS: fs})
			h := mustPut(t, db, "main", "pin", nil)
			requireOK(t, db.WriteChunkIndex(t.Context()))
			old := fs.Image("db.cidx")
			pinned, e := db.SnapshotAt(h)
			requireOK(t, e)
			entered, resume := make(chan struct{}), make(chan struct{})
			var once sync.Once
			fs.Hook = func(point string) error {
				if point == "cidx-file-before-sync" {
					once.Do(func() { close(entered); <-resume })
				}
				return nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- db.WriteChunkIndex(ctx) }()
			await(t, entered)
			waitCtx, stop := context.WithCancel(t.Context())
			wait := make(chan error, 1)
			go func() { _, err := db.Compact(waitCtx, RetentionPolicy{}); wait <- err }()
			stop()
			wantErr(t, await(t, wait), context.Canceled)
			mustPut(t, db, "main", "new", nil)
			if cancelBuild {
				cancel()
			}
			close(resume)
			err := await(t, result)
			fs.Hook = nil
			if cancelBuild {
				wantErr(t, err, context.Canceled)
				if !bytes.Equal(old, fs.Image("db.cidx")) {
					t.Fatal("cancelled publication")
				}
			} else {
				requireOK(t, err)
				if !db.current.Load().store.IndexedGeneration() || bytes.Equal(old, fs.Image("db.cidx")) {
					t.Fatal("stale index published")
				}
			}
			if _, ok, err := pinned.Get([]byte("pin")); !ok || err != nil {
				t.Fatal(ok, err)
			}
			requireOK(t, db.Close())
			requireOK(t, pinned.Close())
			if fs.Maps != fs.Unmaps {
				t.Fatal(fs.Maps, fs.Unmaps)
			}
		})
	}
}

func TestChunkIndexProtectedPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	opts := Options{PersistChunkIndex: true}
	db := indexedDB(t, path, opts)
	mustPut(t, db, "main", "key", nil)
	unknown := []byte("personal file")
	requireOK(t, os.WriteFile(path+".cidx", unknown, 0600))
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if stats.AfterBytes == 0 || db.current.Load().store.IndexedGeneration() {
		t.Fatal("compact fallback", stats)
	}
	if err = db.Close(); !errors.Is(err, os.ErrInvalid) {
		t.Fatal("close", err)
	}
	if raw, err := os.ReadFile(path + ".cidx"); err != nil || !bytes.Equal(raw, unknown) {
		t.Fatal(raw, err)
	}
	db = indexedDB(t, path, Options{})
	defer db.Close()
	out := filepath.Join(filepath.Dir(path), "out")
	requireOK(t, os.WriteFile(out, []byte("previous"), 0600))
	requireOK(t, os.WriteFile(out+".cidx", unknown, 0600))
	_, err = db.ExportSnapshot(t.Context(), out, SnapshotExportOptions{WriteChunkIndex: true})
	wantErr(t, err, os.ErrInvalid)
	if raw, err := os.ReadFile(out); err != nil || string(raw) != "previous" {
		t.Fatal("changed old output", err)
	}
	requireOK(t, os.Remove(out+".cidx"))
	requireOK(t, os.Symlink(out+".cidx", out+".lock"))
	_, err = db.ExportSnapshot(t.Context(), out, SnapshotExportOptions{WriteChunkIndex: true})
	wantErr(t, err, os.ErrInvalid)
	if _, err = os.Lstat(out + ".cidx"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("dangling protected target created", err)
	}
}

func TestChunkIndexOrdinaryUpdateCost(t *testing.T) {
	measure := func(persist bool) float64 {
		fs := dst.New(4)
		opts := Options{FS: fs, Clock: &dst.Clock{Time: 1}, PersistChunkIndex: persist}
		db := indexedDB(t, "db", opts)
		mustPut(t, db, "main", "initial", nil)
		requireOK(t, db.WriteChunkIndex(t.Context()))
		writes := 0
		fs.Hook = func(p string) error {
			if strings.HasPrefix(p, "cidx-") {
				writes++
			}
			return nil
		}
		k := []byte("key")
		put := func(tx WriteTx) error { return tx.Put(k, k) }
		allocs := testing.AllocsPerRun(32, func() {
			_, err := db.Update("main", put)
			if err != nil {
				panic(err)
			}
		})
		fs.Hook = nil
		if writes != 0 {
			t.Fatal("index I/O during updates", writes)
		}
		requireOK(t, db.Close())
		return allocs
	}
	base, indexed := measure(false), measure(true)
	if indexed != base {
		t.Fatal("update allocations", base, indexed)
	}
}
