package aether

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestNormalDurabilitySlotsAndRecovery(t *testing.T) {
	fs := dst.New(1)
	opts := Options{FS: fs, FormatVersion: 2, Durability: DurabilityNormal}
	db, err := Open("db", &opts)
	requireOK(t, err)
	durable := mustPut(t, db, "main", "stable", []byte("value"))
	requireOK(t, db.SyncToDisk(t.Context()))
	gen := db.durableGen
	tail := db.current.Load().store.Tail
	image := fs.Image("db")
	off := int((gen+1)&1) * storage.BlockSize
	slot := image[off : off+storage.BlockSize]
	syncs := 0
	fs.Hook = func(p string) error {
		if p == "before-sync" {
			syncs++
		}
		return nil
	}
	var latest Hash32
	for i := range 4 {
		latest = mustPut(t, db, "main", fmt.Sprint(i), nil)
		if db.current.Load().store.Generation != gen+1+2*uint64(i) {
			t.Fatal("generation", i)
		}
		held := make([]byte, len(slot))
		_, err = db.file.ReadAt(held, int64(off))
		requireOK(t, err)
		if !bytes.Equal(held, slot) {
			t.Fatal("durable slot overwritten")
		}
	}
	if syncs != 0 {
		t.Fatal(syncs)
	}
	size, err := db.file.Size()
	requireOK(t, err)
	volatile := make([]byte, size)
	_, err = db.file.ReadAt(volatile, 0)
	requireOK(t, err)
	fs.Crash(dst.Full)
	for _, mode := range []Durability{DurabilityFull, DurabilityNormal} {
		for _, fault := range []string{"none", "header", "data", "both"} {
			tc := fmt.Sprint(mode, "/", fault)
			t.Run(tc, func(t *testing.T) {
				raw := bytes.Clone(volatile)
				switch fault {
				case "header":
					raw[storage.BlockSize-off+104] ^= 1
				case "data":
					raw[tail] ^= 1
				case "both":
					raw[storage.DataStart] ^= 1
				}
				fs.Restore("db", raw)
				opts.Durability = mode
				d, e := Open("db", &opts)
				if fault == "both" || fault == "data" && mode == DurabilityFull {
					wantErr(t, e, ErrCorrupt)
					if !bytes.Equal(fs.Image("db"), raw) {
						t.Fatal("modified corrupt database")
					}
					return
				}
				requireOK(t, e)
				want := durable
				if fault == "none" {
					want = latest
				}
				h, e := d.Head("main")
				if e != nil || h != want {
					t.Fatal(h, e)
				}
				requireOK(t, d.Close())
				if fault != "none" && uint64(len(fs.Image("db"))) != tail {
					t.Fatal("tail not recovered")
				}
			})
		}
	}
}

func TestInterruptedNormalHeader(t *testing.T) {
	for _, mode := range []Durability{DurabilityFull, DurabilityNormal} {
		fs := dst.New(4)
		db, err := Open("db", &Options{FS: fs, Durability: DurabilityNormal})
		requireOK(t, err)
		h := mustPut(t, db, "main", "stable", nil)
		requireOK(t, db.SyncToDisk(t.Context()))
		mustPut(t, db, "main", "unstable", nil)
		fs.Hook = func(p string) error {
			if p == "mid-super" {
				return dst.ErrInjectedCrash
			}
			return nil
		}
		if !stopped(func() { _, _ = db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("torn"), nil) }) }) {
			t.Fatal("missed interruption")
		}
		fs.Crash(dst.Full)
		fs.Hook = nil
		db, err = Open("db", &Options{FS: fs, Durability: mode})
		requireOK(t, err)
		got, err := db.Head("main")
		if got != h || err != nil {
			t.Fatal(got, err)
		}
		requireOK(t, db.Close())
	}
}

func TestDurabilityBoundaries(t *testing.T) {
	for _, op := range []string{"sync", "close", "compact", "upgrade", "upgrade-existing", "flush", "push", "pull"} {
		t.Run(op, func(t *testing.T) {
			fs := dst.New(2)
			opts := Options{FS: fs, FormatVersion: 2, Durability: DurabilityNormal}
			if op == "upgrade" {
				opts.FormatVersion = 1
			}
			db, err := Open("db", &opts)
			requireOK(t, err)
			h := mustPut(t, db, "main", "data", nil)
			switch op {
			case "sync":
				err = db.SyncToDisk(t.Context())
			case "close":
				err = db.Close()
			case "compact":
				_, err = db.Compact(t.Context(), RetentionPolicy{})
			case "upgrade", "upgrade-existing":
				err = db.UpgradeFormat(t.Context())
			case "flush":
				err = db.FlushCache(t.Context())
			case "push":
				r := dst.NewRemote()
				r.Before = func(point string) error {
					if point == "cas" {
						copyFS := dst.New(3)
						copyFS.Restore("copy", fs.Image("db"))
						d, e := Open("copy", &Options{FS: copyFS})
						requireOK(t, e)
						defer d.Close()
						if len(d.current.Load().store.Meta.Heads()) != 1 {
							t.Fatal("CAS attempted before durable intent")
						}
					}
					return nil
				}
				_, err = db.Push(t.Context(), r, "main", SyncOptions{})
			case "pull":
				r := dst.NewRemote()
				_, err = db.Push(t.Context(), r, "main", SyncOptions{})
				requireOK(t, err)
				source := openV2(t, dst.New(1), "source")
				_, err = source.Pull(t.Context(), r, "main", SyncOptions{})
				requireOK(t, err)
				h = mustPut(t, source, "main", "remote", nil)
				_, err = source.Push(t.Context(), r, "main", SyncOptions{})
				requireOK(t, err)
				mustPut(t, db, "main", "local", nil)
				result, e := db.Pull(t.Context(), r, "main", SyncOptions{})
				err = e
				h = result.LocalHead
			}
			requireOK(t, err)
			if op != "close" && db.durableGen != db.current.Load().store.Generation {
				t.Fatal("unpromoted boundary", db.durableGen)
			}
			fs.Crash(dst.Drop)
			d, e := Open("db", &opts)
			requireOK(t, e)
			got, e := d.Head("main")
			if e != nil || got != h {
				t.Fatal(got, e)
			}
			requireOK(t, d.Close())
		})
	}
}

func TestDurabilityErrors(t *testing.T) {
	fs := dst.New(1)
	for _, tc := range []struct {
		o   Options
		err error
	}{{Options{Durability: 3}, ErrInvalidDurability}, {Options{MaxBatchDelay: -1}, ErrInvalidBatchOptions}, {Options{MaxBatchSize: -1}, ErrInvalidBatchOptions}} {
		tc.o.FS = fs
		_, err := Open("db", &tc.o)
		wantErr(t, err, tc.err)
	}
	db, err := Open("db", &Options{FS: fs, Durability: DurabilityNormal})
	requireOK(t, err)
	defer db.Close()
	mustPut(t, db, "main", "data", nil)
	before := fs.Writes
	g := db.current.Load()
	saved := g.store.Generation
	g.store.Generation = math.MaxUint64 - 1
	_, err = db.Update("main", func(WriteTx) error { return nil })
	wantErr(t, err, ErrGenerationOverflow)
	if fs.Writes != before {
		t.Fatal("overflow wrote data")
	}
	g.store.Generation = saved
	fs.Hook = func(p string) error {
		if p == "before-sync" {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	err = db.SyncToDisk(t.Context())
	if !errors.Is(err, ErrCommitUnknown) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	_, err = db.Head("main")
	wantErr(t, err, ErrNeedsRecovery)
}
