package aether

import (
	"bytes"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestLinearUploadCost(t *testing.T) {
	type cost struct {
		lookups            int
		bytes, allocations int64
	}
	measure := func(length int) cost {
		db := openNamed(t, dst.New(1), "linear")
		for i := range length {
			mustPut(t, db, "main", "key", []byte{byte(i >> 8), byte(i)})
		}
		dest := dst.NewRemote()
		remote := &confirmingRemote{Remote: dest}
		res, err := db.Push(t.Context(), remote, "main", SyncOptions{})
		requireOK(t, err)
		res.LocalHead = mustPut(t, db, "main", "key", []byte("next"))
		run := syncRun{db: db, r: remote, branch: "main", opts: SyncOptions{Concurrency: 1}}
		g := db.current.Load()
		v, err := g.store.Lookup(res.LocalHead)
		requireOK(t, err)
		root := v.Root()
		ctx := t.Context()
		upload := func() {
			p, err := run.upload(ctx, g, res)
			if err != nil || p == nil {
				t.Fatalf("upload: proof=%v err=%v", p, err)
			}
			delete(dest.Chunks, root)
			delete(dest.Chunks, res.LocalHead)
		}
		var result cost
		g.store.OnBorrow = func(Hash32) error { result.lookups++; return nil }
		upload()
		g.store.OnBorrow = nil
		b := testing.Benchmark(func(b *testing.B) {
			for b.Loop() {
				upload()
			}
		})
		result.bytes, result.allocations = b.AllocedBytesPerOp(), b.AllocsPerOp()
		t.Logf("%d commits + 1: %d lookups, %d bytes, %d allocations per upload", length, result.lookups, result.bytes, result.allocations)
		return result
	}
	short, long := measure(8), measure(256)
	if long.lookups > short.lookups+1 || long.allocations > short.allocations+2 || long.bytes > short.bytes+short.bytes/8+64 {
		t.Fatal(short, long)
	}
}

func TestDelayedPushBoundaries(t *testing.T) {
	for _, mode := range []string{"cut", "partial", "lazy", "lazy-corrupt"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			dest := dst.NewRemote()
			r := &proofRemote{confirmingRemote: confirmingRemote{Remote: dest}}
			src := openNamed(t, dst.New(1), "src")
			before := mustPut(t, src, "main", "old", nil)
			c0 := mustPut(t, src, "main", "shared", bytes.Repeat([]byte("shared"), 450))
			_, err := src.Push(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			fs := dst.New(2)
			db := openNamed(t, fs, "local")
			opts := SyncOptions{}
			if mode == "partial" {
				opts.Mode = SyncPartial
			}
			_, err = db.Pull(ctx, r, "main", opts)
			requireOK(t, err)
			if mode == "cut" {
				_, err = db.Compact(ctx, RetentionPolicy{KeepLastCommits: 1})
				requireOK(t, err)
			}
			payload := bytes.Repeat([]byte("local payload"), 240)
			tip := mustPut(t, db, "main", "local", payload)
			if mode == "partial" && db.current.Load().store.Flags&1 == 0 {
				t.Fatal("fixture lost partial boundary")
			}
			var ck Hash32
			for i := range 14 {
				ck = mustPut(t, src, "main", "remote", []byte{byte(i)})
			}
			_, err = src.Push(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			if mode == "lazy" || mode == "lazy-corrupt" {
				requireOK(t, db.WriteChunkIndex(ctx))
				requireOK(t, db.Close())
				if mode == "lazy-corrupt" {
					raw := fs.Image("local")
					start := bytes.Index(raw, payload)
					if start < 0 {
						t.Fatal("fixture payload missing")
					}
					raw[start] ^= 1
					fs.Restore("local", raw)
				}
				db = indexedDB(t, "local", Options{FS: fs, VerifyMode: VerifyLazy})
				defer db.Close()
				if db.current.Load().store.FullyVerified() {
					t.Fatal("expected lazy open")
				}
			}
			clear(dest.Puts)
			r.valid = false
			res, err := db.Push(ctx, r, "main", SyncOptions{})
			if mode == "lazy-corrupt" {
				wantErr(t, err, ErrCorrupt)
				if len(dest.Puts) != 0 || r.valid || *dest.Refs["main"].Commit != ck {
					t.Fatal("published from corrupt store", dest.Puts)
				}
				return
			}
			requireOK(t, err)
			if res.Remote.Commit == nil || res.LocalHead != *res.Remote.Commit || res.LocalHead == tip || res.LocalHead == ck {
				t.Fatal(res)
			}
			if mode == "cut" && !db.current.Load().store.Meta.Cut(chunk.Edge{Owner: c0, Role: chunk.ParentRole}, before) {
				t.Fatal("crossed cut below common ancestor")
			}
			if mode == "lazy" && !r.valid {
				t.Fatal("healthy lazy writer lost verified CAS")
			}
			reader := openNamed(t, dst.New(3), "verify")
			_, err = reader.Pull(ctx, r, "main", SyncOptions{})
			requireOK(t, err)
			requireOK(t, reader.Verify(ctx))
		})
	}
}

func TestUploadCutToKnownParentDisablesProof(t *testing.T) {
	db := openNamed(t, dst.New(1), "cut")
	r := &confirmingRemote{Remote: dst.NewRemote()}
	mustPut(t, db, "main", "old", nil)
	res, err := db.Push(t.Context(), r, "main", SyncOptions{})
	requireOK(t, err)
	res.LocalHead = mustPut(t, db, "main", "new", nil)
	_, err = db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	run := syncRun{db: db, r: r, branch: "main"}
	p, err := run.upload(t.Context(), db.current.Load(), res)
	requireOK(t, err)
	if p != nil {
		t.Fatal("issued proof across cut to expected commit")
	}
}
