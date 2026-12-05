package aether

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
)

func TestRawDiffContext(t *testing.T) {
	db := openTest(t, dst.New(27))
	base, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("base"), nil) })
	requireOK(t, err)
	requireOK(t, db.Branch("base", "main"))
	tip, err := db.Update("main", func(tx WriteTx) error {
		for _, key := range []string{"a", "b"} {
			if err := tx.Put([]byte(key), []byte(key)); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(t, err)
	for _, rows := range []func(context.Context) iter.Seq2[DiffEntry, error]{
		func(ctx context.Context) iter.Seq2[DiffEntry, error] { return db.DiffCommitsContext(ctx, base, tip) },
		func(ctx context.Context) iter.Seq2[DiffEntry, error] {
			return db.DiffBranchesContext(ctx, "base", "main")
		},
	} {
		var keys []string
		for row, e := range rows(t.Context()) {
			requireOK(t, e)
			if row.Op != DiffAdd || !bytes.Equal(row.Key, row.NewVal) {
				t.Fatal(row)
			}
			keys = append(keys, string(row.Key))
		}
		if !slices.Equal(keys, []string{"a", "b"}) {
			t.Fatal(keys)
		}
		g := db.current.Load()
		refs := g.refs.Load()
		verifyDiffContext(t, rows)
		if refs != g.refs.Load() {
			t.Fatal("diff retained a reader")
		}
	}
}

func TestRawDiffContextPartialPreflightAndCancel(t *testing.T) {
	f := newCacheFixture(t)
	parent := f.object(t, chunk.EncodeCommit(Hash32{}, 1, nil), false)
	root := f.object(t, chunk.EncodeTree(0, []chunk.Item{{Key: []byte("k"), Val: []byte("v")}}), false)
	tip := f.object(t, chunk.EncodeCommit(root, 2, []Hash32{parent}), true)
	local := f.object(t, chunk.EncodeCommit(Hash32{}, 3, nil), true)
	f.install(t, tip, local)
	for _, pair := range [][2]Hash32{{parent, root}, {root, parent}} {
		oneDiffError(t, f.db.DiffCommitsContext(t.Context(), pair[0], pair[1]), ErrCommitNotFound)
	}
	if len(f.remote.Gets) != 0 {
		t.Fatal("invalid endpoints caused remote reads", f.remote.Gets)
	}
	for _, rows := range []func(context.Context) iter.Seq2[DiffEntry, error]{
		func(ctx context.Context) iter.Seq2[DiffEntry, error] {
			return f.db.DiffCommitsContext(ctx, parent, tip)
		},
		func(ctx context.Context) iter.Seq2[DiffEntry, error] {
			return f.db.DiffBranchesContext(ctx, "branch0", "main")
		},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		f.remote.Before = func(op string) error {
			if op == "get" {
				cancel()
				return ErrRemoteUnavailable
			}
			return nil
		}
		oneDiffError(t, rows(ctx), context.Canceled)
		cancel()
	}
}

func TestDiffStoredRowsAndLifetimes(t *testing.T) {
	db := openTest(t, dst.New(27))
	for e, err := range db.DiffBranches("main", "main") {
		t.Fatal(e, err)
	}
	missing := db.DiffBranches("main", "topic")
	for _, err := range missing {
		wantErr(t, err, ErrBranchNotFound)
	}
	first := map[string][]byte{"": {}, "blob": blobValue, "inline": bytes.Repeat([]byte{'a'}, 2048), "either": blobValue}
	for i := range 1300 {
		first[fmt.Sprintf("k%04d", i)] = bytes.Repeat([]byte{byte(i)}, 100)
	}
	write := func(kv map[string][]byte, from map[string][]byte, branch string) Hash32 {
		h, err := db.Update(branch, func(tx WriteTx) error {
			for k := range from {
				if _, ok := kv[k]; !ok {
					if err := tx.Delete([]byte(k)); err != nil {
						return err
					}
				}
			}
			for k, v := range kv {
				if err := tx.Put([]byte(k), v); err != nil {
					return err
				}
			}
			return nil
		})
		requireOK(t, err)
		return h
	}
	a := write(first, nil, "main")
	requireOK(t, db.Branch("topic", "main"))
	for e, err := range missing {
		t.Fatal("iterator failed to resolve new heads", e, err)
	}
	second := maps.Clone(first)
	delete(second, "")
	for i := 12; i < 1120; i++ {
		if i%3 != 0 {
			delete(second, fmt.Sprintf("k%04d", i))
		}
	}
	second["inline"] = blobValue
	second["blob"] = bytes.Repeat([]byte{3}, 2049)
	h := blake3.Sum256(chunk.EncodeBlob(blobValue))
	second["either"] = h[:]
	second["zz"] = []byte{}
	second["k0025a"] = []byte("insert")
	b := write(second, first, "topic")
	store := db.current.Load().store
	blobIDs := map[Hash32]bool{}
	for _, kv := range []map[string][]byte{first, second} {
		for _, v := range kv {
			if len(v) > 2048 {
				blobIDs[blake3.Sum256(chunk.EncodeBlob(v))] = true
			}
		}
	}
	store.OnBorrow = func(h Hash32) error {
		if blobIDs[h] {
			t.Fatal("diff read blob payload")
		}
		return nil
	}
	check := func(old, next map[string][]byte, from, to Hash32) {
		keys := maps.Clone(old)
		maps.Copy(keys, next)
		var want []string
		for _, k := range slices.Sorted(maps.Keys(keys)) {
			x, xok := old[k]
			y, yok := next[k]
			if xok != yok || !bytes.Equal(x, y) {
				want = append(want, k)
			}
		}
		i := 0
		for e, err := range db.DiffCommits(from, to) {
			requireOK(t, err)
			k := string(e.Key)
			if i >= len(want) || k != want[i] {
				t.Fatal("key", i, k)
			}
			x, xok := old[k]
			y, yok := next[k]
			op := DiffModify
			if !xok {
				op = DiffAdd
			} else if !yok {
				op = DiffDelete
			}
			if e.Op != op || e.OldIsBlob != (len(x) > 2048) || e.NewIsBlob != (len(y) > 2048) {
				t.Fatal("representation", k)
			}
			stored := func(v []byte) []byte {
				if len(v) > 2048 {
					h := blake3.Sum256(chunk.EncodeBlob(v))
					return h[:]
				}
				return v
			}
			if !bytes.Equal(e.OldVal, stored(x)) || !bytes.Equal(e.NewVal, stored(y)) {
				t.Fatal("value", k)
			}
			i++
		}
		if i != len(want) {
			t.Fatal(i, len(want))
		}
	}
	check(first, second, a, b)
	check(second, first, b, a)
	store.OnBorrow = nil
	gen := db.current.Load()
	before := gen.refs.Load()
	seq := db.DiffBranches("main", "topic")
	if gen.refs.Load() != before {
		t.Fatal("unstarted iterator pinned")
	}
	for range seq {
		break
	}
	func() {
		defer func() {
			if recover() != "stop" {
				t.Fatal("missing panic")
			}
		}()
		for range seq {
			panic("stop")
		}
	}()
	sentinel := errors.New("read failure")
	firstRow := false
	errorsSeen := 0
	for _, err := range seq {
		if err != nil {
			wantErr(t, err, sentinel)
			errorsSeen++
			continue
		}
		firstRow = true
		store.OnBorrow = func(Hash32) error { return sentinel }
	}
	store.OnBorrow = nil
	if !firstRow || errorsSeen != 1 || gen.refs.Load() != before {
		t.Fatal(firstRow, errorsSeen, gen.refs.Load())
	}
	for _, id := range []Hash32{{}, {0xee}, h, store.Refs} {
		n := 0
		for _, err := range db.DiffCommits(a, id) {
			wantErr(t, err, ErrCommitNotFound)
			n++
		}
		if n != 1 {
			t.Fatal(n)
		}
	}
	requireOK(t, db.DeleteBranch("topic"))
	seen := 0
	for _, err := range seq {
		wantErr(t, err, ErrBranchNotFound)
		seen++
	}
	if seen != 1 {
		t.Fatal(seen)
	}
}

func BenchmarkDiffCommits(b *testing.B) {
	db, err := Open("fixture", &Options{FS: dst.New(1)})
	requireOK(b, err)
	defer db.Close()
	key := make([]byte, 4)
	zero, one := []byte{0}, []byte{1}
	update := func(lo, hi int, v []byte) Hash32 {
		h, err := db.Update("main", func(tx WriteTx) error {
			for i := lo; i < hi; i++ {
				binary.BigEndian.PutUint32(key, uint32(i))
				if err := tx.Put(key, v); err != nil {
					return err
				}
			}
			return nil
		})
		requireOK(b, err)
		return h
	}
	a := update(0, 1000000, zero)
	c := update(500000, 500100, one)
	b.ReportAllocs()
	for b.Loop() {
		i := uint32(500000)
		for e, err := range db.DiffCommits(a, c) {
			if err != nil || e.Op != DiffModify || binary.BigEndian.Uint32(e.Key) != i || !bytes.Equal(e.OldVal, zero) || !bytes.Equal(e.NewVal, one) {
				b.Fatal(i, err)
			}
			i++
		}
		if i != 500100 {
			b.Fatal(i)
		}
	}
}
