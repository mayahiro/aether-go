package storage

import (
	"bytes"
	"path/filepath"
	"testing"
	"unsafe"

	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestMarkTablesAndCopyWorkingSet(t *testing.T) {
	fs := OSFS{}
	dir := t.TempDir()
	f, err := fs.OpenOwned(filepath.Join(dir, "source"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, _, err := Recover(f)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Release() }()
	var parents []Hash
	var block [BlockSize]byte
	for i := range 12 {
		stage := Stage{Base: s}
		put := func(v chunk.View) Hash {
			h, err := stage.Put(v)
			if err != nil {
				t.Fatal(err)
			}
			return h
		}
		blob := put(chunk.EncodeBlob(bytes.Repeat([]byte{byte(i)}, 2050)))
		tree := put(chunk.EncodeTree(0, []chunk.Item{{Key: []byte("k"), Hash: blob}}))
		h := put(chunk.EncodeCommit(tree, int64(i), parents))
		parents = []Hash{h}
		refs := put(chunk.EncodeTree(0, []chunk.Item{{Key: []byte("main"), Val: h[:]}}))
		newStore, err := stage.Persist(f, refs, &block)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Release(); err != nil {
			t.Fatal(err)
		}
		s = newStore
	}
	p, err := Mark(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.tables) < 2 || len(p.order) != 37 || p.live != 37 {
		t.Fatal(len(p.tables), p.live)
	}
	dataBytes, refBytes := 0, 0
	for _, m := range p.tables {
		expected := (len(m.table.slots) + 63) / 64
		if len(m.refs) != expected || len(m.data) != expected {
			t.Fatal("mark size")
		}
		dataBytes += 8 * len(m.data)
		refBytes += 8 * len(m.refs)
	}
	f2, err := fs.OpenOwned(filepath.Join(dir, "candidate"))
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	c := Copier{File: f2}
	next, _, live, err := c.Prepare(p)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Release()
	if live != 37 || next.index.top.used != 37 {
		t.Fatal(live)
	}
	t.Logf("tables=%d data marks=%d B refs marks=%d B parent stack=%d B tree depth=%d copy order=%d B candidate index=%d B verified index=%d B", len(p.tables), dataBytes, refBytes, 32*p.parentCapacity, p.treeDepth, 32*cap(c.order), uintptr(len(c.written.slots))*unsafe.Sizeof(slot{}), uintptr(len(next.index.top.slots))*unsafe.Sizeof(slot{}))
}
