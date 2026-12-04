package aether

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/merge"
	"github.com/mayahiro/aether-go/internal/storage"
)

func cutParent(t *testing.T, d *DB, h Hash32, slot int) {
	t.Helper()
	g := d.current.Load()
	raw, err := g.store.Borrow(h)
	requireOK(t, err)
	edit := storage.EditMeta(g.store.Meta)
	p := raw.Parent(slot)
	edit.Set(storage.HistoryKey(h, uint16(slot)), string(p[:]))
	stage := &storage.Stage{Base: g.store, Meta: edit}
	requireOK(t, d.persist(g, stage, g.store.Refs, g.names))
}

func TestMergeAboveHistoryBoundary(t *testing.T) {
	ctx := t.Context()
	d := openNamed(t, dst.New(1), "db")
	mustPut(t, d, "main", "old", nil)
	cut := mustPut(t, d, "main", "cut", nil)
	base := mustPut(t, d, "main", "base", nil)
	cutParent(t, d, cut, 0)
	_, err := d.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	requireOK(t, d.BranchAt("side", base))
	left := mustPut(t, d, "main", "left", nil)
	right := mustPut(t, d, "side", "right", nil)
	h, err := d.Merge("main", "side")
	requireOK(t, err)
	p, err := d.current.Load().store.Borrow(h)
	requireOK(t, err)
	if p.Parent(0) != left || p.Parent(1) != right {
		t.Fatal("merge parents")
	}
	requireOK(t, d.View("main", func(s Snapshot) error {
		for _, k := range []string{"left", "right"} {
			if _, ok, e := s.Get([]byte(k)); e != nil || !ok {
				t.Fatal(k, e)
			}
		}
		return nil
	}))
}

func TestBoundaryAndAlternativeParents(t *testing.T) {
	ctx := t.Context()
	d := openNamed(t, dst.New(2), "db")
	g := d.current.Load()
	stage := &storage.Stage{Base: g.store}
	commit := func(time int64, parents ...Hash32) Hash32 {
		h, err := stage.Put(chunk.EncodeCommit(Hash32{}, time, parents))
		requireOK(t, err)
		return h
	}
	root := commit(-1)
	x := commit(100, root)
	hidden := commit(1, x)
	c := commit(2, hidden)
	left := commit(3, c, x)
	right := commit(4, x, c)
	top := commit(5, left, right)
	requireOK(t, d.publish(g, stage, "main", top))
	store := d.current.Load().store
	b, err := merge.Base(store, left, right)
	requireOK(t, err)
	if b != c {
		t.Fatal("complete base", b)
	}
	cutParent(t, d, x, 0)
	b, err = merge.Base(d.current.Load().store, left, right)
	requireOK(t, err)
	if b != c {
		t.Fatal("base above shared cut", b)
	}
	cutParent(t, d, c, 0)
	_, err = d.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	store = d.current.Load().store
	_, err = store.Lookup(hidden)
	wantErr(t, err, ErrChunkNotFound)
	_, err = merge.Base(store, left, right)
	wantErr(t, err, ErrHistoryBoundary)
	cutParent(t, d, left, 0)
	store = d.current.Load().store
	r := dst.NewRemote()
	run := syncRun{db: d, r: r}
	for _, test := range []struct {
		name  string
		want  Hash32
		found bool
		err   error
	}{
		{"second-parent", x, true, nil}, {"same-tip", left, true, nil}, {"cut-only", c, false, ErrHistoryBoundary},
	} {
		t.Run(test.name, func(t *testing.T) {
			ok, e := graph.Ancestor(store, test.want, left)
			if ok != test.found || !errors.Is(e, test.err) {
				t.Fatal("local ancestry", ok, e)
			}
			ok, e = run.ancestor(ctx, newReceived(store), test.want, left)
			if ok != test.found || !errors.Is(e, test.err) {
				t.Fatal("sync ancestry", ok, e)
			}
		})
	}
}

func TestPendingCASObservedUnderAnotherVersion(t *testing.T) {
	for _, name := range []string{"same-tip", "independent-tip"} {
		t.Run(name, func(t *testing.T) {
			same := name == "same-tip"
			ctx := t.Context()
			fs := dst.New(9)
			d := openNamed(t, fs, "db")
			candidate := mustPut(t, d, "main", "candidate", nil)
			r := dst.NewRemote()
			r.AfterCAS = func() error {
				r.Before = func(string) error { return ErrRemoteUnavailable }
				return errors.New("response lost")
			}
			_, err := d.Push(ctx, r, "main", SyncOptions{MaxRetries: 1})
			var pending *SyncOutcomeUnknownError
			if !errors.As(err, &pending) {
				t.Fatal(err)
			}
			requireOK(t, d.Close())
			r.Before = nil
			r.AfterCAS = nil
			tip := candidate
			if !same {
				other := openNamed(t, dst.New(8), "other")
				tip = mustPut(t, other, "main", "independent", nil)
				requireOK(t, other.BranchAt("other", tip))
				_, err = other.Push(ctx, r, "other", SyncOptions{})
				requireOK(t, err)
			}
			cur, err := r.GetRef(ctx, "main")
			requireOK(t, err)
			observed, err := r.CompareAndSwapRef(ctx, "main", RefUpdate{NextCommit: &tip, ExpectedETag: cur.ETag, Version: "abcdabcdabcdabcdabcdabcdabcdabcd"})
			requireOK(t, err)
			d, err = Open("db", &Options{FS: fs})
			requireOK(t, err)
			defer d.Close()
			res, err := d.Sync(ctx, r, "main", SyncOptions{MaxRetries: 1})
			_, held := d.current.Load().store.Meta.Get(storage.BranchKey(5, r.ID(), "main"))
			if same {
				requireOK(t, err)
				if held || res.LocalHead != candidate || res.Remote.Version != observed.Version || res.Remote.ETag != observed.ETag {
					t.Fatal("reconciliation", res, held)
				}
			} else if !errors.As(err, &pending) || !held {
				t.Fatal("unconfirmed candidate released", err, held)
			}
		})
	}
}

func TestBranchAtValidatesUnpublishedHeads(t *testing.T) {
	fs := dst.New(15)
	db := openNamed(t, fs, "db")
	base := mustPut(t, db, "main", "base", nil)
	requireOK(t, db.Branch("side", "main"))
	deleted := mustPut(t, db, "side", "side", nil)
	cutParent(t, db, deleted, 0)
	requireOK(t, db.DeleteBranch("side"))
	g := db.current.Load()
	g.store.OnBorrow = func(h Hash32) error {
		if h == base {
			return io.ErrClosedPipe
		}
		return nil
	}
	requireOK(t, db.BranchAt("restored", deleted))
	g.store.OnBorrow = nil
	head, err := db.Head("restored")
	requireOK(t, err)
	if head != deleted {
		t.Fatal(head)
	}
	g = db.current.Load()
	stage := &storage.Stage{Base: g.store}
	missing := Hash32{99}
	bad, err := stage.Put(chunk.EncodeCommit(missing, 42, nil))
	requireOK(t, err)
	requireOK(t, db.persist(g, stage, g.store.Refs, g.names))
	g = db.current.Load()
	before := fs.Image("db")
	for i, fault := range []error{nil, io.ErrClosedPipe, &MissingChunksError{Hashes: []Hash32{missing}}} {
		g.store.OnBorrow = func(h Hash32) error {
			if h == missing {
				return fault
			}
			return nil
		}
		err = db.BranchAt(fmt.Sprintf("invalid%d", i), bad)
		want := ErrCorrupt
		if fault == io.ErrClosedPipe {
			want = fault
		}
		wantErr(t, err, want)
		if db.current.Load() != g || !bytes.Equal(before, fs.Image("db")) {
			t.Fatal("published invalid branch")
		}
	}
	g.store.OnBorrow = nil
}
