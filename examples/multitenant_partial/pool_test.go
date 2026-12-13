package multitenantpartial

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/gcsremote"
	"github.com/mayahiro/aether-go/internal/dst"
)

func pool(t *testing.T, root string, n int, f RemoteForPrefix) *Pool {
	t.Helper()
	p, err := NewPool(root, n, f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	return p
}

func TestIsolationPartialAndLRU(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	remotes := map[string]*dst.Remote{}
	p := pool(t, root, 2, func(prefix string) (a.Remote, error) {
		if !strings.HasPrefix(prefix, "tenants/") {
			t.Fatal(prefix)
		}
		if remotes[prefix] == nil {
			remotes[prefix] = dst.NewRemote()
		}
		return remotes[prefix], nil
	})
	for _, id := range []string{"a/b", "..", "A", "aa\n", "", strings.Repeat("a", 64), "a%2Fb", "../outside"} {
		if err := p.Put(ctx, id, nil, nil); err == nil {
			t.Fatal(id)
		}
	}
	if len(remotes) != 0 {
		t.Fatal("invalid tenant reached remote")
	}
	for _, id := range []string{"first", "second"} {
		if err := p.Put(ctx, id, []byte("k"), []byte(id)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := p.Get(ctx, "first", []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := p.Put(ctx, "third", []byte("k"), []byte("third")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "second")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("LRU", err)
	}
	for range 2 {
		for _, id := range []string{"second", "first", "third"} {
			v, ok, err := p.Get(ctx, id, []byte("k"))
			if err != nil || !ok || string(v) != id {
				t.Fatal(id, v, ok, err)
			}
		}
	}
	clients := GCSRemotes(gcsremote.Config{Endpoint: "https://gcs.test", Bucket: "b", Prefix: "/base/", RemoteID: a.Hash32{42}})
	first, err := clients("tenants/first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := clients("tenants/second")
	if err != nil || first.ID() == second.ID() {
		t.Fatal("tenant store identities", err)
	}
}

func TestRestartRejectsDifferentRemote(t *testing.T) {
	for _, mode := range []string{"confirmed", "pending", "missing-marker"} {
		t.Run(mode, func(t *testing.T) {
			ctx, root := t.Context(), t.TempDir()
			first, second := dst.NewRemote(), dst.NewRemote()
			second.Identity = a.Hash32{2}
			factory := func(string) (a.Remote, error) { return first, nil }
			p := pool(t, root, 1, factory)
			if mode == "pending" {
				first.Before = func(op string) error {
					if op == "cas" {
						return io.ErrUnexpectedEOF
					}
					return nil
				}
			}
			err := p.Put(ctx, "a", []byte("k"), []byte("private"))
			if mode == "pending" && !errors.Is(err, a.ErrSyncOutcomeUnknown) || mode != "pending" && err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(root, "a", "data.aether")
			marker := filepath.Join(root, "a", "remote.id")
			if st, err := os.Stat(marker); err != nil || st.Mode().Perm() != 0600 {
				t.Fatal(st, err)
			}
			if mode == "missing-marker" {
				if err := os.Remove(marker); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			second.Before = func(op string) error {
				t.Errorf("unexpected remote operation %s", op)
				return io.ErrUnexpectedEOF
			}
			p = pool(t, root, 1, func(prefix string) (a.Remote, error) {
				if prefix == "tenants/a" {
					return second, nil
				}
				return dst.NewRemote(), nil
			})
			if _, _, err := p.Get(ctx, "a", []byte("k")); !errors.Is(err, a.ErrRemoteMismatch) {
				t.Fatal(err)
			}
			for _, id := range []string{"b", "c"} {
				if err := p.Reconcile(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) || len(second.Refs)+len(second.Chunks) != 0 {
				t.Fatal("cache changed or published", err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "missing-marker" {
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("legacy cache was rebound", err)
				}
				return
			}
			first.Before = nil
			p = pool(t, root, 1, factory)
			if v, ok, err := p.Get(ctx, "a", []byte("k")); err != nil || !ok || string(v) != "private" {
				t.Fatal(v, ok, err)
			}
		})
	}
}

func TestUnresolvedConflictPreventsEviction(t *testing.T) {
	ctx := t.Context()
	r := dst.NewRemote()
	f := func(string) (a.Remote, error) { return r, nil }
	p := pool(t, t.TempDir(), 1, f)
	peer := pool(t, t.TempDir(), 1, f)
	if err := p.Put(ctx, "a", []byte("k"), []byte("base")); err != nil {
		t.Fatal(err)
	}
	base := r.Refs["main"]
	if err := peer.Put(ctx, "a", []byte("k"), []byte("peer")); err != nil {
		t.Fatal(err)
	}
	e := p.tenants["a"]
	if _, err := e.db.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("k"), []byte("ours")) }); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.Pull(ctx, r, "main", a.SyncOptions{FastForwardOnly: true}); !errors.Is(err, a.ErrRefConflict) {
		t.Fatal(err)
	}
	if err := p.Reconcile(ctx, "b"); !errors.Is(err, ErrCapacity) || e.confirmed {
		t.Fatal("evicted unresolved conflict", err)
	}
	if _, err := r.CompareAndSwapRef(ctx, "main", a.RefUpdate{
		ExpectedETag: r.Refs["main"].ETag, NextCommit: base.Commit, Version: strings.Repeat("1", 32),
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.Reconcile(ctx, "a"); err != nil || e.confirmed {
		t.Fatal("matching heads with unresolved conflict", err)
	}
	if err := p.Reconcile(ctx, "b"); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
}

func TestActiveAndUnconfirmedCannotBeEvicted(t *testing.T) {
	for _, loss := range []bool{false, true} {
		t.Run(fmt.Sprintf("afterCAS=%t", loss), func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			remote := dst.NewRemote()
			var armed, offline atomic.Bool
			remote.Before = func(op string) error {
				if offline.Load() || armed.Load() && !loss && op == "put" {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			remote.AfterCAS = func() error {
				if armed.Load() && loss {
					offline.Store(true)
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			f := func(string) (a.Remote, error) { return remote, nil }
			p := pool(t, root, 1, f)
			if err := p.Put(ctx, "a", []byte("k"), []byte("base")); err != nil {
				t.Fatal(err)
			}
			first, err := remote.GetRef(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			held, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() { done <- p.use(ctx, "a", func(*tenant) error { close(held); <-release; return nil }) }()
			select {
			case <-held:
			case err := <-done:
				t.Fatal(err)
			}
			if err := p.Reconcile(ctx, "b"); !errors.Is(err, ErrCapacity) {
				close(release)
				t.Fatal("active eviction", err)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			err = p.Put(ctx, "a", []byte("k"), []byte("updated"))
			if loss {
				var unknown *a.SyncOutcomeUnknownError
				if !errors.As(err, &unknown) || unknown.Version == "" {
					t.Fatal("expected pending CAS", err)
				}
			} else if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal("expected upload failure", err)
			}
			if err = p.Reconcile(ctx, "b"); !errors.Is(err, ErrCapacity) {
				t.Fatal("unconfirmed eviction", err)
			}
			if _, err = os.Stat(filepath.Join(root, "a", "data.aether")); err != nil {
				t.Fatal(err)
			}
			if err = p.Close(); err != nil {
				t.Fatal(err)
			}
			p = pool(t, root, 1, f)
			armed.Store(false)
			offline.Store(false)
			if err = p.Reconcile(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			final, err := remote.GetRef(ctx, "main")
			if err != nil || final.ETag == first.ETag {
				t.Fatal(final, err)
			}
			observer := pool(t, t.TempDir(), 1, f)
			v, ok, err := observer.Get(ctx, "a", []byte("k"))
			if err != nil || !ok || string(v) != "updated" {
				t.Fatal(v, ok, err)
			}
			if err = p.Reconcile(ctx, "b"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConfirmedTenantCanBeEvictedAfterReadOrValidationFailure(t *testing.T) {
	for _, stage := range []string{"initial ref", "canceled ref", "incoming chunk", "invalid key"} {
		t.Run(stage, func(t *testing.T) {
			root := t.TempDir()
			aRemote, bRemote := dst.NewRemote(), dst.NewRemote()
			factory := func(prefix string) (a.Remote, error) {
				if prefix == "tenants/a" {
					return aRemote, nil
				}
				return bRemote, nil
			}
			p := pool(t, root, 1, factory)
			ctx := t.Context()
			if err := p.Put(ctx, "a", []byte("k"), []byte("saved")); err != nil {
				t.Fatal(err)
			}
			var cas atomic.Int32
			aRemote.AfterCAS = func() error { cas.Add(1); return nil }
			var err error
			switch stage {
			case "initial ref":
				aRemote.Before = func(op string) error {
					if op == "ref" {
						return io.ErrUnexpectedEOF
					}
					return nil
				}
				_, _, err = p.Get(ctx, "a", []byte("k"))
			case "canceled ref":
				inflight, cancel := context.WithCancel(ctx)
				defer cancel()
				aRemote.Before = func(op string) error {
					if op == "ref" {
						cancel()
						return inflight.Err()
					}
					return nil
				}
				_, _, err = p.Get(inflight, "a", []byte("k"))
			case "incoming chunk":
				other := pool(t, t.TempDir(), 1, factory)
				if err = other.Put(ctx, "a", []byte("new"), []byte("remote")); err != nil {
					t.Fatal(err)
				}
				cas.Store(0)
				aRemote.Before = func(op string) error {
					if op == "get" {
						return io.ErrUnexpectedEOF
					}
					return nil
				}
				_, _, err = p.Get(ctx, "a", []byte("k"))
			case "invalid key":
				err = p.Put(ctx, "a", make([]byte, a.MaxKeyBytes+1), nil)
			}
			want := io.ErrUnexpectedEOF
			if stage == "canceled ref" {
				want = context.Canceled
			}
			if stage == "invalid key" {
				want = a.ErrKeyTooLarge
			}
			if !errors.Is(err, want) || cas.Load() != 0 {
				t.Fatal("failed stage", err, cas.Load())
			}
			aRemote.Before = nil
			if err = p.Put(ctx, "b", []byte("k"), nil); err != nil {
				t.Fatal("evict confirmed tenant", err)
			}
			if _, err = os.Stat(filepath.Join(root, "a")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("retained cache", err)
			}
			v, ok, err := p.Get(ctx, "a", []byte("k"))
			if err != nil || !ok || string(v) != "saved" {
				t.Fatal("reload a", ok, err)
			}
		})
	}
}

func TestGetRecreatingMissingRefProtectsPendingCAS(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	r := dst.NewRemote()
	f := func(string) (a.Remote, error) { return r, nil }
	p := pool(t, root, 1, f)
	if err := p.Put(ctx, "a", []byte("k"), []byte("saved")); err != nil {
		t.Fatal(err)
	}
	delete(r.Refs, "main")
	var offline atomic.Bool
	var cas atomic.Int32
	r.Before = func(op string) error {
		if offline.Load() {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	r.AfterCAS = func() error {
		cas.Add(1)
		offline.Store(true)
		return io.ErrUnexpectedEOF
	}
	_, _, err := p.Get(ctx, "a", []byte("k"))
	var unknown *a.SyncOutcomeUnknownError
	if !errors.As(err, &unknown) || unknown.Version == "" || cas.Load() != 1 {
		t.Fatal("pending publication", err, cas.Load())
	}
	blocked := func(p *Pool) {
		t.Helper()
		if err := p.Reconcile(ctx, "b"); !errors.Is(err, ErrCapacity) {
			t.Fatal("pending tenant evicted", err)
		}
		if _, err := os.Stat(filepath.Join(root, "a", "data.aether")); err != nil {
			t.Fatal(err)
		}
	}
	blocked(p)
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	p = pool(t, root, 1, f)
	if err = p.Reconcile(ctx, "a"); !errors.Is(err, a.ErrSyncOutcomeUnknown) {
		t.Fatal("lost pending CAS on reopen", err)
	}
	blocked(p)
	offline.Store(false)
	if err = p.Reconcile(ctx, "a"); err != nil || cas.Load() != 1 {
		t.Fatal("reconcile", err, cas.Load())
	}
	if err = p.Reconcile(ctx, "b"); err != nil {
		t.Fatal(err)
	}
}

func TestLocalPublicationFailureRetainsTenant(t *testing.T) {
	for _, point := range []string{"before-log", "mid-super"} {
		t.Run(point, func(t *testing.T) {
			fs := dst.New(1)
			remote := dst.NewRemote()
			p := pool(t, t.TempDir(), 1, func(string) (a.Remote, error) { return remote, nil })
			e, err := p.acquire("a")
			if err != nil {
				t.Fatal(err)
			}
			e.db, err = a.Open("tenant", &a.Options{FS: fs, Remote: e.remote})
			p.release("a", e)
			if err != nil {
				t.Fatal(err)
			}
			if err = p.Put(t.Context(), "a", []byte("k"), nil); err != nil {
				t.Fatal(err)
			}
			fs.Hook = func(stage string) error {
				if stage == point {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			err = p.Put(t.Context(), "a", []byte("k"), []byte("new"))
			if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, a.ErrCommitUnknown) != (point == "mid-super") {
				t.Fatal(err)
			}
			if _, err = e.db.Head("main"); !errors.Is(err, a.ErrNeedsRecovery) {
				t.Fatal("recovery expected", err)
			}
			if err = p.Reconcile(t.Context(), "b"); !errors.Is(err, ErrCapacity) {
				t.Fatal("evicted damaged database", err)
			}
		})
	}
}

func TestConfirmedTenantReconcilesRewrittenBranch(t *testing.T) {
	for _, diverged := range []bool{false, true} {
		t.Run(fmt.Sprintf("diverged=%t", diverged), func(t *testing.T) {
			ctx := t.Context()
			r := dst.NewRemote()
			f := func(string) (a.Remote, error) { return r, nil }
			p := pool(t, t.TempDir(), 1, f)
			if err := p.Put(ctx, "a", []byte("base"), nil); err != nil {
				t.Fatal(err)
			}
			base, err := r.GetRef(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			if err = p.Put(ctx, "a", []byte("local"), []byte("kept")); err != nil {
				t.Fatal(err)
			}
			tip, err := r.GetRef(ctx, "main")
			if err != nil {
				t.Fatal(err)
			}
			_, err = r.CompareAndSwapRef(ctx, "main", a.RefUpdate{
				ExpectedETag: tip.ETag, NextCommit: base.Commit, Version: strings.Repeat("1", 32),
			})
			if err != nil {
				t.Fatal(err)
			}
			if diverged {
				peer := pool(t, t.TempDir(), 1, f)
				if err = peer.Put(ctx, "a", []byte("peer"), []byte("other")); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := p.Get(ctx, "a", []byte("local"))
			if err != nil || !ok || string(got) != "kept" {
				t.Fatal("local value", ok, err)
			}
			reloaded := pool(t, t.TempDir(), 1, f)
			got, ok, err = reloaded.Get(ctx, "a", []byte("local"))
			if err != nil || !ok || string(got) != "kept" {
				t.Fatal("republished local value", ok, err)
			}
			if diverged {
				got, ok, err = reloaded.Get(ctx, "a", []byte("peer"))
				if err != nil || !ok || string(got) != "other" {
					t.Fatal("merged peer value", ok, err)
				}
			}
		})
	}
}

func TestFullPullForPartialWriteRetainsEvictionOnReadFailure(t *testing.T) {
	ctx := t.Context()
	r := dst.NewRemote()
	src, err := a.Open("source", &a.Options{FS: dst.New(1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := src.Close(); err != nil {
			t.Error(err)
		}
	})
	_, err = src.Update("main", func(tx a.WriteTx) error {
		for i := range 96 {
			if err := tx.Put([]byte(fmt.Sprintf("%03d", i)), []byte(strings.Repeat("v", 256))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = src.Push(ctx, r, "main", a.SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	f := func(string) (a.Remote, error) { return r, nil }
	p := pool(t, t.TempDir(), 1, f)
	if err = p.Reconcile(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	var refs atomic.Int32
	r.Before = func(op string) error {
		if op == "ref" {
			refs.Add(1)
		}
		if refs.Load() >= 2 && op == "get" {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	err = p.Put(ctx, "a", []byte("048"), []byte("replaced"))
	if !errors.Is(err, io.ErrUnexpectedEOF) || refs.Load() != 2 {
		t.Fatal("full pull", refs.Load(), err)
	}
	r.Before = nil
	if err = p.Reconcile(ctx, "b"); err != nil {
		t.Fatal("eviction after failed full pull", err)
	}
	if err = p.Put(ctx, "a", []byte("048"), []byte("replaced")); err != nil {
		t.Fatal("retry", err)
	}
	observer := pool(t, t.TempDir(), 1, f)
	got, ok, err := observer.Get(ctx, "a", []byte("048"))
	if err != nil || !ok || string(got) != "replaced" {
		t.Fatal("remote write", ok, err)
	}
}

type racingRemote struct {
	a.Remote
	active             atomic.Bool
	arrived, conflicts atomic.Int32
	barrier            chan struct{}
}

func (r *racingRemote) CompareAndSwapRef(ctx context.Context, name string, u a.RefUpdate) (a.RefState, error) {
	if r.active.Load() {
		if r.arrived.Add(1) == 2 {
			close(r.barrier)
		}
		select {
		case <-r.barrier:
		case <-ctx.Done():
			return a.RefState{}, ctx.Err()
		}
	}
	s, err := r.Remote.CompareAndSwapRef(ctx, name, u)
	if errors.Is(err, a.ErrRefConflict) {
		r.conflicts.Add(1)
	}
	return s, err
}

func TestTwoWorkersConverge(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	remote := &racingRemote{Remote: dst.NewRemote(), barrier: make(chan struct{})}
	f := func(string) (a.Remote, error) { return remote, nil }
	first, second := pool(t, t.TempDir(), 1, f), pool(t, t.TempDir(), 1, f)
	if err := first.Put(ctx, "tenant", []byte("seed"), nil); err != nil {
		t.Fatal(err)
	}
	if err := second.Reconcile(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	remote.active.Store(true)
	errs := make(chan error, 2)
	for i, p := range []*Pool{first, second} {
		go func() { key := fmt.Sprint(i); errs <- p.Put(ctx, "tenant", []byte(key), []byte(key)) }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if remote.conflicts.Load() == 0 {
		t.Fatal("expected a real conditional write conflict")
	}
	for _, p := range []*Pool{first, second} {
		for _, key := range []string{"0", "1"} {
			v, ok, err := p.Get(ctx, "tenant", []byte(key))
			if !ok || string(v) != key || err != nil {
				t.Fatal(key, v, err)
			}
		}
	}
}
