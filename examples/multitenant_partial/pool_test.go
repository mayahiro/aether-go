package multitenantpartial

import (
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
