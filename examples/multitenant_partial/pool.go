// Package multitenantpartial caches partial tenant databases in a private worker directory.
package multitenantpartial

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/gcsremote"
)

var safeID = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,62}$")

// ErrCapacity indicates that all slots have active users or unconfirmed local data.
var ErrCapacity = errors.New("all tenant databases are in use or awaiting synchronization")

// RemoteForPrefix binds a store exclusively to the supplied tenants/<id> prefix.
type RemoteForPrefix func(string) (a.Remote, error)

// GCSRemotes creates a GCS client for each tenant under the configured bucket and base prefix.
// It resolves base once and shares credentials and HTTP connections among tenant stores.
func GCSRemotes(base gcsremote.Config) RemoteForPrefix {
	base.RemoteID = a.Hash32{}
	root, err := gcsremote.NewClient(base)
	return func(prefix string) (a.Remote, error) {
		if err != nil {
			return nil, err
		}
		return root.Sub(prefix), nil
	}
}

type tenant struct {
	op        sync.Mutex
	dir       string
	db        *a.DB
	remote    a.Remote
	users     int
	used      uint64
	confirmed bool
}

func matchingHeads(res a.SyncResult) bool {
	if res.Remote.Commit == nil {
		return res.Remote.ETag == "" && res.LocalHead == (a.Hash32{})
	}
	return *res.Remote.Commit == res.LocalHead
}

// Pool bounds open tenant databases. Callers must authorize tenant IDs before using the pool.
type Pool struct {
	mu       sync.Mutex
	root     string
	capacity int
	remote   RemoteForPrefix
	tenants  map[string]*tenant
	clock    uint64
	closed   bool
}

// NewPool opens a cache rooted in a private directory owned exclusively by this worker.
// A restarted worker can reuse its root to reconcile interrupted updates.
// Opening a cached database without a matching remote.id returns a.ErrRemoteMismatch.
func NewPool(root string, capacity int, remote RemoteForPrefix) (*Pool, error) {
	if root == "" || capacity < 1 || remote == nil {
		return nil, errors.New("invalid tenant pool configuration")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	return &Pool{root: root, capacity: capacity, remote: remote, tenants: make(map[string]*tenant)}, nil
}

func (p *Pool) evict() error {
	var victim *tenant
	var id string
	for key, e := range p.tenants {
		if e.users == 0 && e.confirmed && (victim == nil || e.used < victim.used) {
			if err := e.confirm(); err != nil {
				return err
			}
			if !e.confirmed {
				continue
			}
			victim = e
			id = key
		}
	}
	if victim == nil {
		return ErrCapacity
	}
	delete(p.tenants, id)
	if err := victim.db.Close(); err != nil {
		return err
	}
	return os.RemoveAll(victim.dir)
}

func (p *Pool) acquire(id string) (*tenant, error) {
	if !safeID.MatchString(id) {
		return nil, errors.New("invalid authorized tenant ID")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, a.ErrClosed
	}
	e := p.tenants[id]
	if e == nil {
		if len(p.tenants) == p.capacity {
			if err := p.evict(); err != nil {
				return nil, err
			}
		}
		remote, err := p.remote("tenants/" + id)
		if err != nil {
			return nil, err
		}
		e = &tenant{dir: filepath.Join(p.root, id), remote: remote}
		p.tenants[id] = e
	}
	e.users++
	return e, nil
}

func (p *Pool) release(id string, e *tenant) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e.users--
	p.clock++
	e.used = p.clock
	if e.users == 0 && e.db == nil {
		delete(p.tenants, id)
	}
}

func (e *tenant) bindRemote(path string) error {
	if e.remote == nil || e.remote.ID() == (a.Hash32{}) {
		return a.ErrRemoteMismatch
	}
	id := e.remote.ID().String()
	marker := filepath.Join(e.dir, "remote.id")
	info, err := os.Lstat(marker)
	if err == nil {
		if !info.Mode().IsRegular() || info.Size() != int64(len(id)) {
			return a.ErrRemoteMismatch
		}
		stored, err := os.ReadFile(marker)
		if err != nil {
			return err
		}
		if string(stored) != id {
			return a.ErrRemoteMismatch
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, err = os.Lstat(path); err == nil {
		return a.ErrRemoteMismatch
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.CreateTemp(e.dir, ".remote-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(id); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Link(f.Name(), marker); err != nil {
		if errors.Is(err, os.ErrExist) {
			return a.ErrRemoteMismatch
		}
		return err
	}
	dir, err := os.Open(e.dir)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (e *tenant) confirm() error {
	conflicts, err := e.db.Conflicts("main")
	e.confirmed = err == nil && len(conflicts) == 0
	return err
}

func (e *tenant) refresh(ctx context.Context, mode a.SyncMode) (bool, error) {
	if !e.confirmed {
		return false, nil
	}
	res, err := e.db.Pull(ctx, e.remote, "main", a.SyncOptions{Mode: mode, FastForwardOnly: true})
	switch {
	case err == nil:
		if matchingHeads(res) {
			return true, e.confirm()
		}
	case errors.Is(err, a.ErrBranchNotFound):
		if res.Remote.Commit == nil && matchingHeads(res) {
			return true, e.confirm()
		}
	case !errors.Is(err, a.ErrRefConflict):
		if errors.Is(err, a.ErrNoCommonAncestor) {
			e.confirmed = false
		}
		return false, err
	}
	e.confirmed = false
	return false, nil
}

func (e *tenant) sync(ctx context.Context) error {
	if ready, err := e.refresh(ctx, a.SyncPartial); ready || err != nil {
		return err
	}
	res, err := e.db.Sync(ctx, e.remote, "main", a.SyncOptions{Mode: a.SyncPartial})
	if err != nil {
		return err
	}
	if !matchingHeads(res) {
		if res.Remote.Commit == nil {
			return errors.New("remote tenant branch is absent or deleted")
		}
		return errors.New("remote tenant head differs from local head")
	}
	return e.confirm()
}

func (e *tenant) materialize(ctx context.Context) error {
	if ready, err := e.refresh(ctx, a.SyncFull); ready || err != nil {
		return err
	}
	res, err := e.db.Pull(ctx, e.remote, "main", a.SyncOptions{})
	e.confirmed = false
	if err == nil && matchingHeads(res) {
		return e.confirm()
	}
	return err
}

func (p *Pool) use(ctx context.Context, id string, fn func(*tenant) error) error {
	e, err := p.acquire(id)
	if err != nil {
		return err
	}
	defer p.release(id, e)
	e.op.Lock()
	defer e.op.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.db == nil {
		if err := os.MkdirAll(e.dir, 0700); err != nil {
			return err
		}
		path := filepath.Join(e.dir, "data.aether")
		if err := e.bindRemote(path); err != nil {
			return err
		}
		e.db, err = a.Open(path, &a.Options{Remote: e.remote})
		if err != nil {
			return err
		}
	}
	if err = e.sync(ctx); err == nil {
		err = fn(e)
	}
	if err != nil && e.confirmed {
		if _, headErr := e.db.Head("main"); headErr != nil || errors.Is(err, a.ErrCommitUnknown) || errors.Is(err, a.ErrSyncOutcomeUnknown) {
			e.confirmed = false
		}
	}
	return err
}

// Get returns an owned value after a partial sync and any required lazy reads.
func (p *Pool) Get(ctx context.Context, id string, key []byte) (value []byte, ok bool, err error) {
	err = p.use(ctx, id, func(e *tenant) error {
		return e.db.ViewContext(ctx, "main", func(s a.Snapshot) error {
			v, found, err := s.Get(key)
			value, ok = bytes.Clone(v), found
			return err
		})
	})
	return
}

func (e *tenant) update(change func(a.WriteTx) error) error {
	previous := e.confirmed
	e.confirmed = false
	_, err := e.db.Update("main", change)
	if err != nil && !errors.Is(err, a.ErrCommitUnknown) {
		e.confirmed = previous
	}
	return err
}

// Put acknowledges a write only after a matching remote head has been confirmed.
func (p *Pool) Put(ctx context.Context, id string, key, value []byte) error {
	return p.use(ctx, id, func(e *tenant) error {
		change := func(tx a.WriteTx) error { return tx.Put(key, value) }
		err := e.update(change)
		if errors.Is(err, a.ErrMissingLocalChunks) {
			if err = e.materialize(ctx); err != nil {
				return err
			}
			err = e.update(change)
		}
		if err != nil {
			return err
		}
		return e.sync(ctx)
	})
}

// Reconcile retries pending synchronization without repeating a local mutation.
func (p *Pool) Reconcile(ctx context.Context, id string) error {
	return p.use(ctx, id, func(*tenant) error { return nil })
}

// Close releases idle handles and retains files for restart, including pending publications.
func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.tenants {
		if e.users != 0 {
			return ErrCapacity
		}
	}
	p.closed = true
	var err error
	for id, e := range p.tenants {
		if e.db != nil {
			err = errors.Join(err, e.db.Close())
		}
		delete(p.tenants, id)
	}
	return err
}
