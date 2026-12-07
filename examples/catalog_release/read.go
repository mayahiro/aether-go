package catalogrelease

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	a "github.com/mayahiro/aether-go"
)

func openRelease(ctx context.Context, dir, commit string, mode a.VerifyMode) (*a.ReadOnlyDB, error) {
	db, err := a.OpenReadOnlyWithOptions(ctx, filepath.Join(dir, dbFile), a.ReadOnlyOptions{VerifyMode: mode})
	if err != nil {
		return nil, err
	}
	head, err := db.Head("main")
	if err == nil && head.String() != commit {
		err = errors.New("downloaded catalog head differs from manifest")
	}
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

// MemoryCatalog serves independently owned rows after closing the downloaded database.
type MemoryCatalog struct {
	reload  sync.Mutex
	current atomic.Pointer[map[string]Item]
}

// Reload builds and publishes a complete in-memory lookup table.
func (c *MemoryCatalog) Reload(ctx context.Context, s *GCS, root string) error {
	c.reload.Lock()
	defer c.reload.Unlock()
	dir, err := os.MkdirTemp(root, "memory-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	m, err := s.download(ctx, dir)
	if err != nil {
		return err
	}
	db, err := openRelease(ctx, dir, m.Commit, a.VerifyOnOpen)
	if err != nil {
		return err
	}
	items := map[string]Item{}
	err = db.View("main", func(snap a.Snapshot) error {
		table, err := snap.Table(1)
		if err != nil {
			return err
		}
		var rowErr error
		scanErr := table.Scan(nil, nil, func(key []byte, row a.RecordView) bool {
			var item Item
			if rowErr = ctx.Err(); rowErr != nil {
				return false
			}
			item, rowErr = owned(key, row)
			if rowErr != nil {
				return false
			}
			items[item.Key] = item
			return true
		})
		return errors.Join(scanErr, rowErr)
	})
	if err = errors.Join(err, db.Close()); err != nil {
		return err
	}
	c.current.Store(&items)
	return nil
}

// Lookup returns a caller-owned copy of one product.
func (c *MemoryCatalog) Lookup(key string) (Item, bool) {
	rows := c.current.Load()
	if rows == nil {
		return Item{}, false
	}
	item, ok := (*rows)[key]
	item.Data = bytes.Clone(item.Data)
	return item, ok
}

type generationHandle struct {
	db   *a.ReadOnlyDB
	dir  string
	refs atomic.Int64
}

func (g *generationHandle) release() error {
	if g.refs.Add(-1) != 0 {
		return nil
	}
	return errors.Join(g.db.Close(), os.RemoveAll(g.dir))
}

// DiskCatalog serves snapshots backed by immutable files. Its zero value is ready to use.
type DiskCatalog struct {
	reload   sync.Mutex
	lifetime sync.RWMutex
	current  atomic.Pointer[generationHandle]
}

func (c *DiskCatalog) acquire() (*generationHandle, error) {
	c.lifetime.RLock()
	defer c.lifetime.RUnlock()
	g := c.current.Load()
	if g == nil {
		return nil, a.ErrNoCommit
	}
	g.refs.Add(1)
	return g, nil
}

func (c *DiskCatalog) swap(g *generationHandle) error {
	c.lifetime.Lock()
	old := c.current.Swap(g)
	c.lifetime.Unlock()
	if old != nil {
		return old.release()
	}
	return nil
}

// View pins one catalog generation for the complete callback and its borrowed values.
func (c *DiskCatalog) View(fn func(a.Snapshot) error) (err error) {
	g, err := c.acquire()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, g.release()) }()
	return g.db.View("main", fn)
}

func (c *DiskCatalog) install(ctx context.Context, dir, commit string) error {
	db, err := openRelease(ctx, dir, commit, a.VerifyLazy)
	if err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	next := &generationHandle{db: db, dir: dir}
	next.refs.Store(1)
	return c.swap(next)
}

// Reload downloads the manifest's exact generations into a private directory and swaps readers.
func (c *DiskCatalog) Reload(ctx context.Context, s *GCS, root string) error {
	c.reload.Lock()
	defer c.reload.Unlock()
	dir, err := os.MkdirTemp(root, "release-")
	if err != nil {
		return err
	}
	m, err := s.download(ctx, dir)
	if err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	return c.install(ctx, dir, m.Commit)
}

// Pull installs a verified working copy only for the commit approved by the manifest.
func (c *DiskCatalog) Pull(ctx context.Context, s *GCS, remote a.Remote, root string) error {
	c.reload.Lock()
	defer c.reload.Unlock()
	old := c.current.Load()
	if old == nil {
		return a.ErrNoCommit
	}
	m, err := s.manifest(ctx)
	if err != nil {
		return err
	}
	current, err := old.db.Head("main")
	if err != nil || current.String() == m.Commit {
		return err
	}
	dir, err := os.MkdirTemp(root, "delta-")
	if err != nil {
		return err
	}
	head, err := pullCopy(ctx, remote, old.dir, dir)
	if err != nil {
		return errors.Join(err, os.RemoveAll(dir))
	}
	if head.String() != m.Commit {
		return errors.Join(errors.New("remote catalog head differs from manifest"), os.RemoveAll(dir))
	}
	return c.install(ctx, dir, m.Commit)
}

func pullCopy(ctx context.Context, remote a.Remote, from, to string) (head a.Hash32, err error) {
	src, err := os.Open(filepath.Join(from, dbFile))
	if err != nil {
		return head, err
	}
	path := filepath.Join(to, dbFile)
	err = saveFile(path, src)
	if err = errors.Join(err, src.Close()); err != nil {
		return head, err
	}
	db, err := a.Open(path, nil)
	if err != nil {
		return head, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	res, err := db.Pull(ctx, remote, "main", a.SyncOptions{PreserveHistoryBoundaries: true, FastForwardOnly: true})
	if err != nil {
		return head, err
	}
	if res.Remote.Commit == nil || *res.Remote.Commit != res.LocalHead {
		return head, errors.New("pull did not confirm catalog head")
	}
	if err = db.Verify(ctx); err != nil {
		return head, err
	}
	return res.LocalHead, db.WriteChunkIndex(ctx)
}

// Close retires the published generation. In-flight views release their files on return.
func (c *DiskCatalog) Close() error {
	c.reload.Lock()
	defer c.reload.Unlock()
	return c.swap(nil)
}
