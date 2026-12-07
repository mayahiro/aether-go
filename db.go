package aether

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"

	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/storage"
)

type wallClock struct{}

func (wallClock) NowUnixNano() int64 { return time.Now().UnixNano() }

type writerLock struct {
	once  sync.Once
	token chan struct{}
}

func (w *writerLock) ready() chan struct{} {
	w.once.Do(func() { w.token = make(chan struct{}, 1) })
	return w.token
}
func (w *writerLock) Lock()   { w.ready() <- struct{}{} }
func (w *writerLock) Unlock() { <-w.token }
func (w *writerLock) lockContext(ctx context.Context) error {
	select {
	case w.ready() <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DB owns a file and serializes writes across all its branches. Use Open to create a DB.
type DB struct {
	batches    batchQueue
	durability Durability
	durableGen uint64
	readOnly   bool
	analytics  analyticsState
	remote     Remote
	fetch      fetchCache
	syncMu     sync.Mutex
	syncLocks  map[string]*syncLock
	writer     writerLock
	clock      Clock
	current    atomic.Pointer[generation]
	*physicalFile
	indexFS      storage.ChunkIndexFS
	persistIndex bool
	snapshotFS   storage.SnapshotFS
	compactFS    CompactFS
	auto         AutoCompactOptions
	baseline     uint64
	lastCompact  int64
	hasCompacted bool
	life         context.Context
	stop         context.CancelFunc
	closing      atomic.Bool
	closeOnce    sync.Once
	closeErr     error
	jobMu        sync.Mutex
	job          chan struct{}
	pending      bool
	uncertain    File
	recovery     atomic.Bool
	block        [storage.BlockSize]byte
	checkpoint   func(string)
}

type generation struct {
	owner  *physicalFile
	origin Remote
	store  *storage.Store
	names  map[string]Hash32
	refs   atomic.Int64
}

type physicalFile struct {
	file        File
	generations atomic.Int64
}

func (db *DB) generation(s *storage.Store, names map[string]Hash32) *generation {
	return db.generationWithOwner(db.physicalFile, s, names)
}
func (db *DB) generationWithOwner(owner *physicalFile, s *storage.Store, names map[string]Hash32) *generation {
	g := &generation{owner: owner, store: s, names: names}
	if s.Flags&1 != 0 {
		r := db.source()
		if r != nil && r.ID() == s.Meta.Remote {
			g.origin = r
		}
	}
	g.refs.Store(1)
	g.owner.generations.Add(1)
	return g
}

func (g *generation) release() error {
	if g.refs.Add(-1) != 0 {
		return nil
	}
	err := g.store.Release()
	if g.owner.generations.Add(-1) == 0 {
		return errors.Join(err, g.owner.file.Close())
	}
	return err
}

// Open acquires path, initializes an empty file or verifies and recovers its latest generation.
func Open(path string, opts *Options) (*DB, error) {
	var maxBatchSize int
	var maxBatchDelay time.Duration
	var durability Durability
	var mode VerifyMode
	var persist bool
	if opts != nil {
		maxBatchSize, maxBatchDelay = opts.MaxBatchSize, opts.MaxBatchDelay
		durability = opts.Durability
		mode, persist = opts.VerifyMode, opts.PersistChunkIndex
	}
	if durability > DurabilityNormal {
		return nil, ErrInvalidDurability
	}
	if mode > VerifyLazy || mode == VerifyLazy && durability == DurabilityNormal {
		return nil, ErrInvalidVerifyMode
	}
	if maxBatchSize < 0 || maxBatchDelay < 0 {
		return nil, ErrInvalidBatchOptions
	}
	if maxBatchSize == 0 {
		maxBatchSize = 128
	}
	if maxBatchDelay == 0 {
		maxBatchDelay = 5 * time.Millisecond
	}
	var fs FS = storage.OSFS{}
	var clock Clock = wallClock{}
	if opts != nil {
		if opts.FS != nil {
			fs = opts.FS
		}
		if opts.Clock != nil {
			clock = opts.Clock
		}
	}
	var auto AutoCompactOptions
	compactFS, _ := fs.(CompactFS)
	if opts != nil && opts.AutoCompact.Enabled {
		auto = opts.AutoCompact
		if err := auto.normalize(); err != nil {
			return nil, err
		}
		if compactFS == nil {
			return nil, ErrCompactUnsupported
		}
	}
	indexFS, _ := fs.(storage.ChunkIndexFS)
	if persist && indexFS == nil {
		return nil, ErrChunkIndexUnsupported
	}
	f, err := fs.OpenOwned(path)
	if err != nil {
		return nil, err
	}
	if err = storage.CheckSuperFormat(f); err != nil {
		f.Close()
		return nil, err
	}
	if compactFS != nil {
		if err = compactFS.RecoverCompact(f); err != nil {
			if !auto.Enabled && errors.Is(err, ErrCompactUnsupported) {
				compactFS = nil
			} else {
				f.Close()
				return nil, err
			}
		}
	}
	var readIndex storage.ChunkIndexFS
	if persist || mode == VerifyLazy {
		readIndex = indexFS
	}
	s, names, err := storage.RecoverIndexed(f, durability == DurabilityNormal, storage.RecoveryOptions{IndexFS: readIndex, Lazy: mode == VerifyLazy})
	if err != nil {
		f.Close()
		return nil, err
	}
	life, stop := context.WithCancel(context.Background())
	db := &DB{indexFS: indexFS, persistIndex: persist, durability: durability, durableGen: s.Generation, physicalFile: &physicalFile{file: f}, clock: clock, compactFS: compactFS, auto: auto, baseline: s.Tail, life: life, stop: stop}
	db.snapshotFS, _ = fs.(storage.SnapshotFS)
	db.batches.size, db.batches.delay = maxBatchSize, maxBatchDelay
	type checkpointer interface{ Checkpoint(string) }
	if _, ok := f.(checkpointer); ok {
		db.checkpoint = func(point string) {
			if g := db.current.Load(); g != nil {
				if c, ok := g.owner.file.(checkpointer); ok {
					c.Checkpoint(point)
				}
			}
		}
	}
	if opts != nil && opts.Remote != nil {
		if opts.Remote.ID() == (Hash32{}) || (s.Meta.Remote != (Hash32{}) && s.Meta.Remote != opts.Remote.ID()) {
			stop()
			s.Release()
			f.Close()
			return nil, ErrRemoteMismatch
		}
		db.remote = opts.Remote
	}
	if err := db.analytics.init(fs, path, opts, db); err != nil {
		stop()
		s.Release()
		f.Close()
		return nil, err
	}
	db.current.Store(db.generation(s, names))
	return db, nil
}

// Close stops new operations. Existing snapshots retain the file until their final Close.
func (db *DB) Close() error {
	db.closeOnce.Do(func() {
		db.jobMu.Lock()
		db.batches.mu.Lock()
		db.fetch.mu.Lock()
		db.closing.Store(true)
		db.fetch.mu.Unlock()
		db.batches.mu.Unlock()
		if db.stop != nil {
			db.stop()
		}
		job := db.job
		db.jobMu.Unlock()
		if job != nil {
			<-job
		}
		db.batches.workers.Wait()
		db.analytics.shutdown()
		db.writer.Lock()
		defer db.writer.Unlock()
		for g := db.current.Load(); g != nil && !db.recovery.Load(); g = db.current.Load() {
			out := db.flushOnce(context.Background(), g)
			db.closeErr = errors.Join(db.closeErr, out.corruptErr, baseCause(out.abortErr))
			if out.abortErr != nil || !out.progressed {
				break
			}
		}
		db.fetch.stageLock.Lock()
		db.fetch.stage = nil
		db.fetch.stageLock.Unlock()
		if g := db.current.Load(); g != nil && !db.recovery.Load() {
			db.closeErr = errors.Join(db.closeErr, db.syncLocked(g))
			if db.closeErr == nil && db.persistIndex && !g.store.IndexedGeneration() {
				db.closeErr = db.writeFinalIndex(g)
			}
		}
		if db.uncertain != nil {
			db.closeErr = errors.Join(db.closeErr, db.uncertain.Close())
		}
		if g := db.current.Swap(nil); g != nil {
			db.closeErr = errors.Join(db.closeErr, g.release())
		}
	})
	return db.closeErr
}

func (db *DB) active() (*generation, error) {
	g := db.current.Load()
	if g == nil || db.closing.Load() {
		return nil, ErrClosed
	}
	if db.recovery.Load() {
		return nil, ErrNeedsRecovery
	}
	return g, nil
}

func (db *DB) retain(g *generation) bool {
	for n := g.refs.Load(); n > 0; n = g.refs.Load() {
		if g.refs.CompareAndSwap(n, n+1) {
			if db.current.Load() == g {
				return true
			}
			g.release()
			return false
		}
	}
	return false
}

func (db *DB) acquire() (*generation, error) {
	for {
		g, err := db.active()
		if err != nil {
			return nil, err
		}
		if db.retain(g) {
			return g, nil
		}
	}
}

func (g *generation) head(name string) (Hash32, error) {
	if !chunk.ValidName([]byte(name)) {
		return Hash32{}, ErrInvalidBranchName
	}
	h, ok := g.names[name]
	if !ok && !(name == "main" && len(g.names) == 0) {
		return Hash32{}, ErrBranchNotFound
	}
	return h, nil
}

func (g *generation) root(h Hash32) (Hash32, error) {
	v, err := g.store.Lookup(h)
	if err == ErrChunkNotFound || (err == nil && v.Kind() != chunk.Commit) {
		return Hash32{}, ErrCommitNotFound
	}
	if err != nil {
		return Hash32{}, err
	}
	return v.Root(), nil
}

// Head returns the branch's current commit, or zero for an uncommitted main.
func (db *DB) Head(branch string) (Hash32, error) {
	g, err := db.acquire()
	if err != nil {
		return Hash32{}, err
	}
	defer g.release()
	return g.head(branch)
}

// Branches returns all branch names in ascending byte order.
func (db *DB) Branches() ([]string, error) {
	g, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer g.release()
	if len(g.names) == 0 {
		return []string{"main"}, nil
	}
	return slices.Sorted(maps.Keys(g.names)), nil
}

// SnapshotAt pins a previously committed version. The caller must close the snapshot.
func (db *DB) SnapshotAt(commit Hash32) (Snapshot, error) {
	return db.SnapshotAtContext(context.Background(), commit)
}

// SnapshotAtContext pins a commit and uses ctx for subsequent lazy reads.
func (db *DB) SnapshotAtContext(ctx context.Context, commit Hash32) (Snapshot, error) {
	g, err := db.acquire()
	if err != nil {
		return nil, err
	}
	if commit == (Hash32{}) {
		g.release()
		return nil, ErrCommitNotFound
	}
	s, err := db.snapshot(ctx, g, commit)
	if err != nil {
		g.release()
		return nil, err
	}
	return s, nil
}

// View pins the current branch while fn runs and closes its snapshot on return.
func (db *DB) View(branch string, fn func(Snapshot) error) error {
	return db.ViewContext(context.Background(), branch, fn)
}

// ViewContext pins a branch and uses ctx for lazy reads during fn.
func (db *DB) ViewContext(ctx context.Context, branch string, fn func(Snapshot) error) error {
	g, err := db.acquire()
	if err != nil {
		return err
	}
	defer g.release()
	head, err := g.head(branch)
	if err != nil {
		return err
	}
	s, err := db.snapshot(ctx, g, head)
	if err != nil {
		return err
	}
	g.refs.Add(1)
	defer s.Close()
	return fn(s)
}

// Update runs fn under the file's writer lock. An error or panic in fn discards its writes.
// If a partial database needs more chunks to complete the update, a *MissingChunksError
// lists the required addresses and the transaction is discarded.
// Do not reenter a writer or Close from fn. ErrCommitUnknown returns the candidate commit.
func (db *DB) Update(branch string, fn func(WriteTx) error) (Hash32, error) {
	db.writer.Lock()
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return Hash32{}, err
	}
	return db.updateLocked(g, branch, fn)
}

func (db *DB) updateLocked(g *generation, branch string, fn func(WriteTx) error) (Hash32, error) {
	head, err := g.head(branch)
	if err != nil {
		return Hash32{}, err
	}
	if g.store.Generation == math.MaxUint64 {
		return Hash32{}, ErrGenerationOverflow
	}
	var parents []Hash32
	tx := &transaction{base: g.store, head: head, changes: make(map[string]prolly.Mutation)}
	if head != (Hash32{}) {
		v, err := g.store.Lookup(head)
		if err == ErrChunkNotFound || err == nil && v.Kind() != chunk.Commit {
			return Hash32{}, ErrCommitNotFound
		}
		if err != nil {
			return Hash32{}, err
		}
		tx.root, tx.tableRoot, tx.schemaHash = v.Root(), v.TableRoot(), v.SchemaHash()
		tx.schema, err = loadSchema(g.store, tx.schemaHash)
		if err != nil {
			return Hash32{}, err
		}
		tx.baseSchema = tx.schema
		parents = []Hash32{head}
	}
	err = func() error { defer func() { tx.closed = true }(); return fn(tx) }()
	if err != nil {
		return Hash32{}, err
	}
	stage := &storage.Stage{Base: g.store}
	root, err := prolly.Apply(stage, tx.root, tx.sorted())
	if err != nil {
		return Hash32{}, err
	}
	sh, tr, err := tx.stageTables(stage)
	if err != nil {
		return Hash32{}, err
	}
	return db.finishCommit(g, stage, branch, root, tr, sh, parents)
}

func (db *DB) finishCommit(g *generation, stage *storage.Stage, branch string, root, table, schema Hash32, parents []Hash32) (Hash32, error) {
	commit, err := stage.Put(chunk.EncodeCommitRoots(root, table, schema, db.clock.NowUnixNano(), parents))
	if err != nil {
		return Hash32{}, err
	}
	err = db.publish(g, stage, branch, commit)
	if err != nil && !errors.Is(err, ErrCommitUnknown) {
		return Hash32{}, err
	}
	return commit, err
}

// Branch creates a new branch at the current head of fromBranch.
func (db *DB) Branch(newBranch, fromBranch string) error {
	return db.branch(newBranch, fromBranch, Hash32{}, false)
}

// BranchAt creates a new branch at a committed version.
func (db *DB) BranchAt(newBranch string, commit Hash32) error {
	return db.branch(newBranch, "", commit, true)
}

func (db *DB) branch(name, from string, h Hash32, at bool) error {
	db.writer.Lock()
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return err
	}
	if !chunk.ValidName([]byte(name)) {
		return ErrInvalidBranchName
	}
	if _, err = g.head(name); err == nil {
		return ErrBranchExists
	}
	if g.store.Generation == math.MaxUint64 {
		return ErrGenerationOverflow
	}
	if at {
		if _, err = g.root(h); err != nil {
			return err
		}
	} else {
		h, err = g.head(from)
		if err != nil {
			return err
		}
		if h == (Hash32{}) {
			return ErrNoCommit
		}
	}
	var checkHead Hash32
	if at {
		checkHead = h
		for _, tip := range g.names {
			if tip == h {
				checkHead = Hash32{}
				break
			}
		}
	}
	return db.publishBranch(context.Background(), g, &storage.Stage{Base: g.store}, name, h, db.durability, checkHead)
}

func (db *DB) publish(g *generation, stage *storage.Stage, name string, h Hash32) error {
	return db.publishBranch(context.Background(), g, stage, name, h, db.durability, Hash32{})
}
func (db *DB) publishBranch(ctx context.Context, g *generation, stage *storage.Stage, name string, h Hash32, mode Durability, checkHead Hash32) error {
	refs, err := prolly.Apply(stage, g.store.Refs, []prolly.Mutation{{Key: []byte(name), Val: h[:], Delete: h == (Hash32{})}})
	if err != nil {
		return err
	}
	names := maps.Clone(g.names)
	if len(names) == 0 && h != (Hash32{}) && name != "main" {
		refs, err = prolly.Apply(stage, refs, []prolly.Mutation{{Key: []byte("main"), Val: h[:]}})
		if err != nil {
			return err
		}
		names["main"] = h
	}
	if h == (Hash32{}) {
		delete(names, name)
	} else {
		names[name] = h
	}
	return baseCause(db.persistMode(ctx, g, stage, refs, names, mode, checkHead, nil, nil))
}
func (db *DB) persist(g *generation, stage *storage.Stage, refs Hash32, names map[string]Hash32) error {
	return baseCause(db.persistMode(context.Background(), g, stage, refs, names, DurabilityFull, Hash32{}, nil, nil))
}
func (db *DB) persistMode(ctx context.Context, g *generation, stage *storage.Stage, refs Hash32, names map[string]Hash32, mode Durability, checkHead Hash32, pubCh chan struct{}, published *bool) error {
	if g.store.Generation == math.MaxUint64 {
		return ErrGenerationOverflow
	}
	generationID := g.store.Generation + 1
	if mode == DurabilityNormal && g.store.Generation != db.durableGen {
		if generationID == math.MaxUint64 {
			return ErrGenerationOverflow
		}
		generationID++
	}
	flush := published != nil
	meta, err := verifyStage(ctx, stage, names, checkHead, flush)
	if err != nil {
		return err
	}
	if !flush {
		pubCh, err = db.beginPublish(ctx, stage, meta, names)
		if err != nil {
			return err
		}
	}
	var uninstalled *storage.Store
	var next *generation
	started, installed := false, false
	defer func() {
		if installed {
			return
		}
		if started {
			db.markRecovery(pubCh)
		} else if !flush {
			db.releasePublish(pubCh)
		}
		if next != nil {
			next.release()
		} else if uninstalled != nil {
			uninstalled.Release()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	started = true
	uninstalled, err = stage.PersistGeneration(db.file, refs, &db.block, generationID, mode == DurabilityFull)
	if err != nil {
		return err
	}
	next = db.generation(uninstalled, names)
	if db.checkpoint != nil {
		db.checkpoint("before-publish")
	}
	c := &db.fetch
	c.mu.Lock()
	db.current.Swap(next)
	installed = true
	if mode == DurabilityFull {
		db.durableGen = generationID
	}
	if flush {
		*published = true
		c.flushing = nil
	}
	clear(c.quarantined)
	c.epoch++
	c.endPublish(pubCh)
	c.mu.Unlock()
	g.release()
	if db.checkpoint != nil {
		db.checkpoint("before-response")
	}
	if db.auto.Enabled {
		db.signalCompact()
	}
	return nil
}

func publicationGraphError(err error) error {
	if errors.Is(err, storage.ErrMissingLocalChunks) {
		return ErrCorrupt
	}
	return err
}
