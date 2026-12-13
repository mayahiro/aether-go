package aether

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/graph"
	"github.com/mayahiro/aether-go/internal/merge"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
)

// SyncMode selects the amount of data required for a successful fetch.
type SyncMode byte

const (
	// SyncFull materializes all reachable history, trees and blobs.
	SyncFull SyncMode = iota
	// SyncPartial materializes the tip, schema and immediate tree roots.
	SyncPartial
)

// SyncOptions configures one operation. Zero enables full fetch and automatic merge.
type SyncOptions struct {
	// Mode controls fetch depth.
	Mode SyncMode
	// FastForwardOnly preserves divergent heads for explicit resolution.
	FastForwardOnly bool
	// DisableAutoMerge leaves both divergent tips for explicit resolution.
	DisableAutoMerge bool
	// Recreate explicitly permits replacing a deletion marker.
	Recreate bool
	// MaxRetries bounds CAS retries. Zero selects five.
	MaxRetries int
	// Concurrency limits simultaneous chunk transfers. Zero selects 16, one is serial,
	// and negative values are invalid.
	Concurrency int
	// PreserveHistoryBoundaries keeps local retention cuts during a full Pull or Sync.
	PreserveHistoryBoundaries bool
	// Resolver and RowResolver select independent merge policies.
	Resolver    ConflictResolver
	RowResolver RowResolver
}

// SyncResult identifies the local tip and the last observed remote version.
type SyncResult struct {
	// Branch is the requested local and remote branch.
	Branch string
	// LocalHead is the adopted local commit.
	LocalHead Hash32
	// Remote is the most recent observation of the remote reference.
	Remote RefState
}

// ConflictHeads identifies a durable pair of unresolved tips.
type ConflictHeads struct {
	// RemoteID identifies the source of RemoteHead.
	RemoteID Hash32
	// Branch is the branch on which divergence was observed.
	Branch string
	// LocalHead and RemoteHead stay protected through compaction.
	LocalHead, RemoteHead Hash32
}

func (c ConflictHeads) key() string {
	return storage.BranchKey(4, c.RemoteID, c.Branch) + string(c.LocalHead[:]) + string(c.RemoteHead[:])
}

// Conflicts lists the retained conflict pairs for branch. Sync operations and
// ResolveConflict remove pairs once both commits are in the branch history.
func (db *DB) Conflicts(branch string) ([]ConflictHeads, error) {
	g, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer g.release()
	if !chunk.ValidName([]byte(branch)) {
		return nil, ErrInvalidBranchName
	}
	return slices.Collect(branchConflicts(g.store.Meta, branch)), nil
}

// ResolveConflict merges a retained remote tip into the current branch after checking ancestry.
func (db *DB) ResolveConflict(ctx context.Context, c ConflictHeads, opts ...MergeOption) (Hash32, error) {
	if err := db.writer.lockContext(ctx); err != nil {
		return Hash32{}, err
	}
	defer db.writer.Unlock()
	g, err := db.active()
	if err != nil {
		return Hash32{}, err
	}
	if _, ok := g.store.Meta.Get(c.key()); !ok {
		return Hash32{}, ErrBranchNotFound
	}
	head, err := g.head(c.Branch)
	if err != nil {
		return Hash32{}, err
	}
	ok, err := graph.Ancestor(g.store, c.LocalHead, head)
	if err != nil {
		return Hash32{}, err
	}
	if !ok {
		return Hash32{}, ErrRefConflict
	}
	base, err := merge.Base(g.store, head, c.RemoteHead)
	if err != nil {
		return Hash32{}, err
	}
	stage := &storage.Stage{Base: g.store, Meta: storage.EditMeta(g.store.Meta)}
	stage.Meta.Delete(c.key())
	var o mergeOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	next := head
	if base != c.RemoteHead {
		next, err = db.mergeCommit(stage, head, c.RemoteHead, base, o)
		if err != nil {
			return Hash32{}, err
		}
	}
	if err := pruneResolvedConflicts(ctx, stage, c.Branch, next); err != nil {
		return Hash32{}, err
	}
	err = db.publishBranch(ctx, g, stage, c.Branch, next, DurabilityFull, Hash32{})
	return next, err
}

// Push publishes the branch, merging divergent histories according to opts.
func (db *DB) Push(ctx context.Context, r Remote, branch string, opts SyncOptions) (SyncResult, error) {
	return db.synchronize(ctx, r, branch, opts, push)
}

// Pull fetches the observed branch without updating the remote reference.
// A pending publication returns ErrSyncOutcomeUnknown until its commit is
// observed on the branch. Push or Sync can retry the publication.
func (db *DB) Pull(ctx context.Context, r Remote, branch string, opts SyncOptions) (SyncResult, error) {
	return db.synchronize(ctx, r, branch, opts, pull)
}

// Sync exchanges changes and publishes a common head.
func (db *DB) Sync(ctx context.Context, r Remote, branch string, opts SyncOptions) (SyncResult, error) {
	return db.synchronize(ctx, r, branch, opts, exchange)
}

type direction byte

const (
	push direction = iota
	pull
	exchange
)

var errChanged = errors.New("aether: local generation changed")

type syncLock struct {
	writerLock
	users int
}

func (db *DB) lockSync(ctx context.Context, key string) (func(), error) {
	db.syncMu.Lock()
	if db.syncLocks == nil {
		db.syncLocks = map[string]*syncLock{}
	}
	l := db.syncLocks[key]
	if l == nil {
		l = &syncLock{}
		db.syncLocks[key] = l
	}
	l.users++
	db.syncMu.Unlock()
	release := func() {
		db.syncMu.Lock()
		l.users--
		if l.users == 0 {
			delete(db.syncLocks, key)
		}
		db.syncMu.Unlock()
	}
	if err := l.lockContext(ctx); err != nil {
		release()
		return nil, err
	}
	return func() { l.Unlock(); release() }, nil
}

type syncRun struct {
	db        *DB
	r         Remote
	branch    string
	opts      SyncOptions
	direction direction
	key       string
	hint      protocol.HistoryHint
}

func (s *syncRun) ref(ctx context.Context) (RefState, error) {
	refCtx, offered := protocol.DiscoverHistory(ctx, s.r.ID(), s.branch)
	cur, err := s.r.GetRef(refCtx, s.branch)
	s.hint = offered()
	if errors.Is(err, ErrBranchNotFound) {
		return RefState{}, nil
	}
	if err == nil && (!protocol.ValidTag(cur.ETag) || !protocol.ValidVersion(cur.Version) || cur.Commit != nil && *cur.Commit == (Hash32{})) {
		return RefState{}, protocol.ErrProtocol
	}
	return cur, err
}
func (db *DB) synchronize(ctx context.Context, r Remote, branch string, o SyncOptions, d direction) (SyncResult, error) {
	result := SyncResult{Branch: branch}
	if _, err := db.active(); err != nil {
		return result, err
	}
	if r == nil || r.ID() == (Hash32{}) {
		return result, ErrRemoteMismatch
	}
	if !chunk.ValidName([]byte(branch)) {
		return result, ErrInvalidBranchName
	}
	if o.Mode > SyncPartial || o.MaxRetries < 0 || o.Concurrency < 0 {
		return result, protocol.ErrProtocol
	}
	if o.MaxRetries == 0 {
		o.MaxRetries = 5
	}
	key := storage.BranchKey(5, r.ID(), branch)
	s := syncRun{db: db, r: r, branch: branch, opts: o, direction: d, key: key}
	unlock, err := db.lockSync(ctx, key)
	if err != nil {
		return result, err
	}
	defer unlock()
	for tries := 0; tries <= o.MaxRetries; {
		if err = ctx.Err(); err != nil {
			return result, err
		}
		pending, err := s.tryStep(ctx, &result)
		if pending != "" {
			result.Remote, err = s.reconcile(ctx, pending)
			if err != nil {
				return result, err
			}
			continue
		}
		if errors.Is(err, errChanged) {
			continue
		}
		var race *RefConflictError
		if errors.As(err, &race) {
			tries++
			continue
		}
		return result, err
	}
	return result, ErrRefConflict
}

func (s *syncRun) tryStep(ctx context.Context, result *SyncResult) (string, error) {
	g, err := s.db.acquire()
	if err != nil {
		return "", err
	}
	defer g.release()
	result.LocalHead, err = g.head(s.branch)
	if err != nil && !errors.Is(err, ErrBranchNotFound) {
		return "", err
	}
	if pending, ok := g.store.Meta.Get(s.key); ok {
		return pending, nil
	}
	result.Remote, err = s.ref(ctx)
	if err == nil {
		err = s.current(g)
	}
	if err == nil {
		*result, err = s.step(ctx, g, *result)
	}
	return "", err
}

func (s syncRun) needsFetch(flags uint64) bool {
	if s.opts.Mode == SyncFull && s.opts.PreserveHistoryBoundaries {
		return flags&1 != 0
	}
	return flags != 0
}

func (s syncRun) fullDepth() fetchDepth {
	if s.opts.PreserveHistoryBoundaries {
		return fetchGraph
	}
	return restoreGraph
}

func (s syncRun) step(ctx context.Context, g *generation, res SyncResult) (SyncResult, error) {
	cur, local := res.Remote, res.LocalHead
	remote := Hash32{}
	if cur.Commit != nil {
		remote = *cur.Commit
	}
	if cur.Commit == nil && cur.ETag != "" && (!s.opts.Recreate || s.direction == pull) {
		return res, s.pruneConflictsIfNeeded(ctx, g, local, false)
	}
	if remote == (Hash32{}) {
		if s.direction == pull {
			return res, ErrBranchNotFound
		}
		if local == (Hash32{}) {
			return res, nil
		}
		return s.send(ctx, g, res)
	}
	if local == (Hash32{}) && s.direction == push {
		return res, ErrNoCommit
	}
	b := newReceived(g.store)
	partial := s.opts.Mode == SyncPartial && s.direction != push
	if s.direction != push && partial && b.meta.Flags()&1 != 0 && b.meta.Remote != s.r.ID() {
		return res, ErrRemoteMismatch
	}
	if local == remote && (s.direction == push || !s.needsFetch(g.store.Flags) && g.names[s.branch] == remote) {
		return res, s.pruneConflictsIfNeeded(ctx, g, local, false)
	}
	// A locally verified remote ancestor is sufficient to decide a push.
	if local != (Hash32{}) && local != remote && s.direction != pull {
		if ok, err := graph.Ancestor(g.store, remote, local); err == nil && ok {
			if s.direction == exchange && !partial && s.needsFetch(g.store.Flags) {
				if err = b.download(ctx, s.r, remote, s.fullDepth(), s.opts.Concurrency, s.hint); err != nil {
					return res, err
				}
				if len(b.chunks) > 0 || b.meta.Flags() != g.store.Flags {
					if err = s.install(ctx, g, b, res, local, false); err != nil {
						return res, err
					}
					return res, errChanged
				}
			}
			return s.send(ctx, g, res)
		}
	}
	depth := fetchGraph
	if partial {
		depth = fetchTip
	} else if s.direction != push {
		depth = s.fullDepth()
	}
	if err := b.download(ctx, s.r, remote, depth, s.opts.Concurrency, s.hint); err != nil {
		return res, err
	}
	next := remote
	merged := false
	if local != (Hash32{}) && local != remote {
		if partial {
			// Walk just the parent edges needed to identify a fast-forward.
			found, err := s.ancestor(ctx, b, local, remote)
			if err != nil {
				return res, err
			}
			if !found {
				if err = b.download(ctx, s.r, remote, fetchGraph, s.opts.Concurrency, s.hint); err != nil {
					return res, err
				}
			}
			if found {
				if err = b.verifyContext(ctx, remote); err != nil {
					return res, err
				}
				err = s.install(ctx, g, b, res, next, false)
				if err == nil {
					res.LocalHead = next
				}
				return res, err
			}
		}
		base, err := s.mergeBase(ctx, b, local, remote)
		if errors.Is(err, ErrHistoryBoundary) && depth == restoreGraph {
			if err := b.download(ctx, s.r, local, restoreGraph, s.opts.Concurrency, s.hint); err != nil {
				return res, err
			}
			base, err = s.mergeBase(ctx, b, local, remote)
		}
		if err != nil {
			if errors.Is(err, ErrNoCommonAncestor) {
				if e := s.protect(ctx, g, b, res); e != nil {
					return res, e
				}
			}
			return res, err
		}
		switch base {
		case remote:
			next = local
		case local:
			if s.direction == push {
				return res, s.pruneConflictsIfNeeded(ctx, g, local, false)
			}
		default:
			if s.opts.FastForwardOnly || s.opts.DisableAutoMerge {
				if err = s.protect(ctx, g, b, res); err != nil {
					return res, err
				}
				return res, ErrRefConflict
			}
			if b.meta.Flags()&1 != 0 {
				if err = s.fillLocal(ctx, b, local); err != nil {
					return res, err
				}
			}
			merged = true
		}
	}
	if local == next && len(b.chunks) == 0 && !b.meta.Changed() {
		return res, s.pruneConflictsIfNeeded(ctx, g, local, partial && b.meta.Remote == s.r.ID())
	}
	if merged {
		if err := s.db.writer.lockContext(ctx); err != nil {
			return res, err
		}
		defer s.db.writer.Unlock()
		if err := s.current(g); err != nil {
			return res, err
		}
		stage, err := b.stage()
		if err != nil {
			return res, err
		}
		base, err := merge.Base(b, local, remote)
		if err != nil {
			return res, err
		}
		next, err = s.db.mergeCommit(stage, local, remote, base, mergeOptions{resolver: s.opts.Resolver, row: s.opts.RowResolver})
		if err != nil {
			var conflicts *MergeConflictError
			if errors.As(err, &conflicts) || errors.Is(err, ErrIncompatibleSchema) || errors.Is(err, ErrUniqueConflict) || errors.Is(err, ErrIncompatibleIndex) {
				if e := s.saveConflict(ctx, g, b, res); e != nil {
					return res, e
				}
			}
			return res, err
		}
		if err = pruneResolvedConflicts(ctx, stage, s.branch, next); err != nil {
			return res, err
		}
		if err = s.db.publishBranch(ctx, g, stage, s.branch, next, DurabilityFull, Hash32{}); err != nil {
			return res, err
		}
	} else {
		if err := s.install(ctx, g, b, res, next, false); err != nil {
			return res, err
		}
	}
	res.LocalHead = next
	if s.direction != pull && next != remote {
		return res, errChanged
	}
	return res, nil
}
func (s syncRun) origin(b *received) (Remote, error) {
	if b.meta.Remote == s.r.ID() {
		return s.r, nil
	}
	r := s.db.source()
	if r == nil || r.ID() != b.meta.Remote {
		return nil, ErrRemoteUnavailable
	}
	return r, nil
}
func (s syncRun) mergeBase(ctx context.Context, b *received, a, other Hash32) (Hash32, error) {
	for {
		base, err := merge.Base(b, a, other)
		var missing *MissingChunksError
		if !errors.As(err, &missing) {
			return base, err
		}
		r, err := s.origin(b)
		if err != nil {
			return Hash32{}, err
		}
		for _, h := range missing.Hashes {
			if _, err = b.receive(ctx, r, h); err != nil {
				return Hash32{}, err
			}
		}
	}
}
func (s syncRun) fillLocal(ctx context.Context, b *received, head Hash32) error {
	r, _ := s.origin(b)
	return b.download(ctx, r, head, fillMissing, s.opts.Concurrency, protocol.HistoryHint{})
}

type remoteHistory struct {
	*received
	ctx    context.Context
	remote Remote
}

func (r remoteHistory) Borrow(h Hash32) (chunk.View, error) {
	v, err := r.receive(r.ctx, r.remote, h)
	if err == nil && v.Kind() != chunk.Commit {
		return nil, ErrCorruptChunk
	}
	return v, err
}

func (s syncRun) ancestor(ctx context.Context, b *received, want, head Hash32) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return graph.Ancestor(remoteHistory{b, ctx, s.r}, want, head)
}
func (b *received) Parent(h Hash32, v chunk.View, i int) (Hash32, error) {
	p := v.Parent(i)
	if b.meta.Cut(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
		return Hash32{}, ErrHistoryBoundary
	}
	return p, nil
}
func (s syncRun) current(g *generation) error {
	now, err := s.db.active()
	if err != nil {
		return err
	}
	if now != g {
		return errChanged
	}
	return nil
}
func (s syncRun) install(ctx context.Context, g *generation, b *received, res SyncResult, next Hash32, metadataOnly bool) error {
	if err := s.db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer s.db.writer.Unlock()
	if err := s.current(g); err != nil {
		return err
	}
	stage, err := b.stage()
	if err != nil {
		return err
	}
	if !metadataOnly {
		if err := pruneResolvedConflicts(ctx, stage, s.branch, next); err != nil {
			return err
		}
		if s.opts.Mode == SyncPartial && b.meta.Remote == s.r.ID() {
			s.db.bind(s.r)
		}
	}
	if metadataOnly || next == res.LocalHead {
		return baseCause(s.db.persistMode(ctx, g, stage, g.store.Refs, g.names, DurabilityFull, Hash32{}, nil, nil))
	}
	return s.db.publishBranch(ctx, g, stage, s.branch, next, DurabilityFull, Hash32{})
}
func (s syncRun) saveConflict(ctx context.Context, g *generation, b *received, res SyncResult) error {
	c := ConflictHeads{s.r.ID(), s.branch, res.LocalHead, *res.Remote.Commit}
	b.meta.Set(c.key(), "")
	stage, err := b.stage()
	if err != nil {
		return err
	}
	return baseCause(s.db.persistMode(ctx, g, stage, g.store.Refs, g.names, DurabilityFull, Hash32{}, nil, nil))
}
func (s syncRun) protect(ctx context.Context, g *generation, b *received, res SyncResult) error {
	if err := s.db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer s.db.writer.Unlock()
	if err := s.current(g); err != nil {
		return err
	}
	return s.saveConflict(ctx, g, b, res)
}

func (s syncRun) send(ctx context.Context, g *generation, res SyncResult) (SyncResult, error) {
	if !g.store.FullyVerified() {
		if err := graph.NewCache().Verify(contextReader{ctx, g.store}, res.LocalHead, g.store.Meta.Skip); err != nil {
			return res, publicationGraphError(err)
		}
	}
	proof, err := s.upload(ctx, g, res)
	if err != nil {
		return res, err
	}
	var nonce [16]byte
	for nonce == ([16]byte{}) {
		if _, err := rand.Read(nonce[:]); err != nil {
			return res, err
		}
	}
	val := append([]byte(nil), res.LocalHead[:]...)
	val = append(val, nonce[:]...)
	val = binary.LittleEndian.AppendUint16(val, uint16(len(res.Remote.ETag)))
	val = append(val, res.Remote.ETag...)
	b := newReceived(g.store)
	b.meta.Set(s.key, string(val))
	if err := s.install(ctx, g, b, res, res.LocalHead, true); err != nil {
		return res, err
	}
	casCtx, offered := protocol.DiscoverHistory(ctx, s.r.ID(), s.branch)
	state, err := s.cas(casCtx, string(val), proof)
	if err == nil {
		res.Remote = state
		if put := offered().Put; put != nil && state.Commit != nil && *state.Commit == res.LocalHead {
			writeHistoryHint(ctx, g.store, res.LocalHead, put)
		}
		if s.direction == exchange && s.opts.Mode == SyncFull && s.needsFetch(g.store.Flags) {
			return res, errChanged
		}
	}
	return res, err
}
func (s syncRun) clear(ctx context.Context, value string) error {
	if err := s.db.writer.lockContext(ctx); err != nil {
		return err
	}
	defer s.db.writer.Unlock()
	g, err := s.db.active()
	if err != nil {
		return err
	}
	if v, ok := g.store.Meta.Get(s.key); !ok || v != value {
		return errChanged
	}
	e := storage.EditMeta(g.store.Meta)
	e.Delete(s.key)
	stage := &storage.Stage{Base: g.store, Meta: e}
	if err := pruneResolvedConflicts(ctx, stage, s.branch, g.names[s.branch]); err != nil {
		return err
	}
	return baseCause(s.db.persistMode(ctx, g, stage, g.store.Refs, g.names, DurabilityFull, Hash32{}, nil, nil))
}
func pendingUpdate(value string) RefUpdate {
	h := Hash32([]byte(value))
	return RefUpdate{ExpectedETag: value[50:], NextCommit: &h, Version: hex.EncodeToString([]byte(value[32:48]))}
}
func (s syncRun) cas(ctx context.Context, value string, proof *protocol.VerifiedCAS) (RefState, error) {
	u := pendingUpdate(value)
	if proof != nil {
		proof.Version = u.Version
	}
	casCtx, cancel := context.WithCancel(ctx)
	state, err := s.r.CompareAndSwapRef(protocol.WithVerifiedCAS(casCtx, proof), s.branch, u)
	cancel()
	if err == nil {
		if state.Version != u.Version || !protocol.Equal(state.Commit, u.NextCommit) || !protocol.ValidTag(state.ETag) {
			return state, &SyncOutcomeUnknownError{u.Version, protocol.ErrProtocol}
		}
		return state, s.clear(ctx, value)
	}
	var status protocol.StatusError
	rejected := errors.Is(err, ErrCorruptChunk) || errors.Is(err, ErrRemoteChunkMissing) || errors.As(err, &status) && status >= 400 && status < 500 && status != 429
	if errors.Is(err, ErrRefConflict) || rejected {
		if e := s.clear(ctx, value); e != nil {
			return state, e
		}
		return state, err
	}
	return s.reconcile(ctx, value)
}

func (s syncRun) publishedAncestor(ctx context.Context, candidate, head Hash32) (bool, error) {
	g, err := s.db.acquire()
	if err != nil {
		return false, err
	}
	defer g.release()
	return s.ancestor(ctx, newReceived(g.store), candidate, head)
}

func (s syncRun) reconcile(ctx context.Context, value string) (RefState, error) {
	ctx = protocol.WithVerifiedCAS(ctx, nil)
	u := pendingUpdate(value)
	var state RefState
	var err error
	for i := 0; i <= s.opts.MaxRetries; i++ {
		if ctx.Err() != nil {
			err = ctx.Err()
			break
		}
		state, err = s.ref(ctx)
		if err == nil {
			if protocol.Equal(state.Commit, u.NextCommit) {
				return state, s.clear(ctx, value)
			}
			if state.ETag != u.ExpectedETag {
				if state.Commit != nil {
					found, e := s.publishedAncestor(ctx, *u.NextCommit, *state.Commit)
					if e == nil && found {
						return state, s.clear(ctx, value)
					}
					err = e
				}
				break
			}
			if s.direction == pull {
				break
			}
			state, err = s.r.CompareAndSwapRef(ctx, s.branch, u)
			if err == nil && protocol.ValidTag(state.ETag) && state.Version == u.Version && protocol.Equal(state.Commit, u.NextCommit) {
				return state, s.clear(ctx, value)
			}
		}
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-time.After(time.Duration(1<<min(i, 6)) * time.Millisecond):
		}
	}
	return state, &SyncOutcomeUnknownError{u.Version, err}
}
func (s syncRun) upload(ctx context.Context, g *generation, res SyncResult) (*protocol.VerifiedCAS, error) {
	// An observed immutable remote closure proves all its shared subtrees are present.
	var proof *protocol.VerifiedCAS
	if g.store.Flags&1 == 0 {
		proof = &protocol.VerifiedCAS{RemoteID: s.r.ID(), Branch: s.branch, ExpectedETag: res.Remote.ETag, NextCommit: res.LocalHead}
	}
	base := uploadBase{known: make(map[Hash32]bool)}
	if res.Remote.Commit != nil {
		head := *res.Remote.Commit
		if proof != nil {
			proof.HasExpectedCommit = true
			proof.ExpectedCommit = head
		}
		if err := base.prepare(ctx, g.store, head, res.LocalHead); err != nil {
			return nil, err
		}
	}
	// Seek only paths overlapping a new node's maximum key in the known base.
	shared := func(h Hash32, v chunk.View) bool {
		if v.Kind() != chunk.Leaf && v.Kind() != chunk.Internal {
			return false
		}
		for _, root := range base.roots {
			for root != (Hash32{}) {
				if root == h {
					return true
				}
				prior, err := g.store.Lookup(root)
				if err != nil || prior.Kind() != chunk.Internal || prior.Level() <= v.Level() {
					break
				}
				i := prior.LowerBound(v.Key(v.Len() - 1))
				if i == prior.Len() {
					break
				}
				root = prior.Item(i).Hash
			}
		}
		return false
	}
	batch := newReceived(g.store)
	var order []Hash32
	seen := make(map[Hash32]bool)
	var walk func(Hash32) error
	walk = func(h Hash32) error {
		if base.known[h] || seen[h] {
			return nil
		}
		seen[h] = true
		if err := ctx.Err(); err != nil {
			return err
		}
		v, err := batch.Borrow(h)
		alreadyStored := false
		if err != nil {
			if !batch.meta.Target(h) {
				return err
			}
			absent, e := s.r.MissingChunks(ctx, []Hash32{h})
			if e != nil {
				return e
			}
			alreadyStored = len(absent) == 0
			origin := g.origin
			if origin == nil {
				origin = s.db.source()
			}
			if alreadyStored {
				origin = s.r
			} else if origin == nil || origin.ID() != batch.meta.Remote {
				return ErrRemoteUnavailable
			}
			raw, e := origin.GetChunk(ctx, h)
			if e != nil {
				return e
			}
			if e = protocol.ValidateChunk(h, raw); e != nil {
				return e
			}
			v = raw
			if e = batch.addContext(ctx, h, v, batch.meta.Remote); e != nil {
				return e
			}
		}
		if shared(h, v) {
			return nil
		}
		for e, child := range v.Edges(h) {
			if e.Role == chunk.BlobRole && sharedBlob(g.store, base.roots, v.Key(int(e.Slot)), child) {
				continue
			}
			if batch.meta.Cut(e, child) {
				proof = nil
				if base.known[child] {
					continue
				}
				absent, err := s.r.MissingChunks(ctx, []Hash32{child})
				if err != nil {
					return err
				}
				if len(absent) > 0 {
					return ErrHistoryBoundary
				}
				continue
			}
			if err = walk(child); err != nil {
				return err
			}
		}
		if proof != nil && g.store.Flags&2 != 0 && v.Kind() == chunk.Commit && v.Len() == 2 {
			p0, err := batch.Borrow(v.Parent(0))
			if err != nil {
				return err
			}
			p1, err := batch.Borrow(v.Parent(1))
			if err != nil {
				return err
			}
			if p0.SchemaHash() != p1.SchemaHash() {
				proof = nil
			}
		}
		if !alreadyStored {
			order = append(order, h)
		}
		return nil
	}
	if err := walk(res.LocalHead); err != nil {
		return nil, err
	}
	if len(batch.chunks) > 0 {
		if err := batch.verifyContext(ctx, res.LocalHead); err != nil {
			return nil, err
		}
	}
	for ids := range slices.Chunk(order, 1000) {
		missing, err := s.r.MissingChunks(ctx, ids)
		if err != nil {
			return nil, err
		}
		if len(missing) > len(ids) {
			return nil, protocol.ErrProtocol
		}
		items := make([]chunk.View, len(missing))
		pos := 0
		for i, h := range missing {
			skip := slices.Index(ids[pos:], h)
			if skip < 0 {
				return nil, protocol.ErrProtocol
			}
			if proof != nil {
				proof.VerifyOnly = append(proof.VerifyOnly, ids[pos:pos+skip]...)
			}
			pos += skip + 1
			items[i], err = batch.Borrow(h)
			if err != nil {
				return nil, err
			}
		}
		var receipts []protocol.PutReceipt
		if proof != nil {
			proof.VerifyOnly = append(proof.VerifyOnly, ids[pos:]...)
			receipts = make([]protocol.PutReceipt, len(items))
		}
		err = protocol.Parallel(ctx, len(items), s.opts.Concurrency, func(ctx context.Context, i int) error {
			if receipts != nil {
				ctx = receipts[i].Context(ctx, missing[i])
			}
			return s.r.PutChunk(ctx, missing[i], items[i])
		})
		if err != nil {
			return nil, err
		}
		for i := range receipts {
			if !proof.Accept(&receipts[i]) {
				proof = nil
				break
			}
		}
	}
	return proof, nil
}

func sharedBlob(store *storage.Store, roots []Hash32, key []byte, blob Hash32) bool {
	for _, h := range roots {
		for h != (Hash32{}) {
			v, err := store.Lookup(h)
			if err != nil || v.Kind() != chunk.Internal && v.Kind() != chunk.Leaf {
				break
			}
			i := v.LowerBound(key)
			if i == v.Len() {
				break
			}
			item := v.Item(i)
			if v.Kind() == chunk.Leaf {
				if bytes.Equal(item.Key, key) && item.Hash == blob {
					return true
				}
				break
			}
			h = item.Hash
		}
	}
	return false
}
