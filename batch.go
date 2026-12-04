package aether

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
)

// ErrInvalidBatchOptions indicates a negative batch size or delay, or a nil callback.
var ErrInvalidBatchOptions = errors.New("aether: invalid batch options")

type batchQueue struct {
	mu       sync.Mutex
	workers  sync.WaitGroup
	branches map[string]*branchBatch
	size     int
	delay    time.Duration
}

type branchBatch struct {
	pending []*batchCall
	ready   chan struct{}
}
type batchCall struct {
	ctx     context.Context
	fn      func(WriteTx) error
	done    chan struct{}
	started bool
	result  batchResult
}
type batchResult struct {
	hash             Hash32
	err              error
	panicValue       any
	panicked, goexit bool
}

// Batch groups concurrent callbacks on one branch into a single commit. Write idempotent
// callbacks because a callback failure or panic before publication can cause one individual retry.
// A single callback runs once. A panic or runtime.Goexit is propagated to its caller.
// ErrCommitUnknown returns the same candidate to the group.
// Cancellation withdraws queued work. Once execution starts, wait for the definitive result.
// As with Update, callbacks must not reenter a writer or Close.
func (db *DB) Batch(ctx context.Context, branch string, fn func(WriteTx) error) (Hash32, error) {
	if fn == nil {
		return Hash32{}, ErrInvalidBatchOptions
	}
	if !chunk.ValidName([]byte(branch)) {
		return Hash32{}, ErrInvalidBranchName
	}
	if err := ctx.Err(); err != nil {
		return Hash32{}, err
	}
	q := &db.batches
	call := &batchCall{ctx: ctx, fn: fn, done: make(chan struct{})}
	q.mu.Lock()
	if _, err := db.active(); err != nil {
		q.mu.Unlock()
		return Hash32{}, err
	}
	if q.branches == nil {
		q.branches = make(map[string]*branchBatch)
	}
	b := q.branches[branch]
	if b == nil {
		b = &branchBatch{ready: make(chan struct{}, 1)}
		q.branches[branch] = b
		q.workers.Add(1)
		go db.serveBatch(branch, b, time.Now().Add(q.delay))
	}
	b.pending = append(b.pending, call)
	if len(b.pending) == q.size {
		b.wake()
	}
	q.mu.Unlock()
	select {
	case <-call.done:
	case <-ctx.Done():
		if q.withdraw(b, call) {
			return Hash32{}, ctx.Err()
		}
		<-call.done
	case <-db.life.Done():
		if q.withdraw(b, call) {
			return Hash32{}, ErrClosed
		}
		<-call.done
	}
	if call.result.goexit {
		runtime.Goexit()
	}
	if call.result.panicked {
		panic(call.result.panicValue)
	}
	return call.result.hash, call.result.err
}

func (b *branchBatch) wake() {
	select {
	case b.ready <- struct{}{}:
	default:
	}
}

func (q *batchQueue) withdraw(b *branchBatch, c *batchCall) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.started {
		return false
	}
	i := slices.Index(b.pending, c)
	if i < 0 {
		return false
	}
	b.pending = slices.Delete(b.pending, i, i+1)
	if len(b.pending) == 0 {
		b.wake()
	}
	return true
}

func (db *DB) serveBatch(branch string, b *branchBatch, deadline time.Time) {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-b.ready:
	case <-timer.C:
	case <-db.life.Done():
	}
	db.drainBatch(branch, b, nil)
}

func (db *DB) drainBatch(branch string, b *branchBatch, rescue []*batchCall) {
	q := &db.batches
	defer q.workers.Done()
	if len(rescue) > 0 {
		db.runBatchGroup(branch, b, rescue)
	}
	for {
		q.mu.Lock()
		if len(b.pending) == 0 {
			delete(q.branches, branch)
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
		db.runBatchGroup(branch, b, nil)
	}
}

func (db *DB) takeBatch(b *branchBatch, err error) []*batchCall {
	q := &db.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	n := min(len(b.pending), q.size)
	group := b.pending[:n:n]
	b.pending = b.pending[n:]
	live := group[:0]
	for _, c := range group {
		c.started = true
		cause := err
		if cause == nil {
			cause = c.ctx.Err()
		}
		if cause != nil {
			c.finish(batchResult{err: cause})
		} else {
			live = append(live, c)
		}
	}
	return live
}

func (c *batchCall) finish(result batchResult) {
	c.result = result
	close(c.done)
}

func invokeBatch(fn func(WriteTx) error, tx WriteTx) (err error, panicValue any, panicked bool) {
	completed := false
	defer func() {
		if !completed {
			panicked = true
			panicValue = recover()
		}
	}()
	err = fn(tx)
	completed = true
	return
}

var errRetryBatch = errors.New("aether: retry individual batch callbacks")

func (db *DB) runBatchGroup(branch string, b *branchBatch, rescue []*batchCall) {
	if rescue != nil {
		db.writer.Lock()
	} else if db.writer.lockContext(db.life) != nil {
		db.takeBatch(b, ErrClosed)
		return
	}
	defer db.writer.Unlock()

	calls := rescue
	if rescue == nil {
		_, err := db.active()
		calls = db.takeBatch(b, err)
	}
	var active *batchCall
	remaining := calls
	defer func() {
		if active == nil {
			return
		}
		active.finish(batchResult{goexit: true})
		var next []*batchCall
		for _, c := range remaining {
			if c != active {
				next = append(next, c)
			}
		}
		q := &db.batches
		q.mu.Lock()
		defer q.mu.Unlock()
		if len(next) == 0 && len(b.pending) == 0 {
			delete(q.branches, branch)
			return
		}
		q.workers.Add(1)
		go db.drainBatch(branch, b, next)
	}()

	if rescue == nil && len(calls) > 1 {
		retry := false
		hash, err := db.updateLocked(db.current.Load(), branch, func(tx WriteTx) error {
			t := tx.(*transaction)
			for _, c := range calls {
				before, hadSchema := t.schemaHash, t.schemaRaw != nil
				active = c
				err, _, panicked := invokeBatch(c.fn, tx)
				active = nil
				if err != nil || panicked || hadSchema && before != t.schemaHash {
					retry = true
					return errRetryBatch
				}
			}
			return nil
		})
		if !retry {
			for _, c := range calls {
				c.finish(batchResult{hash: hash, err: err})
			}
			return
		}
	}
	for i, c := range calls {
		if db.recovery.Load() {
			c.finish(batchResult{err: ErrNeedsRecovery})
			continue
		}
		remaining = calls[i+1:]
		var result batchResult
		result.hash, result.err = db.updateLocked(db.current.Load(), branch, func(tx WriteTx) error {
			active = c
			err, p, panicked := invokeBatch(c.fn, tx)
			active = nil
			if panicked {
				result.panicValue, result.panicked = p, true
				return errRetryBatch
			}
			return err
		})
		c.finish(result)
	}
}
