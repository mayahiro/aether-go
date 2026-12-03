package aether

import (
	"context"
	"errors"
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
	hash       Hash32
	err        error
	panicValue any
}

// Batch groups concurrent callbacks on one branch into a single commit. Write idempotent
// callbacks because a callback failure or panic before publication can cause one individual retry.
// Each caller receives its own panic. ErrCommitUnknown returns the same candidate to the group.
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
	if call.result.panicValue != nil {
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
	q := &db.batches
	defer q.workers.Done()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-b.ready:
	case <-timer.C:
	case <-db.life.Done():
	}
	for {
		locked := db.writer.lockContext(db.life) == nil
		q.mu.Lock()
		var g *generation
		err := ErrClosed
		if locked {
			g, err = db.active()
		}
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
				c.result.err = cause
				close(c.done)
			} else {
				live = append(live, c)
			}
		}
		q.mu.Unlock()
		if len(live) > 0 {
			db.runBatch(g, branch, live)
		}
		if locked {
			db.writer.Unlock()
		}
		q.mu.Lock()
		if len(b.pending) == 0 {
			delete(q.branches, branch)
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
	}
}

func invokeBatch(fn func(WriteTx) error, tx WriteTx) (err error, panicked any) {
	defer func() { panicked = recover() }()
	err = fn(tx)
	return
}

var errRetryBatch = errors.New("aether: retry individual batch callbacks")

func (db *DB) runBatch(g *generation, branch string, calls []*batchCall) {
	var retry bool
	hash, err := db.updateLocked(g, branch, func(tx WriteTx) error {
		t := tx.(*transaction)
		for _, c := range calls {
			before := t.schemaHash
			previousSchema := t.schemaRaw != nil
			e, p := invokeBatch(c.fn, tx)
			if e != nil || p != nil || previousSchema && before != t.schemaHash {
				c.result.panicValue = p
				retry = true
				return errRetryBatch
			}
		}
		return nil
	})
	if !retry {
		for _, c := range calls {
			c.result = batchResult{hash: hash, err: err}
			close(c.done)
		}
		return
	}
	for _, c := range calls {
		if db.recovery.Load() {
			c.result.err = ErrNeedsRecovery
		} else {
			c.result.hash, c.result.err = db.updateLocked(db.current.Load(), branch, func(tx WriteTx) error {
				e, p := invokeBatch(c.fn, tx)
				if c.result.panicValue == nil {
					c.result.panicValue = p
				}
				if c.result.panicValue != nil {
					return errRetryBatch
				}
				return e
			})
		}
		close(c.done)
	}
}
