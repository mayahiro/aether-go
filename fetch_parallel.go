package aether

import (
	"context"
	"sync"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
)

const (
	hintTriggerDepth     = 3
	maxHintCalls         = 8
	maxHintPrefetchBytes = 2 << 20
)

type fetchJob struct {
	hash        Hash32
	chain, page int
	speculative bool
}

type fetchResult struct {
	job  fetchJob
	view chunk.View
	err  error
}

type fetchQueue struct {
	jobs  []fetchJob
	first int
}

func (q *fetchQueue) push(j fetchJob) { q.jobs = append(q.jobs, j) }

func (q *fetchQueue) pop() (fetchJob, bool) {
	if len(q.jobs) == 0 {
		return fetchJob{}, false
	}
	j := q.jobs[q.first]
	q.first++
	if q.first == len(q.jobs) {
		q.jobs = q.jobs[:0]
		q.first = 0
	}
	return j, true
}

type parallelFetch struct {
	*graphFetch
	commits, data   fetchQueue
	outstanding     int
	hint            protocol.HistoryHint
	calls           int
	tail            Hash32
	candidates      []Hash32
	remoteCommits   map[Hash32]bool
	speculating     map[Hash32]fetchJob
	prefetched      map[Hash32]chunk.View
	prefetchedBytes int
}

func (f *parallelFetch) discover(j fetchJob) error {
	f.calls++
	key := f.head
	if f.calls > 1 {
		key = j.hash
	}
	ctx, cancel := context.WithTimeout(f.ctx, protocol.HintTimeout)
	ancestors, ok := f.hint.Get(ctx, key)
	cancel()
	f.tail = Hash32{}
	if !ok || len(ancestors) == 0 || len(ancestors) > protocol.MaxHintAncestors {
		return f.ctx.Err()
	}
	for _, h := range ancestors {
		if f.remoteCommits[h] {
			continue
		}
		_, local, err := f.lookupLocal(f.ctx, h)
		if err != nil {
			if f.ctx.Err() != nil {
				return f.ctx.Err()
			}
			return nil
		}
		if local {
			return nil
		}
		if !f.seen[h] {
			f.candidates = append(f.candidates, h)
		}
	}
	if len(ancestors) == protocol.MaxHintAncestors {
		f.tail = ancestors[len(ancestors)-1]
	}
	return nil
}

func (f *parallelFetch) visit(j fetchJob, v chunk.View, remote bool) error {
	if remote {
		if err := f.store(j.hash, v); err != nil {
			return err
		}
		if f.hint.Get != nil && v.Kind() == chunk.Commit {
			f.remoteCommits[j.hash] = true
			if j.chain >= hintTriggerDepth && j.page == f.calls && f.calls < maxHintCalls {
				if err := f.discover(j); err != nil {
					return err
				}
			}
		}
	} else {
		j.chain = 0
	}
	if j.hash == f.tail {
		j.chain, j.page = 0, f.calls
	}
	f.outstanding--
	f.expand(j.hash, v, func(h Hash32, parent bool) {
		f.outstanding++
		if parent {
			f.commits.push(fetchJob{hash: h, chain: j.chain + 1, page: j.page})
		} else {
			f.data.push(fetchJob{hash: h})
		}
	})
	return nil
}

func (f *parallelFetch) next(limit int) (fetchJob, bool) {
	if j, ok := f.commits.pop(); ok {
		return j, true
	}
	for len(f.candidates) > 0 && len(f.speculating) < limit-1 && f.prefetchedBytes+(len(f.speculating)+1)*chunk.MaxCommitBytes <= maxHintPrefetchBytes {
		h := f.candidates[0]
		f.candidates = f.candidates[1:]
		if _, pending := f.speculating[h]; !pending && !f.seen[h] && f.prefetched[h] == nil {
			f.speculating[h] = fetchJob{}
			return fetchJob{hash: h, speculative: true}, true
		}
	}
	return f.data.pop()
}

func (f *parallelFetch) prepare(j fetchJob) (bool, error) {
	if j.speculative {
		return true, nil
	}
	v, err := f.local(j.hash)
	if err != nil {
		return false, err
	}
	if v != nil {
		return false, f.visit(j, v, false)
	}
	if v = f.prefetched[j.hash]; v != nil {
		delete(f.prefetched, j.hash)
		f.prefetchedBytes -= len(v)
		return false, f.visit(j, v, true)
	}
	if _, pending := f.speculating[j.hash]; pending {
		f.speculating[j.hash] = j
		return false, nil
	}
	return true, nil
}

func (f *parallelFetch) finish(result fetchResult) error {
	j, v := result.job, result.view
	if !j.speculative {
		if result.err != nil {
			return result.err
		}
		return f.visit(j, v, true)
	}
	need := f.speculating[j.hash]
	delete(f.speculating, j.hash)
	if result.err == nil && v.Kind() == chunk.Commit {
		if need.hash != (Hash32{}) {
			return f.visit(need, v, true)
		}
		f.prefetched[j.hash] = v
		f.prefetchedBytes += len(v)
	} else if need.hash != (Hash32{}) {
		f.commits.push(need)
	}
	return nil
}

func (f *graphFetch) fetchParallel(limit int, hint protocol.HistoryHint) error {
	p := parallelFetch{graphFetch: f, outstanding: 1}
	if hint.Get != nil && (f.depth == fetchGraph || f.depth == restoreGraph) {
		p.hint = hint
		p.remoteCommits = make(map[Hash32]bool)
		p.speculating = make(map[Hash32]fetchJob)
		p.prefetched = make(map[Hash32]chunk.View)
	}
	p.commits.push(fetchJob{hash: f.head})
	ctx, cancel := context.WithCancel(f.ctx)
	jobs := make(chan fetchJob)
	results := make(chan fetchResult)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		close(jobs)
		wg.Wait()
	}()
	worker := func() {
		for j := range jobs {
			readCtx := ctx
			var stop context.CancelFunc
			if j.speculative {
				readCtx, stop = protocol.HintChunkContext(ctx)
			}
			v, err := readRemoteChunk(readCtx, f.remote, j.hash)
			if stop != nil {
				stop()
			}
			select {
			case results <- fetchResult{j, v, err}:
			case <-ctx.Done():
				return
			}
		}
	}
	workers, inFlight := 0, 0
	for p.outstanding > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if inFlight < limit {
			if j, ok := p.next(limit); ok {
				send, err := p.prepare(j)
				if err != nil {
					return err
				}
				if send {
					if workers == inFlight {
						wg.Go(worker)
						workers++
					}
					jobs <- j
					inFlight++
				}
				continue
			}
		}
		select {
		case r := <-results:
			inFlight--
			if err := p.finish(r); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}
