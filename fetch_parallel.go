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
	hintGet     bool
}

type fetchResult struct {
	job       fetchJob
	view      chunk.View
	err       error
	ancestors []Hash32
	hintOK    bool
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
	pendingHint     Hash32
	hintInFlight    bool
	tail            map[Hash32]int
	candidateFirst  int
	candidates      []Hash32
	remoteCommits   map[Hash32]bool
	speculating     map[Hash32]fetchJob
	prefetched      map[Hash32]chunk.View
	prefetchedBytes int
}

func (f *parallelFetch) requestHint(key Hash32) {
	if f.calls == 0 {
		key = f.head
	}
	f.calls++
	f.pendingHint = key
	f.hintInFlight = true
	clear(f.tail)
}

func (f *parallelFetch) resumePage(h Hash32, chain int) {
	if f.hintInFlight {
		return
	}
	if !f.remoteCommits[h] {
		f.tail[h] = max(f.tail[h], chain)
		return
	}
	if chain == hintTriggerDepth {
		f.requestHint(h)
		return
	}
	v := f.chunks[h]
	for slot := range v.Len() {
		parent := v.Parent(slot)
		if !f.meta.Cut(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(slot)}, parent) {
			f.resumePage(parent, chain+1)
		}
	}
}

func (f *parallelFetch) acceptHint(ancestors []Hash32, ok bool) error {
	f.hintInFlight = false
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
	if len(ancestors) == protocol.MaxHintAncestors && f.calls < maxHintCalls {
		f.resumePage(ancestors[len(ancestors)-1], 0)
	}
	return nil
}

func (f *parallelFetch) visit(j fetchJob, v chunk.View, remote bool) error {
	if chain, ok := f.tail[j.hash]; ok {
		j.chain, j.page = chain, f.calls
		delete(f.tail, j.hash)
	}
	if remote {
		if err := f.store(j.hash, v); err != nil {
			return err
		}
		if f.hint.Get != nil && v.Kind() == chunk.Commit {
			f.remoteCommits[j.hash] = true
			if j.chain >= hintTriggerDepth && j.page == f.calls && f.calls < maxHintCalls && !f.hintInFlight {
				f.requestHint(j.hash)
			}
		}
	} else {
		j.chain = 0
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
	if f.pendingHint != (Hash32{}) && len(f.speculating) < limit-1 {
		key := f.pendingHint
		f.pendingHint = Hash32{}
		return fetchJob{hash: key, hintGet: true}, true
	}
	if j, ok := f.commits.pop(); ok {
		return j, true
	}
	speculativeLimit := limit - 1
	if f.hintInFlight {
		speculativeLimit--
	}
	for len(f.candidates) > 0 && len(f.speculating) < speculativeLimit && f.prefetchedBytes+(len(f.speculating)+1)*chunk.MaxCommitBytes <= maxHintPrefetchBytes {
		h := f.candidates[f.candidateFirst]
		f.candidateFirst++
		if f.candidateFirst == len(f.candidates) {
			f.candidates = f.candidates[:0]
			f.candidateFirst = 0
		}
		if _, pending := f.speculating[h]; !pending && !f.seen[h] && f.prefetched[h] == nil {
			f.speculating[h] = fetchJob{}
			return fetchJob{hash: h, speculative: true}, true
		}
	}
	return f.data.pop()
}

func (f *parallelFetch) prepare(j fetchJob) (bool, error) {
	if j.speculative || j.hintGet {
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
	if j.hintGet {
		return f.acceptHint(result.ancestors, result.hintOK)
	}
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

func (f *parallelFetch) read(ctx context.Context, j fetchJob) fetchResult {
	r := fetchResult{job: j}
	if j.hintGet {
		hintCtx, cancel := context.WithTimeout(ctx, protocol.HintTimeout)
		defer cancel()
		r.ancestors, r.hintOK = f.hint.Get(hintCtx, j.hash)
	} else {
		if j.speculative {
			ctx = protocol.HintChunkContext(ctx)
		}
		r.view, r.err = readRemoteChunk(ctx, f.remote, j.hash)
	}
	return r
}

func (f *graphFetch) fetchParallel(limit int, hint protocol.HistoryHint) error {
	p := parallelFetch{graphFetch: f, outstanding: 1}
	if hint.Get != nil && (f.depth == fetchGraph || f.depth == restoreGraph) {
		p.hint = hint
		p.tail = make(map[Hash32]int)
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
			result := p.read(ctx, j)
			select {
			case results <- result:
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
