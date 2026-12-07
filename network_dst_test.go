package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/protocol"
)

type scheduleCounts struct {
	scenarios, rounds, writes, offline, throttled, unavailable, lost, duplicates, delayed, casConflicts, reopenedPairs int
	corrupt                                                                                                            atomic.Int64
}
type scheduledRemote struct {
	counts *scheduleCounts
	*dst.Remote
	fault      int
	cancel     context.CancelFunc
	interleave func()
}

func (r scheduledRemote) GetRef(ctx context.Context, n string) (RefState, error) {
	switch r.fault {
	case 1:
		r.counts.offline++
		return RefState{}, ErrRemoteUnavailable
	case 2:
		r.counts.throttled++
		return RefState{}, protocol.StatusError(429)
	case 3:
		r.counts.unavailable++
		return RefState{}, protocol.StatusError(503)
	}
	return r.Remote.GetRef(ctx, n)
}
func (r scheduledRemote) GetChunk(ctx context.Context, h Hash32) ([]byte, error) {
	p, e := r.Remote.GetChunk(ctx, h)
	if r.fault == 4 && e == nil {
		r.counts.corrupt.Add(1)
		p[len(p)-1] ^= 1
	}
	return p, e
}
func (r scheduledRemote) CompareAndSwapRef(ctx context.Context, n string, u RefUpdate) (RefState, error) {
	if r.interleave != nil {
		r.counts.delayed++
		r.interleave()
	}
	state, err := r.Remote.CompareAndSwapRef(ctx, n, u)
	if errors.Is(err, ErrRefConflict) {
		r.counts.casConflicts++
	}
	if err == nil {
		switch r.fault {
		case 5:
			r.counts.lost++
			r.cancel()
			return RefState{}, errors.New("response lost")
		case 6:
			r.counts.duplicates++
			return r.Remote.CompareAndSwapRef(ctx, n, u)
		}
	}
	return state, err
}
func TestNetworkSchedules(t *testing.T) {
	var counts scheduleCounts
	for seed := range 1000 {
		t.Run(fmt.Sprintf("%04d", seed), func(t *testing.T) { counts.scenarios++; networkScenario(t, seed, &counts) })
	}
	t.Logf("scheduled events %+v", &counts)
	if counts.scenarios == 1000 && (counts.rounds != 500000 || counts.reopenedPairs == 0 || counts.writes == 0 || counts.offline == 0 || counts.throttled == 0 || counts.unavailable == 0 || counts.corrupt.Load() == 0 || counts.lost == 0 || counts.duplicates == 0 || counts.delayed == 0 || counts.casConflicts == 0) {
		t.Fatal("incomplete schedule coverage")
	}
}
func networkScenario(t *testing.T, seed int, counts *scheduleCounts) {
	rng := rand.New(rand.NewSource(int64(seed)))
	n := 3 + seed%3
	fs := dst.New(int64(seed))
	clock := &dst.Clock{Time: 123}
	store := dst.NewRemote()
	ctx := context.Background()
	nodes := make([]*DB, n)
	open := func(i int) *DB {
		d, e := Open(fmt.Sprint(i), &Options{FS: fs, Clock: clock})
		requireOK(t, e)
		return d
	}
	for i := range nodes {
		nodes[i] = open(i)
	}
	defer func() {
		for _, d := range nodes {
			requireOK(t, d.Close())
		}
	}()
	initial := seedTable(t, nodes[0])
	_, err := nodes[0].Push(ctx, store, "main", SyncOptions{})
	requireOK(t, err)
	for _, d := range nodes[1:] {
		_, err = d.Pull(ctx, store, "main", SyncOptions{})
		requireOK(t, err)
	}
	model := historyModel{initial: {rows: map[string][]byte{}, stamp: 123}}
	baseView, _ := nodes[0].current.Load().store.Borrow(initial)
	table, sh := baseView.TableRoot(), baseView.SchemaHash()
	verified := func(d *DB, h Hash32, rows map[string][]byte, parents ...Hash32) {
		t.Helper()
		p, e := d.current.Load().store.Borrow(h)
		requireOK(t, e)
		if p.Kind() != chunk.Commit || p.Root() != (oracle{}).tree(orderedRows(rows)) || p.TableRoot() != table || p.SchemaHash() != sh || p.Len() != len(parents) {
			t.Fatalf("seed=%d wrong roots or parent count at %x", seed, h)
		}
		for i, parent := range parents {
			if p.Parent(i) != parent {
				t.Fatal("parent order", seed, i)
			}
		}
		model[h] = modelVersion{rows, p.TimestampNS(), parents}
	}
	published := map[Hash32]bool{initial: true}
	store.AfterCAS = func() error {
		state, e := store.GetRef(ctx, "main")
		if e == nil {
			published[*state.Commit] = true
		}
		return e
	}
	observe := func(d *DB, head, previous Hash32) {
		if head == previous {
			return
		}
		var chain []Hash32
		for tip := head; ; {
			if _, known := model[tip]; known {
				break
			}
			p, e := d.current.Load().store.Borrow(tip)
			requireOK(t, e)
			if p.Len() != 2 || !published[p.Parent(1)] {
				t.Fatal("unexpected merge parent")
			}
			chain = append(chain, tip)
			tip = p.Parent(0)
		}
		for j := len(chain) - 1; j >= 0; j-- {
			p, e := d.current.Load().store.Borrow(chain[j])
			requireOK(t, e)
			ours, theirs := p.Parent(0), p.Parent(1)
			if _, known := model[theirs]; !known {
				t.Fatal("unobserved remote merge")
			}
			b := model.base(ours, theirs)
			rows, _ := mergeModelRows(model[b].rows, model[ours].rows, model[theirs].rows, ResolveOurs)
			verified(d, chain[j], rows, ours, theirs)
		}
		if !model.ancestors(head)[previous] {
			t.Fatal("lost previous local tip")
		}
	}
	resolve := func(d *DB) {
		cs, e := d.Conflicts("main")
		requireOK(t, e)
		for len(cs) > 0 {
			ours, e := d.Head("main")
			requireOK(t, e)
			head, e := d.ResolveConflict(ctx, cs[0], WithResolver(ResolveOurs))
			requireOK(t, e)
			observe(d, head, ours)
			ancestors := model.ancestors(head)
			want := slices.DeleteFunc(cs, func(c ConflictHeads) bool {
				return ancestors[c.LocalHead] && ancestors[c.RemoteHead]
			})
			cs, e = d.Conflicts("main")
			requireOK(t, e)
			if !slices.Equal(cs, want) {
				t.Fatal("conflict retention diverged from history model", cs, want)
			}
		}
	}
	syncOne := func(d *DB, r Remote, c context.Context) {
		ours, _ := d.Head("main")
		_, e := d.Sync(c, r, "main", SyncOptions{MaxRetries: 1})
		now, _ := d.Head("main")
		observe(d, now, ours)
		if e != nil {
			var conflict *MergeConflictError
			var status protocol.StatusError
			if !errors.As(e, &conflict) && !errors.As(e, &status) && !errors.Is(e, ErrCorruptChunk) && !errors.Is(e, ErrRemoteUnavailable) && !errors.Is(e, ErrSyncOutcomeUnknown) && !errors.Is(e, context.Canceled) && !errors.Is(e, ErrRefConflict) {
				t.Fatal("sync", e)
			}
		}
	}
	writes := []Hash32{initial}
	for round := range 500 {
		counts.rounds++
		i := rng.Intn(n)
		d := nodes[i]
		clock.Time = int64(round + 125)
		switch {
		case round%41 == 0 || round%41 == 1:
			key := fmt.Sprintf("n%d", i)
			if round%3 != 0 {
				key = "shared"
			}
			v := []byte{byte(round >> 8), byte(round), byte(i)}
			ours, _ := d.Head("main")
			rows := maps.Clone(model[ours].rows)
			rows[key] = v
			head := mustPut(t, d, "main", key, v)
			verified(d, head, rows, ours)
			counts.writes++
			writes = append(writes, head)
		case round%73 == 2:
			_, e := d.Compact(ctx, RetentionPolicy{})
			requireOK(t, e)
			requireOK(t, d.Close())
			nodes[i] = open(i)
			cs, e := nodes[i].Conflicts("main")
			counts.reopenedPairs += len(cs)
			requireOK(t, e)
			for _, c := range cs {
				for _, tip := range []Hash32{c.LocalHead, c.RemoteHead} {
					s, e := nodes[i].SnapshotAt(tip)
					requireOK(t, e)
					requireOK(t, s.Close())
				}
			}
		case round%17 == 0:
			resolve(d)
		default:
			c, cancel := context.WithCancel(ctx)
			r := scheduledRemote{counts: counts, Remote: store, fault: rng.Intn(9), cancel: cancel}
			if r.fault == 7 {
				other := nodes[(i+1)%n]
				r.interleave = func() {
					before, _ := other.Head("main")
					_, _ = other.Push(ctx, store, "main", SyncOptions{Resolver: ResolveOurs})
					after, _ := other.Head("main")
					observe(other, after, before)
				}
			}
			syncOne(d, r, c)
			cancel()
		}
	}
	for range 3 {
		for _, d := range nodes {
			resolve(d)
			syncOne(d, store, ctx)
			resolve(d)
			syncOne(d, store, ctx)
		}
	}
	ref, e := store.GetRef(ctx, "main")
	requireOK(t, e)
	head := *ref.Commit
	ancestors := model.ancestors(head)
	for _, w := range writes {
		if !ancestors[w] {
			t.Fatalf("lost acknowledged write %x", w)
		}
	}
	for i, d := range nodes {
		cs, e := d.Conflicts("main")
		requireOK(t, e)
		h, _ := d.Head("main")
		if h != head || len(cs) != 0 {
			t.Fatal("node failed to converge", i)
		}
		g := d.current.Load()
		for id := range ancestors {
			p, e := g.store.Borrow(id)
			requireOK(t, e)
			if p.SchemaHash() != sh || p.TableRoot() != table || p.Root() != (oracle{}).tree(orderedRows(model[id].rows)) {
				t.Fatal("history content", i, id)
			}
		}
		e = d.View("main", func(s Snapshot) error {
			rows := map[string][]byte{}
			if e := s.Scan(nil, nil, func(e Entry) bool { rows[string(e.Key)] = e.Value; return true }); e != nil {
				return e
			}
			if !maps.EqualFunc(rows, model[head].rows, bytes.Equal) {
				t.Fatal("rows", i)
			}
			tab, e := s.Table(1)
			if e != nil {
				return e
			}
			v, ok, e := tab.Get([]byte("k"))
			if e == nil && ok {
				getters(t, v)
			} else {
				t.Fatal("table row", i, e)
			}
			return nil
		})
		requireOK(t, e)
	}
}
