package graph

import (
	"context"
	"encoding/binary"
	"fmt"
	"github.com/mayahiro/aether-go/internal/record"
	"iter"
	"maps"
	"runtime"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
)

type boundaries map[chunk.Edge]Hash

func (m boundaries) Skip(e chunk.Edge, h Hash) bool    { return m.Missing(e, h) }
func (m boundaries) Missing(e chunk.Edge, h Hash) bool { x, ok := m[e]; return ok && x == h }
func (m boundaries) HasMissingRole(h Hash, role byte) bool {
	for e, x := range m {
		if x == h && e.Role == role {
			return true
		}
	}
	return false
}
func (m boundaries) Entries(prefix string) iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		rows := map[string]string{}
		for e, h := range m {
			key := append([]byte{2}, e.Owner[:]...)
			key = append(key, e.Role)
			key = binary.LittleEndian.AppendUint16(key, e.Slot)
			rows[string(key)] = string(h[:])
		}
		for _, k := range slices.Sorted(maps.Keys(rows)) {
			if !yield(k, rows[k]) {
				return
			}
		}
	}
}

type countingGraph struct {
	graphReader
	commits, reads int
}

func (r *countingGraph) Borrow(h Hash) (chunk.View, error) {
	r.reads++
	v, e := r.graphReader.Borrow(h)
	if e == nil && v.Kind() == chunk.Commit {
		r.commits++
	}
	return v, e
}
func historyShape(shape string, n int) (*countingGraph, boundaries, []Hash, int) {
	r := &countingGraph{graphReader: graphReader{}}
	m := boundaries{}
	var roots []Hash
	edges := 0
	for i := range n {
		h := Hash{1}
		binary.LittleEndian.PutUint32(h[1:], uint32(i))
		schema := h
		schema[0] = 2
		var parents []Hash
		if i > 0 && shape != "independent" {
			p := Hash{1}
			if shape == "staircase" {
				binary.LittleEndian.PutUint32(p[1:], uint32(i-1))
			}
			parents = []Hash{p}
			edges++
		}
		r.graphReader[h] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schema, int64(i), parents)
		m[chunk.Edge{Owner: h, Role: chunk.SchemaRole}] = schema
		roots = append(roots, h)
	}
	return r, m, roots, edges
}
func TestTrackerHistorySpace(t *testing.T) {
	for _, shape := range []string{"independent", "shared", "staircase"} {
		for _, reverse := range []bool{false, true} {
			r, m, roots, edges := historyShape(shape, 128)
			if reverse {
				slices.Reverse(roots)
			}
			tr := NewTracker()
			if err := tr.AddRoots(t.Context(), r, m, roots); err != nil {
				t.Fatal(err)
			}
			for e, h := range m {
				if _, ok := tr.directCommitOwners[h][e.Owner]; !ok {
					t.Fatal("missing waiter", e)
				}
			}
			n := 0
			for _, cs := range tr.childrenOf {
				n += len(cs)
			}
			if len(tr.isRoot) != 128 || len(tr.visitedCommits) != 128 || len(tr.directCommitOwners) != 128 || n != edges || r.commits != 128 {
				t.Fatal(shape, n, r.commits)
			}
			if err := tr.AddRoots(t.Context(), r, m, roots); err != nil || r.commits != 128 {
				t.Fatal("reread ancestors", err, r.commits)
			}
		}
	}
}
func BenchmarkTrackerHistory(b *testing.B) {
	for _, shape := range []string{"independent", "shared", "staircase"} {
		for _, n := range []int{64, 128, 256} {
			b.Run(fmt.Sprintf("%s/%d", shape, n), func(b *testing.B) {
				r, m, roots, _ := historyShape(shape, n)
				b.ReportAllocs()
				for b.Loop() {
					if e := NewTracker().AddRoots(b.Context(), r, m, roots); e != nil {
						b.Fatal(e)
					}
				}
			})
		}
	}
}
func TestTrackerLowerBoundAndKind(t *testing.T) {
	r := graphReader{}
	head, root, sub, first, last, prev := Hash{1}, Hash{2}, Hash{3}, Hash{4}, Hash{5}, Hash{6}
	r[head] = chunk.EncodeCommit(root, 1, nil)
	r[root] = chunk.EncodeTree(2, []chunk.Item{{Key: []byte("m"), Hash: prev, Count: 1}, {Key: []byte("z"), Hash: sub, Count: 3}})
	r[sub] = chunk.EncodeTree(1, []chunk.Item{{Key: []byte("t"), Hash: first, Count: 2}, {Key: []byte("z"), Hash: last, Count: 1}})
	m := boundaries{{Owner: root, Role: chunk.ChildRole}: prev, {Owner: sub, Role: chunk.ChildRole}: first, {Owner: sub, Role: chunk.ChildRole, Slot: 1}: last}
	for _, v := range []chunk.View{chunk.EncodeBlob(make([]byte, 3000)), chunk.EncodeTree(0, []chunk.Item{{Key: []byte("k")}, {Key: []byte("t")}})} {
		tr := NewTracker()
		if err := tr.AddRoots(t.Context(), r, m, []Hash{head}); err != nil {
			t.Fatal(err)
		}
		r[first] = v
		delete(m, chunk.Edge{Owner: sub, Role: chunk.ChildRole})
		got := tr.VerifyAdded(context.Background(), r, m, first, v)
		want := NewCache().Verify(r, head, m.Skip)
		if got != chunk.ErrCorrupt || got != want {
			t.Fatal(got, want)
		}
		delete(r, first)
		m[chunk.Edge{Owner: sub, Role: chunk.ChildRole}] = first
	}
}

func TestTrackerMergeBaseFromSharedOwner(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		r := graphReader{}
		var schemas []Hash
		for i := range 3 {
			h := Hash{8, byte(i + 1)}
			raw, err := chunk.EncodeSchema(record.Schema{Version: uint32(i + 1)})
			if err != nil {
				t.Fatal(err)
			}
			r[h] = raw
			schemas = append(schemas, h)
		}
		base, left, mid, right, tip := Hash{1}, Hash{2}, Hash{3}, Hash{4}, Hash{5}
		r[base] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schemas[0], 0, nil)
		r[left] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schemas[1], 1, []Hash{base})
		r[mid] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schemas[1], 2, []Hash{base})
		r[right] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schemas[2], 3, []Hash{mid})
		r[tip] = chunk.EncodeCommitRoots(Hash{}, Hash{}, schemas[2], 4, []Hash{left, right})
		m := boundaries{{Owner: base, Role: chunk.SchemaRole}: schemas[0]}
		if err := NewCache().Verify(r, tip, m.Skip); err != nil {
			t.Fatal(err)
		}
		roots := []Hash{left, tip}
		if reverse {
			slices.Reverse(roots)
		}
		tr := NewTracker()
		if err := tr.AddRoots(t.Context(), r, m, roots); err != nil {
			t.Fatal(err)
		}
		clear(m)
		got := tr.VerifyAdded(t.Context(), r, m, schemas[0], r[schemas[0]])
		want := NewCache().Verify(r, tip, m.Skip)
		if got != chunk.ErrCorrupt || got != want {
			t.Fatal(got, want)
		}
	}
}

func BenchmarkTrackerRetained(b *testing.B) {
	for _, shape := range []string{"independent", "shared", "staircase"} {
		for _, n := range []int{128, 256} {
			b.Run(fmt.Sprintf("%s/%d", shape, n), func(b *testing.B) {
				const copies = 32
				r, m, roots, _ := historyShape(shape, n)
				for range b.N {
					runtime.GC()
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					var retained [copies]*Tracker
					for i := range retained {
						retained[i] = NewTracker()
						if e := retained[i].AddRoots(b.Context(), r, m, roots); e != nil {
							b.Fatal(e)
						}
					}
					runtime.GC()
					runtime.ReadMemStats(&after)
					runtime.KeepAlive(retained)
					b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/copies, "retained-B/tracker")
					b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/copies, "allocated-B/tracker")
				}
			})
		}
	}
}
