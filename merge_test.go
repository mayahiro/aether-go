package aether

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/merge"
)

func requireOK(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func modelCommit(raw oracle, root Hash32, stamp int64, parents ...Hash32) Hash32 {
	p := refHeader(3, 0, len(parents), 120+32*len(parents))
	copy(p[16:], root[:])
	little.PutUint64(p[80:], uint64(stamp))
	for i, h := range parents {
		copy(p[120+i*32:], h[:])
	}
	return raw.save(p)
}

type modelVersion struct {
	rows    map[string][]byte
	stamp   int64
	parents []Hash32
}
type historyModel map[Hash32]modelVersion

func (m historyModel) record(rows map[string][]byte, stamp int64, parents ...Hash32) Hash32 {
	o := oracle{}
	h := modelCommit(o, o.tree(orderedRows(rows)), stamp, parents...)
	m[h] = modelVersion{rows, stamp, parents}
	return h
}
func (m historyModel) ancestors(h Hash32) map[Hash32]bool {
	set := map[Hash32]bool{}
	var visit func(Hash32)
	visit = func(node Hash32) {
		if set[node] {
			return
		}
		set[node] = true
		for _, p := range m[node].parents {
			visit(p)
		}
	}
	visit(h)
	return set
}
func (m historyModel) base(a, b Hash32) Hash32 {
	x, y := m.ancestors(a), m.ancestors(b)
	var common []Hash32
	for h := range x {
		if y[h] {
			common = append(common, h)
		}
	}
	var best Hash32
	for _, h := range common {
		maximal := true
		for _, other := range common {
			if other != h && m.ancestors(other)[h] {
				maximal = false
				break
			}
		}
		if maximal && (best == (Hash32{}) || m[h].stamp > m[best].stamp || (m[h].stamp == m[best].stamp && bytes.Compare(h[:], best[:]) < 0)) {
			best = h
		}
	}
	return best
}

func mergeModelRows(base, a, b map[string][]byte, mode resolutionMode) (map[string][]byte, []Conflict) {
	keys := maps.Clone(base)
	maps.Copy(keys, a)
	maps.Copy(keys, b)
	rows := maps.Clone(a)
	var conflicts []Conflict
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		x, xok := base[k]
		y, yok := a[k]
		z, zok := b[k]
		if (yok == zok && bytes.Equal(y, z)) || (xok == zok && bytes.Equal(x, z)) {
			continue
		}
		if xok != yok || !bytes.Equal(x, y) {
			conflicts = append(conflicts, Conflict{[]byte(k), x, y, z, xok, yok, zok})
			if mode != ResolveTheirs {
				continue
			}
		}
		if zok {
			rows[k] = z
		} else {
			delete(rows, k)
		}
	}
	return rows, conflicts
}
func checkConflicts(t *testing.T, err error, want []Conflict) {
	t.Helper()
	var out *MergeConflictError
	if !errors.As(err, &out) || len(out.Conflicts) != len(want) {
		t.Fatalf("conflicts %v, want %d", err, len(want))
	}
	for i, v := range out.Conflicts {
		w := want[i]
		if !bytes.Equal(v.Key, w.Key) || !bytes.Equal(v.BaseVal, w.BaseVal) || !bytes.Equal(v.OursVal, w.OursVal) || !bytes.Equal(v.TheirsVal, w.TheirsVal) || v.BaseExists != w.BaseExists || v.OursExists != w.OursExists || v.TheirsExists != w.TheirsExists {
			t.Fatalf("conflict %d for %x", i, w.Key)
		}
	}
}

func TestMergeSequences(t *testing.T) {
	for seed := int64(1); seed <= 500; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			clock := &dst.Clock{}
			db, err := Open("graph", &Options{FS: dst.New(seed), Clock: clock})
			requireOK(t, err)
			defer db.Close()
			graph := historyModel{}
			heads := map[string]Hash32{}
			h, err := db.Update("main", func(WriteTx) error { return nil })
			requireOK(t, err)
			if h != graph.record(map[string][]byte{}, 0) {
				t.Fatal("initial hash")
			}
			heads["main"] = h
			for _, name := range []string{"a", "b"} {
				requireOK(t, db.Branch(name, "main"))
				heads[name] = h
			}
			names := []string{"main", "a", "b"}
			for i := range 14 {
				clock.Time = int64(rng.Intn(5) - 2)
				pos := rng.Intn(len(names))
				name, src := names[pos], names[(pos+1+rng.Intn(2))%3]
				a, b := heads[name], heads[src]
				if i < 3 || rng.Intn(3) == 0 {
					key := string([]byte{byte(rng.Intn(4))})
					val := [][]byte{nil, []byte{1}, []byte{2}, blobValue}[rng.Intn(4)]
					remove := rng.Intn(4) == 0
					next := maps.Clone(graph[a].rows)
					if remove {
						delete(next, key)
					} else {
						next[key] = val
					}
					actual, err := db.Update(name, func(tx WriteTx) error {
						if remove {
							return tx.Delete([]byte(key))
						}
						return tx.Put([]byte(key), val)
					})
					requireOK(t, err)
					heads[name] = graph.record(next, clock.Time, a)
					if actual != heads[name] {
						t.Fatal(i, "update hash")
					}
				} else {
					base := graph.base(a, b)
					mode := resolutionMode(rng.Intn(3))
					ff := rng.Intn(2) == 0
					opts := []MergeOption{WithResolver(mode)}
					if ff {
						opts = append(opts, WithFastForward())
					}
					gen := db.current.Load().store.Generation
					actual, err := db.Merge(name, src, opts...)
					var conflicts []Conflict
					want := a
					if base != b {
						var rows map[string][]byte
						rows, conflicts = mergeModelRows(graph[base].rows, graph[a].rows, graph[b].rows, mode)
						if mode != ResolveAbort || len(conflicts) == 0 {
							if ff && base == a {
								want = b
							} else {
								want = graph.record(rows, clock.Time, a, b)
							}
						}
					}
					if len(conflicts) > 0 && mode == ResolveAbort {
						checkConflicts(t, err, conflicts)
					} else {
						requireOK(t, err)
						if actual != want {
							t.Fatal(i, "merged hash or parent order", actual, want)
						}
						heads[name] = actual
					}
					if want == a && gen != db.current.Load().store.Generation {
						t.Fatal("no-op advanced")
					}
				}
				for _, name := range names {
					got, err := db.Head(name)
					requireOK(t, err)
					if got != heads[name] {
						t.Fatal("head", i, name)
					}
					rows := orderedRows(graph[got].rows)
					checkView(t, db, name, len(rows), func(j int) Entry { return rows[j] })
				}
			}
		})
	}
}

func TestMergeOwnershipAndResolverFailure(t *testing.T) {
	db := openTest(t, dst.New(8))
	base := bytes.Repeat([]byte{'b'}, 4096)
	ours := bytes.Repeat([]byte{'o'}, 4097)
	theirs := bytes.Repeat([]byte{'t'}, 4098)
	write := func(branch string, val []byte) Hash32 {
		h, err := db.Update(branch, func(tx WriteTx) error {
			for _, k := range []string{"a", "b"} {
				if err := tx.Put([]byte(k), val); err != nil {
					return err
				}
			}
			return nil
		})
		requireOK(t, err)
		return h
	}
	write("main", base)
	requireOK(t, db.Branch("other", "main"))
	start := write("main", ours)
	write("other", theirs)
	for _, name := range []string{"ours", "theirs", "custom"} {
		requireOK(t, db.Branch(name, "main"))
	}
	s, err := db.SnapshotAt(start)
	requireOK(t, err)
	_, abort := db.Merge("main", "other")
	want := []Conflict{{[]byte("a"), base, ours, theirs, true, true, true}, {[]byte("b"), base, ours, theirs, true, true, true}}
	checkConflicts(t, abort, want)
	fail := errors.New("resolver failed")
	for _, tc := range []struct {
		r   ResolveFunc
		err error
	}{
		{func(Conflict) (Resolution, error) { return Resolution{Value: []byte{1}, Delete: true}, nil }, ErrInvalidResolution},
		{func(Conflict) (Resolution, error) { return Resolution{}, fail }, fail},
		{func(Conflict) (Resolution, error) { panic(fail) }, fail},
	} {
		func() {
			defer func() {
				if p := recover(); p != nil && p != fail {
					panic(p)
				}
			}()
			_, err := db.Merge("main", "other", WithResolver(tc.r))
			wantErr(t, err, tc.err)
		}()
		head, err := db.Head("main")
		if err != nil || head != start {
			t.Fatal("failed merge published", err)
		}
	}
	scratch := make([]byte, 3000)
	for _, tc := range []struct {
		name   string
		r      ConflictResolver
		values [][]byte
	}{
		{"ours", ResolveOurs, [][]byte{ours, ours}}, {"theirs", ResolveTheirs, [][]byte{theirs, theirs}},
		{"custom", ResolveFunc(func(c Conflict) (Resolution, error) {
			if !bytes.Equal(c.BaseVal, base) || !bytes.Equal(c.OursVal, ours) || !bytes.Equal(c.TheirsVal, theirs) {
				t.Fatal("resolved values")
			}
			for i := range scratch {
				scratch[i] = c.Key[0]
			}
			return Resolution{Value: scratch}, nil
		}), [][]byte{bytes.Repeat([]byte("a"), 3000), bytes.Repeat([]byte("b"), 3000)}},
	} {
		h, err := db.Merge(tc.name, "other", WithResolver(tc.r))
		requireOK(t, err)
		rows := []Entry{{[]byte("a"), tc.values[0]}, {[]byte("b"), tc.values[1]}}
		root, err := db.current.Load().root(h)
		requireOK(t, err)
		if root != (oracle{}).tree(rows) {
			t.Fatal("canonical root", tc.name)
		}
		checkView(t, db, tc.name, 2, func(i int) Entry { return rows[i] })
	}
	requireOK(t, s.Close())
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	requireOK(t, db.Close())
	checkConflicts(t, abort, want)
}

type graphReader map[Hash32]chunk.View

func (r graphReader) Borrow(h Hash32) (chunk.View, error) {
	v := r[h]
	if v == nil {
		return nil, ErrCorrupt
	}
	return v, nil
}
func TestMaximalCommonAncestors(t *testing.T) {
	for _, stamp := range []int64{-1, 0, 1} {
		r := graphReader{}
		hash := func(id byte, ts int64, parents ...Hash32) Hash32 {
			h := Hash32{id}
			r[h] = chunk.EncodeCommit(Hash32{}, ts, parents)
			return h
		}
		root := hash(9, 99)
		a := hash(2, 0, root)
		b := hash(1, stamp, root)
		x := hash(4, -9, a, b)
		y := hash(5, -9, b, a)
		want := a
		if stamp >= 0 {
			want = b
		}
		got, err := merge.Base(r, x, y)
		if err != nil || got != want {
			t.Fatal(got, want, err)
		}
		_, err = merge.Base(r, x, hash(6, 0))
		wantErr(t, err, ErrNoCommonAncestor)
		delete(r, root)
		_, err = merge.Base(r, x, y)
		wantErr(t, err, ErrCorrupt)
	}
}

func TestAncestorMergeCost(t *testing.T) {
	for _, ff := range []bool{false, true} {
		db := openTest(t, dst.New(31))
		_, err := db.Merge("main", "main")
		wantErr(t, err, ErrNoCommit)
		wantErr(t, db.DeleteBranch("main"), ErrCannotDeleteMainBranch)
		wantErr(t, db.DeleteBranch(""), ErrInvalidBranchName)
		wantErr(t, db.DeleteBranch("missing"), ErrBranchNotFound)
		base := mustPut(t, db, "main", "k", nil)
		requireOK(t, db.Branch("source", "main"))
		tip := mustPut(t, db, "source", "k", blobValue)
		g := db.current.Load()
		var graphReads, refReads int
		g.store.OnBorrow = func(h Hash32) error {
			switch h {
			case g.store.Refs:
				refReads++
			case base, tip:
				graphReads++
			default:
				t.Fatalf("fast-forward read data node %x", h)
			}
			return nil
		}
		var opts []MergeOption
		if ff {
			opts = append(opts, WithFastForward())
		}
		h, err := db.Merge("main", "source", opts...)
		requireOK(t, err)
		g.store.OnBorrow = nil
		current := db.current.Load().store
		raw := make([]byte, current.Tail-g.store.Tail)
		_, err = db.file.ReadAt(raw, int64(g.store.Tail))
		requireOK(t, err)
		commits, trees := 0, 0
		for len(raw) > 0 {
			size := 16 + int(little.Uint32(raw[8:]))
			if raw[3] == chunk.Commit {
				commits++
			} else if raw[3] == chunk.Leaf {
				trees++
			} else {
				t.Fatal("unexpected appended chunk", raw[3])
			}
			raw = raw[(size+7)&^7:]
		}
		if ff && (commits != 0 || h != tip) || !ff && (commits != 1 || h == tip) || trees != 1 {
			t.Fatal(ff, commits, trees)
		}
		t.Logf("fastForward=%t graph Borrows=%d refs Borrows=%d data Borrows=0 appended commits=%d refs leaves=%d", ff, graphReads, refReads, commits, trees)
		gen := db.current.Load()
		same, err := db.Merge("main", "source")
		requireOK(t, err)
		if same != h || db.current.Load() != gen {
			t.Fatal("no-op changed generation")
		}
	}
}

func TestMergeAndDeleteUnknownOutcomes(t *testing.T) {
	for _, op := range []string{"merge", "fast-forward", "delete"} {
		t.Run(op, func(t *testing.T) {
			fs := dst.New(73)
			opts := &Options{FS: fs}
			db, err := Open("data", opts)
			requireOK(t, err)
			base := mustPut(t, db, "main", "x", nil)
			requireOK(t, db.Branch("side", "main"))
			source := mustPut(t, db, "side", "y", blobValue)
			n := 0
			lost := errors.New("acknowledgement lost")
			fs.Hook = func(p string) error {
				if p == "after-sync" {
					n++
					if n == 2 {
						return lost
					}
				}
				return nil
			}
			var candidate Hash32
			switch op {
			case "delete":
				err = db.DeleteBranch("side")
			case "fast-forward":
				candidate, err = db.Merge("main", "side", WithFastForward())
			default:
				candidate, err = db.Merge("main", "side")
			}
			wantErr(t, err, ErrCommitUnknown)
			wantErr(t, err, lost)
			_, err = db.Head("main")
			wantErr(t, err, ErrNeedsRecovery)
			requireOK(t, db.Close())
			fs.Hook = nil
			db, err = Open("data", opts)
			requireOK(t, err)
			defer db.Close()
			head, err := db.Head("main")
			requireOK(t, err)
			if op == "delete" {
				_, err = db.Head("side")
				wantErr(t, err, ErrBranchNotFound)
				if head != base {
					t.Fatal(head)
				}
			} else if head != candidate || candidate == (Hash32{}) || op == "fast-forward" && head != source {
				t.Fatal(head, candidate, op)
			}
		})
	}
}
