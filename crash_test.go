package aether

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/dst"
)

type databaseModel struct {
	gen      uint64
	heads    map[string]Hash32
	versions map[Hash32]map[string][]byte
	chunks   oracle
	refs     Hash32
}

type operation struct {
	kind              int
	branch, name, key string
	value             []byte
	at                Hash32
	time              int64
}

func initialModel() databaseModel {
	return databaseModel{gen: 1, heads: map[string]Hash32{"main": {}}, versions: map[Hash32]map[string][]byte{{}: {}}, chunks: oracle{}}
}

func (m databaseModel) apply(op operation) databaseModel {
	next := databaseModel{gen: m.gen + 1, heads: maps.Clone(m.heads), versions: maps.Clone(m.versions), chunks: maps.Clone(m.chunks)}
	h := m.heads[op.branch]
	switch op.kind {
	case 0, 1:
		data := maps.Clone(m.versions[h])
		if op.kind == 1 {
			delete(data, op.key)
		} else {
			data[op.key] = op.value
		}
		root := next.chunks.tree(orderedRows(data))
		h = next.chunks.commit(root, h, op.time)
		next.versions[h] = data
		next.heads[op.branch] = h
	case 2:
		next.heads[op.name] = h
	case 3:
		next.heads[op.name] = op.at
	}
	refs := map[string][]byte{}
	for name, id := range next.heads {
		refs[name] = id[:]
	}
	next.refs = next.chunks.tree(orderedRows(refs))
	return next
}

func (op operation) run(db *DB) error {
	switch op.kind {
	case 2:
		return db.Branch(op.name, op.branch)
	case 3:
		return db.BranchAt(op.name, op.at)
	default:
		_, err := db.Update(op.branch, func(tx WriteTx) error {
			if db.checkpoint != nil {
				db.checkpoint("callback")
			}
			if op.kind == 1 {
				return tx.Delete([]byte(op.key))
			}
			return tx.Put([]byte(op.key), op.value)
		})
		return err
	}
}

func (m databaseModel) check(t *testing.T, db *DB) {
	t.Helper()
	g := db.current.Load()
	if g.store.Generation != m.gen || g.store.Refs != m.refs {
		t.Fatalf("generation %d refs %x, want %d %x", g.store.Generation, g.store.Refs, m.gen, m.refs)
	}
	names, err := db.Branches()
	if err != nil || !slices.Equal(names, slices.Sorted(maps.Keys(m.heads))) {
		t.Fatal(names, err)
	}
	for name, id := range m.heads {
		head, err := db.Head(name)
		if err != nil || head != id {
			t.Fatal("head", name, id, head, err)
		}
		rows := orderedRows(m.versions[id])
		checkView(t, db, name, len(rows), func(i int) Entry { return rows[i] })
	}
	for h, raw := range m.chunks {
		v, err := g.store.Borrow(h)
		if err != nil || !bytes.Equal(v, raw) || blake3.Sum256(v) != h || v.Kind() != raw[3] {
			t.Fatal("model chunk", h, err)
		}
	}
}

func stopped(f func()) (crash bool) {
	defer func() {
		if r := recover(); r != nil {
			if r != dst.ErrInjectedCrash {
				panic(r)
			}
			crash = true
		}
	}()
	f()
	return false
}

func TestCrashRecoveryModel(t *testing.T) {
	for seed := int64(1); seed <= 32; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			fs := dst.New(seed)
			clock := &dst.Clock{Time: seed}
			opts := &Options{FS: fs, Clock: clock}
			db, err := Open("sim", opts)
			if err != nil {
				t.Fatal(err)
			}
			model := initialModel()
			op := operation{branch: "main", key: "initial", value: []byte("seed"), time: seed}
			if err = op.run(db); err != nil {
				t.Fatal(err)
			}
			model = model.apply(op)
			index, syncs, lastAck := 0, 0, 0
			var point string
			var mode dst.Mode
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("seed=%d operation=%d checkpoint=%s lastAcknowledged=%d completedSyncs=%d mode=%d persisted=%v", seed, index, point, lastAck, syncs, mode, fs.Trace)
				}
			})
			for index = 1; index <= 32; index++ {
				names := slices.Sorted(maps.Keys(model.heads))
				branch := names[rng.Intn(len(names))]
				op = operation{kind: rng.Intn(4), branch: branch, name: fmt.Sprintf("branch-%03d", index), key: fmt.Sprintf("%d", rng.Intn(5)), value: []byte{byte(index)}, time: seed*100 + int64(index)}
				if index%7 == 0 {
					op.value = blobValue
				}
				ids := slices.SortedFunc(maps.Keys(model.versions), func(a, b Hash32) int { return bytes.Compare(a[:], b[:]) })
				op.at = ids[1+rng.Intn(len(ids)-1)]
				clock.Time = op.time
				candidate := model.apply(op)
				points := []string{"before-log", "mid-log", "after-log", "before-sync-1", "after-sync-1", "before-map", "before-super", "mid-super", "after-super", "before-sync-2", "after-sync-2", "before-publish", "before-response", "success"}
				if op.kind < 2 {
					points = append(points, "callback")
				}
				point = points[rng.Intn(len(points))]
				mode = dst.Mode(rng.Intn(4))
				syncs = 0
				fs.Hook = func(p string) error {
					if p == "before-sync" {
						p = fmt.Sprintf("before-sync-%d", syncs+1)
					}
					if p == "after-sync" {
						syncs++
						p = fmt.Sprintf("after-sync-%d", syncs)
					}
					if p == point {
						fs.Crash(mode)
						return dst.ErrInjectedCrash
					}
					return nil
				}
				crashed := stopped(func() { err = op.run(db) })
				if point == "success" {
					if crashed || err != nil {
						t.Fatal(point, crashed, err)
					}
					lastAck = index
					fs.Crash(mode)
				} else if !crashed {
					t.Fatal("checkpoint missed", point, err)
				}
				fs.Hook = nil
				db, err = Open("sim", opts)
				if err != nil {
					t.Fatal(err)
				}
				got := db.current.Load().store.Generation
				switch point {
				case "mid-super", "after-super", "before-sync-2":
					if got == candidate.gen {
						model = candidate
					}
				case "after-sync-2", "before-publish", "before-response", "success":
					model = candidate
				}
				model.check(t, db)
			}
			db.Close()
		})
	}
}

func TestFixedPublicationFailures(t *testing.T) {
	for _, tc := range []struct {
		point string
		mode  dst.Mode
		next  bool
	}{
		{"after-log", dst.Full, false}, {"after-super", dst.Drop, false}, {"mid-super", dst.Torn, false}, {"before-sync-2", dst.Full, true}, {"after-sync-2", dst.Drop, true}, {"before-response", dst.Drop, true}, {"success", dst.Drop, true},
	} {
		t.Run(fmt.Sprintf("%s-%d", tc.point, tc.mode), func(t *testing.T) {
			fs := dst.New(47)
			clock := &dst.Clock{Time: 12}
			opts := &Options{FS: fs, Clock: clock}
			db, err := Open("sim", opts)
			if err != nil {
				t.Fatal(err)
			}
			old := initialModel()
			op := operation{branch: "main", key: "k", value: []byte("old"), time: 12}
			if err = op.run(db); err != nil {
				t.Fatal(err)
			}
			old = old.apply(op)
			op.value = blobValue
			op.time++
			clock.Time++
			next := old.apply(op)
			round := 0
			fs.Hook = func(p string) error {
				if p == "before-sync" {
					round++
					p = fmt.Sprintf("before-sync-%d", round)
				}
				if p == "after-sync" {
					p = fmt.Sprintf("after-sync-%d", round)
				}
				if p == tc.point {
					fs.Crash(tc.mode)
					return dst.ErrInjectedCrash
				}
				return nil
			}
			crashed := stopped(func() { err = op.run(db) })
			if tc.point == "success" {
				if crashed || err != nil {
					t.Fatal(err)
				}
				fs.Crash(tc.mode)
			} else if !crashed {
				t.Fatal("missed crash")
			}
			fs.Hook = nil
			db, err = Open("sim", opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if tc.next {
				next.check(t, db)
			} else {
				old.check(t, db)
			}
			if uint64(len(fs.Image("sim"))) != db.current.Load().store.Tail {
				t.Fatal("uncommitted tail retained")
			}
		})
	}
}

func TestUnknownAndRecoveryHandle(t *testing.T) {
	for _, branch := range []bool{false, true} {
		t.Run(fmt.Sprint(branch), func(t *testing.T) {
			fs := dst.New(9)
			db := openTest(t, fs)
			h, err := db.Update("main", func(tx WriteTx) error { return tx.Put(nil, nil) })
			if err != nil {
				t.Fatal(err)
			}
			snap, err := db.SnapshotAt(h)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			ioFailure := errors.New("device")
			fs.Hook = func(p string) error {
				if p == "after-sync" {
					n++
					if n == 2 {
						return ioFailure
					}
				}
				return nil
			}
			var candidate Hash32
			if branch {
				err = db.Branch("copy", "main")
				candidate = h
			} else {
				candidate, err = db.Update("main", func(tx WriteTx) error { return tx.Put(nil, blobValue) })
			}
			wantErr(t, err, ErrCommitUnknown)
			wantErr(t, err, ioFailure)
			if candidate == (Hash32{}) {
				t.Fatal("missing candidate")
			}
			_, err = db.Branches()
			wantErr(t, err, ErrNeedsRecovery)
			_, err = db.Update("main", nil)
			wantErr(t, err, ErrNeedsRecovery)
			if n, err := snap.Count(); n != 1 || err != nil {
				t.Fatal(n, err)
			}
			snap.Close()
			db.Close()
			fs.Hook = nil
			db = openTest(t, fs)
			name := "main"
			if branch {
				name = "copy"
			}
			actual, err := db.Head(name)
			if err != nil || actual != candidate {
				t.Fatal(actual, candidate, err)
			}
		})
	}
}

func TestInitializationInterruptions(t *testing.T) {
	for _, p := range []string{"before-truncate", "before-super", "mid-super", "before-sync", "before-directory-sync", "after-sync"} {
		for _, mode := range []dst.Mode{dst.Drop, dst.Full, dst.Torn, dst.Reordered} {
			fs := dst.New(19)
			fs.Hook = func(point string) error {
				if p == point {
					fs.Crash(mode)
					return dst.ErrInjectedCrash
				}
				return nil
			}
			if !stopped(func() { Open("test", &Options{FS: fs}) }) {
				t.Fatal("no interruption", p)
			}
			fs.Hook = nil
			f, err := fs.OpenOwned("test")
			if err != nil {
				t.Fatal(err)
			}
			n, _ := f.Size()
			prior := make([]byte, n)
			f.ReadAt(prior, 0)
			f.Close()
			db, err := Open("test", &Options{FS: fs})
			if n == 0 || (n >= 8192 && bytes.Equal(prior[:4096], refSuper(1, Hash32{}, 8192))) {
				if err != nil {
					t.Fatal(p, mode, err)
				}
				db.Close()
			} else {
				wantErr(t, err, ErrCorrupt)
				if !bytes.Equal(fs.Image("test"), prior) {
					t.Fatal("corrupt creation modified")
				}
			}
		}
	}
}
