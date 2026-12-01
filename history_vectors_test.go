package aether

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/merge"
)

type fixtureCommit struct {
	Hash    string        `json:"hash"`
	Root    string        `json:"data_root"`
	Time    int64         `json:"timestamp_ns"`
	Parents []string      `json:"parents"`
	Rows    []vectorEntry `json:"entries"`
}
type fixtureChange struct {
	Key     string  `json:"key_hex"`
	Op      string  `json:"op"`
	Old     *string `json:"old_hex"`
	New     *string `json:"new_hex"`
	OldBlob bool    `json:"old_is_blob"`
	NewBlob bool    `json:"new_is_blob"`
}
type diffFixture struct {
	Version int             `json:"spec_version"`
	Commits []fixtureCommit `json:"commits"`
	Changes []fixtureChange `json:"expected_diff"`
}
type mergeFixture struct {
	Version   int               `json:"spec_version"`
	Commits   []fixtureCommit   `json:"commits"`
	Base      string            `json:"expected_lca"`
	Conflicts []string          `json:"conflict_keys_hex"`
	Outcomes  map[string]string `json:"expected_resolver_results"`
}

func fixtureNode(rows []Entry, time int64, parents ...fixtureCommit) fixtureCommit {
	o := oracle{}
	root := o.tree(rows)
	n := fixtureCommit{Root: fmt.Sprintf("%x", root), Time: time, Rows: []vectorEntry{}, Parents: []string{}}
	var ids []Hash32
	for _, parent := range parents {
		b, _ := hex.DecodeString(parent.Hash)
		ids = append(ids, Hash32(b))
		n.Parents = append(n.Parents, parent.Hash)
	}
	n.Hash = fmt.Sprintf("%x", modelCommit(o, root, time, ids...))
	for _, e := range rows {
		n.Rows = append(n.Rows, vectorEntry{hex.EncodeToString(e.Key), hex.EncodeToString(e.Value)})
	}
	return n
}
func fixturePath(name string) string { return filepath.Join("spec", "vectors", name+".json") }
func readFixture(t *testing.T, name string, out any) {
	t.Helper()
	data, err := os.ReadFile(fixturePath(name))
	requireOK(t, err)
	requireOK(t, json.Unmarshal(data, out))
}

func TestGenerateHistoryVectors(t *testing.T) {
	if !*makeVectors {
		t.Skip("explicit fixture generation")
	}
	write := func(name string, v any) {
		b, err := json.MarshalIndent(v, "", "  ")
		requireOK(t, err)
		requireOK(t, os.WriteFile(fixturePath(name), append(b, '\n'), 0644))
	}
	large := bytes.Repeat([]byte{0xa5}, 2049)
	a := fixtureNode([]Entry{{nil, nil}, {[]byte("a"), []byte("a")}, {[]byte("b"), large}}, -1)
	b := fixtureNode([]Entry{{[]byte("a"), large}, {[]byte("b"), []byte{}}, {[]byte{255}, []byte{}}}, 0, a)
	blob := refHeader(4, 0, 0, 16+len(large))
	copy(blob[16:], large)
	address := fmt.Sprintf("%x", (oracle{}).save(blob))
	empty, old := "", "61"
	write("diff_basic", diffFixture{1, []fixtureCommit{a, b}, []fixtureChange{
		{"", "delete", &empty, nil, false, false}, {"61", "modify", &old, &address, false, true}, {"62", "modify", &address, &empty, true, false}, {"ff", "add", nil, &empty, false, false},
	}})
	root := map[string][]byte{"a": {0}, "b": {0}}
	left, right := maps.Clone(root), maps.Clone(root)
	left["l"] = []byte{1}
	right["r"] = []byte{2}
	union := maps.Clone(left)
	maps.Copy(union, right)
	lr, rr := maps.Clone(union), maps.Clone(union)
	lr["a"] = []byte{3}
	delete(lr, "b")
	rr["a"] = []byte{4}
	rr["b"] = []byte{5}
	r := fixtureNode(orderedRows(root), 20)
	x := fixtureNode(orderedRows(left), -2, r)
	y := fixtureNode(orderedRows(right), -2, r)
	p := fixtureNode(orderedRows(union), 2, x, y)
	q := fixtureNode(orderedRows(union), 2, y, x)
	u := fixtureNode(orderedRows(lr), 3, p)
	v := fixtureNode(orderedRows(rr), 3, q)
	write("merge_criss_cross", mergeFixture{1, []fixtureCommit{r, x, y, p, q, u, v}, min(x.Hash, y.Hash), []string{"61", "62"}, map[string]string{"abort": "MergeConflictError", "ours": u.Root, "theirs": v.Root}})
}

func applyFixture(t *testing.T, db *DB, clock *dst.Clock, name string, n fixtureCommit) Hash32 {
	t.Helper()
	clock.Time = n.Time
	h, err := db.Update(name, func(tx WriteTx) error {
		var keys [][]byte
		if err := tx.Scan(nil, nil, func(e Entry) bool { keys = append(keys, bytes.Clone(e.Key)); return true }); err != nil {
			return err
		}
		for _, k := range keys {
			if err := tx.Delete(k); err != nil {
				return err
			}
		}
		for _, e := range n.Rows {
			if err := tx.Put(fromHex(t, e.Key), fromHex(t, e.Value)); err != nil {
				return err
			}
		}
		return nil
	})
	requireOK(t, err)
	verifyFixtureCommit(t, db, n, h)
	return h
}
func verifyFixtureCommit(t *testing.T, db *DB, w fixtureCommit, h Hash32) {
	t.Helper()
	c, err := db.current.Load().store.Borrow(h)
	requireOK(t, err)
	if fmt.Sprintf("%x", h) != w.Hash || fmt.Sprintf("%x", c.Root()) != w.Root || c.TimestampNS() != w.Time || c.Len() != len(w.Parents) {
		t.Fatal("fixture commit", w.Hash)
	}
	for i, p := range w.Parents {
		if fmt.Sprintf("%x", c.Parent(i)) != p {
			t.Fatal("parent order", w.Hash, i)
		}
	}
}

func TestHistoryVectors(t *testing.T) {
	t.Run("diff_basic", func(t *testing.T) {
		var v diffFixture
		readFixture(t, "diff_basic", &v)
		if v.Version != 1 || len(v.Commits) != 2 {
			t.Fatal("fixture header")
		}
		clock := &dst.Clock{}
		db, err := Open("diff", &Options{FS: dst.New(1), Clock: clock})
		requireOK(t, err)
		defer db.Close()
		a := applyFixture(t, db, clock, "main", v.Commits[0])
		b := applyFixture(t, db, clock, "main", v.Commits[1])
		i := 0
		for row, err := range db.DiffCommits(a, b) {
			requireOK(t, err)
			w := v.Changes[i]
			i++
			if row.Op != map[string]DiffOp{"add": DiffAdd, "modify": DiffModify, "delete": DiffDelete}[w.Op] || hex.EncodeToString(row.Key) != w.Key || row.OldIsBlob != w.OldBlob || row.NewIsBlob != w.NewBlob {
				t.Fatal("change", i)
			}
			for _, p := range []struct {
				got  []byte
				want *string
			}{{row.OldVal, w.Old}, {row.NewVal, w.New}} {
				if p.want == nil && p.got != nil || p.want != nil && (p.got == nil || hex.EncodeToString(p.got) != *p.want) {
					t.Fatal("stored value", i)
				}
			}
		}
		if i != len(v.Changes) {
			t.Fatal("change count", i)
		}
	})
	t.Run("merge_criss_cross", func(t *testing.T) {
		var v mergeFixture
		readFixture(t, "merge_criss_cross", &v)
		if v.Version != 1 || len(v.Commits) != 7 {
			t.Fatal("fixture header")
		}
		clock := &dst.Clock{}
		db, err := Open("merge", &Options{FS: dst.New(1), Clock: clock})
		requireOK(t, err)
		defer db.Close()
		n := v.Commits
		applyFixture(t, db, clock, "main", n[0])
		requireOK(t, db.Branch("right", "main"))
		left := applyFixture(t, db, clock, "main", n[1])
		right := applyFixture(t, db, clock, "right", n[2])
		requireOK(t, db.BranchAt("left-start", left))
		requireOK(t, db.BranchAt("right-start", right))
		for i, branches := range [][2]string{{"main", "right-start"}, {"right", "left-start"}} {
			clock.Time = n[3+i].Time
			h, err := db.Merge(branches[0], branches[1])
			requireOK(t, err)
			verifyFixtureCommit(t, db, n[3+i], h)
		}
		x := applyFixture(t, db, clock, "main", n[5])
		y := applyFixture(t, db, clock, "right", n[6])
		base, err := merge.Base(db.current.Load().store, x, y)
		requireOK(t, err)
		if fmt.Sprintf("%x", base) != v.Base {
			t.Fatal("merge base")
		}
		for _, name := range []string{"abort", "ours", "theirs"} {
			requireOK(t, db.BranchAt(name, x))
			r := map[string]resolutionMode{"abort": ResolveAbort, "ours": ResolveOurs, "theirs": ResolveTheirs}[name]
			h, err := db.Merge(name, "right", WithResolver(r))
			if name == "abort" {
				e, ok := err.(*MergeConflictError)
				if !ok || v.Outcomes[name] != "MergeConflictError" {
					t.Fatal(err)
				}
				var keys []string
				for _, c := range e.Conflicts {
					keys = append(keys, hex.EncodeToString(c.Key))
				}
				if !slices.Equal(keys, v.Conflicts) {
					t.Fatal(keys)
				}
			} else {
				requireOK(t, err)
				root, err := db.current.Load().root(h)
				requireOK(t, err)
				if fmt.Sprintf("%x", root) != v.Outcomes[name] {
					t.Fatal(name, root)
				}
			}
		}
	})
}
