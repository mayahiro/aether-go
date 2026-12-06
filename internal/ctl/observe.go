package ctl

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/columnar"
	"github.com/mayahiro/aether-go/internal/derived"
	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/record"
	"github.com/mayahiro/aether-go/internal/storage"
)

type obj = map[string]any
type observation = storage.Observation

func address(h a.Hash32) any {
	if h == (a.Hash32{}) {
		return nil
	}
	return h.String()
}
func resolve(o *observation, ref string) (a.Hash32, error) {
	return resolveRef(ref, func(name string) (a.Hash32, error) {
		h, ok := o.Names[name]
		if !ok {
			return h, a.ErrBranchNotFound
		}
		return h, nil
	}, func(h a.Hash32) error {
		v, err := o.Lookup(h)
		if errors.Is(err, a.ErrChunkNotFound) || err == nil && v.Kind() != chunk.Commit {
			return a.ErrCommitNotFound
		}
		return err
	})
}

func resolveRef(ref string, head func(string) (a.Hash32, error), checkCommit func(a.Hash32) error) (a.Hash32, error) {
	if name, branch := strings.CutPrefix(ref, "branch:"); branch {
		return head(name)
	}
	hexID, commit := strings.CutPrefix(ref, "commit:")
	var h a.Hash32
	hasBranch := false
	if !commit {
		var err error
		h, err = head(ref)
		hasBranch = err == nil
		if !hasBranch && !errors.Is(err, a.ErrBranchNotFound) && !errors.Is(err, a.ErrInvalidBranchName) {
			return h, err
		}
	}
	if id, err := a.ParseHash32(hexID); err == nil {
		if err = checkCommit(id); err == nil {
			if hasBranch {
				return id, usage("ambiguous reference; use branch: or commit:")
			}
			return id, nil
		} else if !errors.Is(err, a.ErrCommitNotFound) {
			return id, err
		}
	}
	if hasBranch {
		return h, nil
	}
	return a.Hash32{}, a.ErrCommitNotFound
}
func schemaAt(o *observation, h a.Hash32) (*a.Schema, a.Hash32, error) {
	if h == (a.Hash32{}) {
		return nil, a.Hash32{}, nil
	}
	c, e := o.Borrow(h)
	if e != nil {
		return nil, a.Hash32{}, e
	}
	sh := c.SchemaHash()
	if sh == (a.Hash32{}) {
		return nil, sh, nil
	}
	v, e := o.Borrow(sh)
	if e != nil {
		return nil, sh, e
	}
	s, e := record.Decode(v.Payload(), v.Len())
	if e != nil {
		return nil, sh, e
	}
	return s, sh, nil
}
func tableAt(o *observation, h a.Hash32, name string) (*a.TableSchema, a.Hash32, error) {
	s, sh, e := schemaAt(o, h)
	if e != nil {
		return nil, sh, e
	}
	return namedTable(s, name), sh, nil
}
func namedTable(s *a.Schema, name string) *a.TableSchema {
	if s == nil {
		return nil
	}
	for i := range s.Tables {
		if s.Tables[i].Name == name {
			return &s.Tables[i]
		}
	}
	return nil
}
func bounds(id uint32) ([]byte, []byte) {
	lo := binary.BigEndian.AppendUint32([]byte{1}, id)
	if id == math.MaxUint32 {
		return lo, []byte{2}
	}
	return lo, binary.BigEndian.AppendUint32([]byte{1}, id+1)
}
func inspect(o *observation, x options) (any, error) {
	stats, dead, e := o.Physical()
	if e != nil {
		return nil, e
	}
	var ratio any
	if n := o.Tail - storage.DataStart; n > 0 && o.Flags&1 == 0 {
		ratio = float64(dead) / float64(n)
	}
	slots := make([]obj, 2)
	for i, s := range o.Slots {
		slots[i] = obj{"valid": s != nil}
		if s != nil {
			slots[i]["generation"] = s.Generation
			slots[i]["selected"] = s.Generation == o.Generation
		}
	}
	keys := derived.Inspect(x.db, o.File)
	state := obj{"available": keys != nil, "unidentified": len(keys)}
	h, e := resolve(o, x.at)
	if e != nil {
		return nil, e
	}
	def, e := x.loadDefinition()
	if e != nil {
		return nil, e
	}
	schema, sh, e := schemaAt(o, h)
	if e != nil {
		return nil, e
	}
	matched := false
	unknown := len(keys)
	indexes := map[string]obj{}
	if schema != nil {
		for _, t := range schema.Tables {
			if x.table != "" && x.table != t.Name {
				continue
			}
			var d *a.SearchDefinition
			if def != nil && def.TableID == t.TableID {
				d = def
			} else if def != nil && x.table != "" {
				return nil, a.ErrInvalidSearchDefinition
			}
			if def == nil || d != nil {
				matched = true
			}
			known, e := a.DerivedIndexKeys(h, sh, t.TableID, d)
			if e != nil {
				return nil, e
			}
			state := obj{}
			for name, k := range known {
				_, ok := keys[k]
				state[name] = ok
				if ok {
					unknown--
				}
			}
			indexes[t.Name] = state
		}
	}
	if !matched && (def != nil || x.table != "") {
		return nil, a.ErrTableNotFound
	}
	state["indexes"] = indexes
	state["unidentified"] = unknown
	return obj{"format": storage.FormatVersion, "flags": o.Flags, "generation": o.Generation, "slots": slots, "branch_count": len(o.Names), "committed_bytes": o.Tail, "uncommitted_tail": uint64(o.Size) - o.Tail, "chunk_kinds": stats, "dead_ratio": ratio, "local_only": o.Flags&1 != 0, "derived": state}, nil
}
func verify(ctx context.Context, o *observation, x options) (any, error) {
	b := boundaries(o)
	missing := 0
	for _, edge := range b {
		if edge["reason"] == "missing" {
			missing++
		}
	}
	cut := len(b) - missing
	result := obj{"generation": o.Generation, "boundaries": b, "missing_count": missing, "history_cut_count": cut}
	if x.strict && missing != 0 || x.noHistoryCut && cut != 0 {
		return result, fmt.Errorf("%w (missing=%d, history_cut=%d)", strictBoundary, missing, cut)
	}
	if x.verifyIndexes {
		checked := map[a.Hash32]bool{}
		for _, branch := range slices.Sorted(maps.Keys(o.Names)) {
			h := o.Names[branch]
			if h == (a.Hash32{}) || checked[h] {
				continue
			}
			schema, _, err := schemaAt(o, h)
			if err != nil {
				return nil, err
			}
			commit, err := o.Borrow(h)
			if err != nil {
				return nil, err
			}
			if err = index.Verify(ctx, o, commit.TableRoot(), schema); err != nil {
				return nil, err
			}
			checked[h] = true
		}
		result["indexes_verified"] = true
	}
	return result, nil
}

func boundaries(o *observation) []obj {
	out := []obj{}
	for _, kind := range []byte{2, 3} {
		for k, v := range o.Meta.Entries(string([]byte{kind})) {
			reason := "missing"
			role := byte(chunk.ParentRole)
			pos := 33
			if kind == 2 {
				role = k[33]
				pos = 34
			} else {
				reason = "history_cut"
			}
			out = append(out, obj{"owner": hex.EncodeToString([]byte(k[1:33])), "target": hex.EncodeToString([]byte(v)), "role": role, "slot": binary.LittleEndian.Uint16([]byte(k[pos:])), "reason": reason})
		}
	}
	return out
}
func branches(o *observation) (any, error) {
	rows := []obj{}
	for _, n := range slices.Sorted(maps.Keys(o.Names)) {
		h := o.Names[n]
		var ts any
		if h != (a.Hash32{}) {
			v, e := o.Borrow(h)
			if e != nil {
				return nil, e
			}
			ts = v.TimestampNS()
		}
		rows = append(rows, obj{"name": n, "commit": address(h), "timestamp_ns": ts})
	}
	return rows, nil
}
func history(o *observation, x options) (any, error) {
	h, e := resolve(o, "branch:"+x.branch)
	if e != nil {
		return nil, e
	}
	rows := []obj{}
	stack := []a.Hash32{h}
	seen := map[a.Hash32]bool{}
	for len(stack) > 0 && len(rows) < x.limit {
		h = stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if h == (a.Hash32{}) || seen[h] {
			continue
		}
		seen[h] = true
		v, e := o.Borrow(h)
		if e != nil {
			return nil, e
		}
		parents := make([]obj, v.Len())
		for i := v.Len() - 1; i >= 0; i-- {
			p := v.Parent(i)
			edge := chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}
			parents[i] = obj{"commit": address(p)}
			if o.Meta.Cut(edge, p) {
				parents[i]["boundary"] = "history_cut"
			} else if o.Meta.Missing(edge, p) {
				parents[i]["boundary"] = "missing"
			} else {
				stack = append(stack, p)
			}
		}
		rows = append(rows, obj{"commit": address(h), "parents": parents, "timestamp_ns": v.TimestampNS(), "root": address(v.Root()), "table_root": address(v.TableRoot()), "schema": address(v.SchemaHash())})
	}
	return rows, nil
}
func selected(o *observation, h a.Hash32, x options) (*a.TableSchema, a.Hash32, error) {
	t, sh, e := tableAt(o, h, x.table)
	if e == nil && t == nil {
		e = a.ErrTableNotFound
	}
	return t, sh, e
}
func diff(o *observation, x options) (any, error) {
	var roots [2]a.Hash32
	var table uint32
	for i, ref := range []string{x.from, x.to} {
		h, e := resolve(o, ref)
		if e != nil {
			return nil, e
		}
		if h == (a.Hash32{}) {
			continue
		}
		c, e := o.Borrow(h)
		if e != nil {
			return nil, e
		}
		roots[i] = c.Root()
		if x.table != "" {
			t, _, e := tableAt(o, h, x.table)
			if e != nil {
				return nil, e
			}
			if t == nil {
				roots[i] = a.Hash32{}
				continue
			}
			if table != 0 && t.TableID != table {
				return nil, a.ErrIncompatibleSchema
			}
			table = t.TableID
			roots[i] = c.TableRoot()
		}
	}
	var lo, hi []byte
	if x.table != "" {
		if table == 0 {
			return nil, a.ErrTableNotFound
		}
		lo, hi = bounds(table)
	}
	rows := []obj{}
	if x.limit == 0 {
		return rows, nil
	}
	side := func(raw []byte, blob bool) obj {
		if blob {
			return obj{"blob": hex.EncodeToString(raw)}
		}
		return obj{"bytes": base64.StdEncoding.EncodeToString(raw)}
	}
	for d, e := range prolly.DiffRange(o, o, roots[0], roots[1], lo, hi) {
		if e != nil {
			return nil, e
		}
		k := d.Key
		if x.table != "" {
			k = k[5:]
		}
		r := obj{"key": base64.StdEncoding.EncodeToString(k), "op": map[a.DiffOp]string{a.DiffAdd: "add", a.DiffDelete: "delete", a.DiffModify: "modify"}[d.Op]}
		if d.Op != a.DiffAdd {
			r["old"] = side(d.OldVal, d.OldIsBlob)
		}
		if d.Op != a.DiffDelete {
			r["new"] = side(d.NewVal, d.NewIsBlob)
		}
		rows = append(rows, r)
		if len(rows) == x.limit {
			break
		}
	}
	return rows, nil
}
func alias(p, q string) (bool, error) {
	abs := func(p string) (string, error) {
		dir, e := filepath.EvalSymlinks(filepath.Dir(p))
		if e != nil {
			return "", e
		}
		return filepath.Abs(filepath.Join(dir, filepath.Base(p)))
	}
	a, e := abs(p)
	if e != nil {
		return false, e
	}
	b, e := abs(q)
	if e != nil {
		return false, e
	}
	if a == b {
		return true, nil
	}
	l, e := os.Stat(p)
	if errors.Is(e, os.ErrNotExist) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	r, e := os.Stat(q)
	if errors.Is(e, os.ErrNotExist) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	return os.SameFile(l, r), nil
}
func export(o *observation, x options) (any, error) {
	mainPath, e := filepath.EvalSymlinks(x.db)
	if e != nil {
		return nil, e
	}
	for _, p := range []string{x.db, x.db + ".derived", mainPath + ".derived"} {
		same, e := alias(x.out, p)
		if e != nil {
			return nil, e
		}
		if same {
			return nil, errors.New("export path aliases database or sidecar")
		}
	}
	h, e := resolve(o, x.at)
	if e != nil {
		return nil, e
	}
	t, _, e := selected(o, h, x)
	if e != nil {
		return nil, e
	}
	c, e := o.Borrow(h)
	if e != nil {
		return nil, e
	}
	f, e := os.CreateTemp(filepath.Dir(x.out), ".aether-export-*")
	if e != nil {
		return nil, e
	}
	defer os.Remove(f.Name())
	enc := json.NewEncoder(f)
	n := 0
	var cause error
	lo, hi := bounds(t.TableID)
	e = prolly.Scan(o, c.TableRoot(), lo, hi, func(k, raw []byte) bool {
		v, err := record.Parse(t, raw)
		if err != nil {
			cause = err
			return false
		}
		fields := obj{}
		for _, f := range t.Fields {
			val := columnar.Read(v, f)
			var value any = val.Any()
			switch val.Type {
			case record.Int64, record.TimestampNS:
				value = strconv.FormatInt(int64(val.Bits), 10)
			case record.Uint64:
				value = strconv.FormatUint(val.Bits, 10)
			case record.Bytes:
				value = base64.StdEncoding.EncodeToString([]byte(val.Text))
			case record.Hash32:
				value = hex.EncodeToString([]byte(val.Text))
			case record.Float64:
				x := math.Float64frombits(val.Bits)
				if math.IsNaN(x) || math.IsInf(x, 0) {
					value = strconv.FormatFloat(x, 'g', -1, 64)
				}
			}
			fields[f.Name] = value
		}
		cause = enc.Encode(obj{"key": base64.StdEncoding.EncodeToString(k[5:]), "fields": fields})
		n++
		return cause == nil
	})
	if e = errors.Join(e, cause); e == nil {
		e = f.Sync()
	}
	e = errors.Join(e, f.Close())
	if e != nil {
		return nil, e
	}
	if e = os.Rename(f.Name(), x.out); e != nil {
		return nil, e
	}
	return obj{"rows": n, "commit": address(h)}, nil
}
func status(ctx context.Context, o *observation, x options, r a.Remote) (any, error) {
	h, e := resolve(o, "branch:"+x.branch)
	if e != nil {
		return nil, e
	}
	ref, e := r.GetRef(ctx, x.branch)
	if e != nil && !errors.Is(e, a.ErrBranchNotFound) {
		return nil, e
	}
	var peer a.Hash32
	if ref.Commit != nil {
		peer = *ref.Commit
	}
	commits := func(root a.Hash32) (map[a.Hash32]bool, bool) {
		out := map[a.Hash32]bool{}
		stack := []a.Hash32{root}
		complete := true
		for len(stack) > 0 {
			h := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if h == (a.Hash32{}) || out[h] {
				continue
			}
			out[h] = true
			v, e := o.Lookup(h)
			if e != nil || v.Kind() != chunk.Commit {
				complete = false
				continue
			}
			for i := range v.Len() {
				p := v.Parent(i)
				if o.Meta.Skip(chunk.Edge{Owner: h, Role: chunk.ParentRole, Slot: uint16(i)}, p) {
					complete = false
				} else {
					stack = append(stack, p)
				}
			}
		}
		return out, complete
	}
	left, ok := commits(h)
	right, other := commits(peer)
	count := func(left, right map[a.Hash32]bool) int {
		n := 0
		for h := range left {
			if !right[h] {
				n++
			}
		}
		return n
	}
	out := obj{"local_head": address(h), "remote_head": address(peer), "ahead": nil, "behind": nil, "boundaries": boundaries(o), "pending_cas": nil}
	if h == peer || ok && other {
		out["ahead"] = count(left, right)
		out["behind"] = count(right, left)
	} else {
		out["reason"] = "history unavailable locally"
		if h == (a.Hash32{}) {
			out["ahead"] = 0
		}
		if peer == (a.Hash32{}) {
			out["behind"] = 0
		}
	}
	if v, ok := o.Meta.Get(storage.BranchKey(5, r.ID(), x.branch)); ok {
		out["pending_cas"] = fmt.Sprintf("%x", v[32:48])
	}
	return out, nil
}
