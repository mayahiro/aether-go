package codegen

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	aether "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestPortableIR(t *testing.T) {
	data, e := os.ReadFile("../../spec/vectors/schema_ir_v1.json")
	if e != nil {
		t.Fatal(e)
	}
	var fixture struct {
		Version int
		Cases   []struct {
			Input json.RawMessage
			IR    IR
			Chunk string
		}
		Rejected []json.RawMessage
	}
	if e = json.Unmarshal(data, &fixture); e != nil {
		t.Fatal(e)
	}
	var old []byte
	for _, v := range fixture.Cases {
		got, e := Parse(v.Input)
		if e != nil || !reflect.DeepEqual(v.IR, got) {
			t.Fatal(got, e)
		}
		s, e := got.Physical.schema()
		if e != nil {
			t.Fatal(e)
		}
		raw, e := chunk.EncodeSchema(s)
		if e != nil || hex.EncodeToString(raw) != v.Chunk {
			t.Fatal("canonical chunk", e)
		}
		lock, e := reconcile(old, got, false)
		if e != nil {
			t.Fatal(e)
		}
		old, _ = pretty(lock)
	}
	for _, bad := range fixture.Rejected {
		if _, e := Parse(bad); e == nil {
			t.Fatal("invalid input accepted")
		}
	}
}
func example(t *testing.T) []byte {
	t.Helper()
	data, e := os.ReadFile("../../examples/orders/orders.aether.schema.json")
	if e != nil {
		t.Fatal(e)
	}
	return data
}
func TestSchemaLock(t *testing.T) {
	data := example(t)
	ir, e := Parse(data)
	if e != nil {
		t.Fatal(e)
	}
	l, e := reconcile(nil, ir, false)
	if e != nil {
		t.Fatal(e)
	}
	old, _ := pretty(l)
	for _, tc := range []struct {
		name   string
		change func(*input)
		permit bool
	}{
		{"rename table", func(x *input) { x.Tables[0].Name = "Other" }, false},
		{"remove table", func(x *input) { x.Tables = nil; x.Search = nil }, false},
		{"change id", func(x *input) { x.Tables[0].ID = 7; x.Search = nil }, false},
		{"rename field", func(x *input) { x.Tables[0].Fields[0].Name = "other" }, false},
		{"field type", func(x *input) { x.Tables[0].Fields[1].Type = "uint64" }, false},
		{"nullable", func(x *input) { x.Tables[0].Fields[0].Nullable = true }, false},
		{"required", func(x *input) { x.Tables[0].Fields[2].Nullable = false }, false},
		{"key", func(x *input) { x.Tables[0].PrimaryKey.Type = "string" }, false},
		{"delete field", func(x *input) { x.Tables[0].Fields = x.Tables[0].Fields[:3]; x.Search = nil }, false},
		{"remove FTS", func(x *input) { x.Search[0].IndexedFTS = nil }, true},
		{"vector dimension", func(x *input) { x.Search[0].Vector.Dimension++ }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var x input
			json.Unmarshal(data, &x)
			tc.change(&x)
			b, _ := json.Marshal(x)
			new, e := Parse(b)
			if e == nil {
				_, e = reconcile(old, new, false)
			}
			if e == nil {
				t.Fatal("unexpected compatibility")
			}
			if tc.permit {
				if _, e = reconcile(old, new, true); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
	for _, bad := range []string{strings.Replace(string(data), "\"id\": 0", "\"id\": 0, \"id\": 0", 1), strings.Replace(string(data), "\"id\": 0", "\"default\": 2, \"id\": 0", 1)} {
		if _, e := Parse([]byte(bad)); e == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
	l.Schemas[0].Hash = strings.Repeat("0", 64)
	b, _ := pretty(l)
	if _, e = reconcile(b, ir, true); e == nil {
		t.Fatal("invalid history digest")
	}
	var x input
	json.Unmarshal(data, &x)
	x.SchemaVersion = 2
	b, _ = json.Marshal(x)
	ir, _ = Parse(b)
	if _, e = reconcile(nil, ir, true); e == nil {
		t.Fatal("missing history")
	}
}
func TestGenerateOverlappingPaths(t *testing.T) {
	for _, pair := range []string{"out-lock", "out-ir", "lock-ir", "out-guard", "ir-guard", "case", "existing"} {
		t.Run(pair, func(t *testing.T) {
			dir := t.TempDir()
			link := filepath.Join(dir, "alias")
			if err := os.Symlink(dir, link); err != nil {
				t.Fatal(err)
			}
			o := Options{In: filepath.Join(dir, "schema.json"), Out: filepath.Join(dir, "store.go"), Lock: filepath.Join(dir, "lock.json"), IR: filepath.Join(dir, "ir.json")}
			if err := os.WriteFile(o.In, example(t), 0600); err != nil {
				t.Fatal(err)
			}
			switch pair {
			case "out-lock":
				o.Out = filepath.Join(link, "lock.json")
			case "out-ir":
				o.IR = filepath.Join(link, "store.go")
			case "lock-ir":
				o.IR = filepath.Join(link, "lock.json")
			case "out-guard":
				o.Out = filepath.Join(link, "lock.json.guard")
			case "ir-guard":
				o.IR = filepath.Join(link, "lock.json.guard")
			case "case":
				o.IR = filepath.Join(link, "STORE.GO")
			case "existing":
				if err := os.Link(o.In, o.Out); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := Generate(o); err == nil || !strings.Contains(err.Error(), "overlapping paths") {
				t.Fatal(err)
			}
			if after, err := os.ReadDir(dir); err != nil || len(after) != len(before) {
				t.Fatal("unexpected output", after, err)
			}
		})
	}
}

func TestGenerationPathReplacement(t *testing.T) {
	dir := t.TempDir()
	out, lock := filepath.Join(dir, "store.go"), filepath.Join(dir, "lock")
	paths := []string{out, lock}
	if err := os.WriteFile(lock, nil, 0600); err != nil {
		t.Fatal(err)
	}
	checked, err := inspectPaths(paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Link(lock, out); err != nil {
		t.Fatal(err)
	}
	if err := recheckPaths(paths, checked); err == nil || !strings.Contains(err.Error(), "overlapping paths") {
		t.Fatal(err)
	}
	if err := os.Rename(out, out+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := recheckPaths(paths, checked); err == nil || !strings.Contains(err.Error(), "path changed") {
		t.Fatal(err)
	}
}

func TestGenerateCheckAndConcurrency(t *testing.T) {
	d := t.TempDir()
	o := Options{In: filepath.Join(d, "schema.json"), Out: filepath.Join(d, "store.go"), Lock: filepath.Join(d, "lock.json"), IR: filepath.Join(d, "ir.json")}
	if e := os.WriteFile(o.In, example(t), 0600); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if e := Generate(o); e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	guard := o.Lock + ".guard"
	info, err := os.Stat(guard)
	if err != nil || !info.Mode().IsRegular() || info.Size() != 0 {
		t.Fatal("generation guard", info, err)
	}
	if err := os.Remove(guard); err != nil {
		t.Fatal(err)
	}
	o.Check = true
	if e := Generate(o); e != nil {
		t.Fatal(e)
	}
	if _, err := os.Lstat(guard); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("check created guard", err)
	}
	src, _ := os.ReadFile(o.Out)
	reference, _ := os.ReadFile("../../examples/orders/store_aether.go")
	if !bytes.Equal(src, reference) {
		t.Fatal("generated example stale")
	}
	var x input
	json.Unmarshal(example(t), &x)
	slices.Reverse(x.Tables[0].Fields)
	b, _ := json.Marshal(x)
	os.WriteFile(o.In, b, 0600)
	if e := Generate(o); e != nil {
		t.Fatal(e)
	}
	os.WriteFile(o.Out, []byte("stale"), 0600)
	if e := Generate(o); e == nil {
		t.Fatal("accepted stale output")
	}
	b, _ = os.ReadFile(o.Out)
	if string(b) != "stale" {
		t.Fatal("check modified output")
	}
	o.Check = false
	if e := Generate(o); e != nil {
		t.Fatal(e)
	}
	b, _ = os.ReadFile(o.Out)
	if !bytes.Equal(b, src) {
		t.Fatal("nondeterministic regeneration")
	}
}

func TestGeneratedImportsAndModes(t *testing.T) {
	for _, variant := range []string{"bytes", "no-bytes", "empty"} {
		t.Run(variant, func(t *testing.T) {
			dir := t.TempDir()
			o := Options{In: filepath.Join(dir, "schema.json"), Out: filepath.Join(dir, "store.go"), IR: filepath.Join(dir, "ir.json")}
			var schema input
			if err := json.Unmarshal(example(t), &schema); err != nil {
				t.Fatal(err)
			}
			imports := []string{"context"}
			switch variant {
			case "empty":
				schema.Tables, schema.Search = []inputTable{}, []aether.SearchDefinition{}
			case "no-bytes":
				schema.Tables[0].Fields = schema.Tables[0].Fields[:1]
				schema.Search = []aether.SearchDefinition{}
				imports = append(imports, "iter", "strings")
			case "bytes":
				imports = []string{"bytes", "context", "iter", "strings"}
			}
			input, err := json.Marshal(schema)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(o.In, input, 0600); err != nil {
				t.Fatal(err)
			}
			lock := filepath.Join(dir, "schema.lock.json")
			outputs := []string{o.Out, lock, o.IR}
			for i := range 2 {
				if err := Generate(o); err != nil {
					t.Fatal(err)
				}
				for _, path := range append(slices.Clone(outputs), lock+".guard") {
					want := os.FileMode(0o644)
					if path == lock+".guard" {
						want = 0o600
					}
					info, err := os.Stat(path)
					if err != nil || info.Mode().Perm() != want {
						t.Fatal(path, info, err)
					}
					if i == 0 && want == 0o644 {
						if err := os.Chmod(path, 0o600); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			src, err := os.ReadFile(o.Out)
			want := "import (\n\t\"" + strings.Join(imports, "\"\n\t\"") + "\"\n\n\taether \"github.com/mayahiro/aether-go\"\n)"
			if err != nil || !strings.Contains(string(src), want) {
				t.Fatalf("expected import group:\n%s\n%v\n%s", want, err, src)
			}
		})
	}
}

func TestGeneratedWideTable(t *testing.T) {
	dir := t.TempDir()
	root, e := filepath.Abs("../..")
	if e != nil {
		t.Fatal(e)
	}
	write := func(name string, data []byte) {
		t.Helper()
		if e := os.WriteFile(filepath.Join(dir, name), data, 0600); e != nil {
			t.Fatal(e)
		}
	}
	write("go.mod", []byte("module wide.test/app\n\ngo 1.26\n\nrequire github.com/mayahiro/aether-go v0.0.0\nreplace github.com/mayahiro/aether-go => "+filepath.ToSlash(root)+"\n"))
	in := input{SpecVersion: 1, Package: "wide", Tables: []inputTable{{ID: 1, Name: "Item", PrimaryKey: Key{"collection_key", "bytes"}}}}
	for i := range 64 {
		in.Tables[0].Fields = append(in.Tables[0].Fields, inputField{Field: Field{ID: uint16(i), Name: fmt.Sprintf("f%d", i), Type: "string", Nullable: i > 0}})
	}
	in.Tables[0].Fields[63].Type = "float64"
	values := inputTable{ID: 2, Name: "ValueSet", PrimaryKey: Key{"collection_key", "bytes"}}
	for _, nullable := range []bool{false, true} {
		for i, kind := range []string{"bool", "int64", "uint64", "float64", "timestamp_ns", "bytes", "string", "hash32"} {
			name := []string{"flag", "signed", "unsigned", "number", "stamp", "data", "text", "digest"}[i]
			if nullable {
				name = "maybe_" + name
			}
			values.Fields = append(values.Fields, inputField{Field: Field{ID: uint16(len(values.Fields)), Name: name, Type: kind, Nullable: nullable}})
		}
	}
	in.Tables = append(in.Tables, values)
	in.Search = []aether.SearchDefinition{}
	o := Options{In: filepath.Join(dir, "schema.json"), Out: filepath.Join(dir, "rows.go")}
	for i := 1; i <= 3; i++ {
		in.SchemaVersion = uint32(i)
		if i == 2 {
			in.Tables[0].Fields = append(in.Tables[0].Fields, inputField{Field: Field{ID: 64, Name: "extra", Type: "bytes", Nullable: true}})
		}
		if i == 3 {
			in.Tables[0].Fields[1].Deprecated = true
		}
		b, e := json.Marshal(in)
		if e != nil {
			t.Fatal(e)
		}
		write("schema.json", b)
		if e = Generate(o); e != nil {
			t.Fatal(e)
		}
	}
	write("wide_test.go", []byte(`package wide

import (
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"testing"

	a "github.com/mayahiro/aether-go"
)

func TestOwnedValues(t *testing.T) {
	db, err := a.Open(filepath.Join(t.TempDir(), "values"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	full := ValueSet{Key: "full", Flag: true, Signed: -31, Unsigned: 13, Number: 2.25, Stamp: -572, Data: []byte{1, 2}, Text: "text", Digest: [32]byte{91}}
	full.MaybeFlag, full.MaybeSigned, full.MaybeUnsigned = &full.Flag, &full.Signed, &full.Unsigned
	full.MaybeNumber, full.MaybeStamp = &full.Number, &full.Stamp
	full.MaybeData, full.MaybeText, full.MaybeDigest = &full.Data, &full.Text, &full.Digest
	empty := ValueSet{Key: "empty", Data: []byte{}}
	nonNull := ValueSet{Key: "nonNull", Data: []byte{}, MaybeText: &empty.Text, MaybeData: &empty.Data}
	want := []ValueSet{full, empty, nonNull}
	if _, err = MigrateSchema(t.Context(), db, "main"); err != nil {
		t.Fatal(err)
	}
	head, err := db.Update("main", func(tx a.WriteTx) error {
		for _, v := range want {
			if err := PutValueSet(tx, v); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := db.SnapshotAt(head)
	if err != nil {
		t.Fatal(err)
	}
	var got []ValueSet
	for _, expected := range want {
		view, ok, err := GetValueSet(snap, expected.Key)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		got = append(got, view.Copy())
	}
	got[0].Data[0] = 17
	if (*got[0].MaybeData)[0] != 1 {
		t.Fatal("shared byte fields")
	}
	got[0].Data[0] = 1
	if _, err = db.Compact(t.Context(), a.RetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if err = snap.Close(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || !reflect.DeepEqual((ValueSetView{}).Copy(), ValueSet{}) {
		t.Fatal(got)
	}
	var ended a.WriteTx
	stop := errors.New("stop")
	_, err = db.Update("main", func(tx a.WriteTx) error {
		ended = tx
		full.Signed = 9
		if err := PutValueSet(tx, full); err != nil {
			return err
		}
		v, ok, err := GetValueSetTx(tx, "full")
		if err != nil || !ok || v.Signed() != 9 {
			t.Fatal(ok, err)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if _, _, err = GetValueSetTx(ended, "full"); !errors.Is(err, a.ErrClosed) {
		t.Fatal(err)
	}
	err = db.View("main", func(s a.Snapshot) error {
		v, ok, err := GetValueSet(s, "full")
		if err != nil || !ok || v.Signed() != -31 {
			t.Fatal(ok, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestWide(t *testing.T) {
	db, err := a.Open(filepath.Join(t.TempDir(), "data"), nil)
	if err != nil { t.Fatal(err) }
	defer db.Close()
	head, err := db.Update("main", func(tx a.WriteTx) error {
		if err := tx.SetSchema(schemaHistory[0]); err != nil { return err }
		if _, _, err := GetItemTx(tx, "old"); !errors.Is(err, a.ErrIncompatibleSchema) { t.Fatal(err) }
		c, err := tx.Table(1)
		if err != nil { return err }
		return c.Put([]byte("old"), a.RecordBuilder{Values: []any{"x"}})
	})
	if err != nil { t.Fatal(err) }
	old, err := db.SnapshotAt(head)
	if err != nil { t.Fatal(err) }
	defer old.Close()
	if _, _, err = GetItem(old, "old"); !errors.Is(err, a.ErrIncompatibleSchema) { t.Fatal(err) }
	if _, err = MigrateSchema(t.Context(), db, "main"); err != nil { t.Fatal(err) }
	head, err = db.Update("main", func(tx a.WriteTx) error {
		empty, nan := []byte{}, math.NaN()
		return PutItem(tx, Item{Key: "new", F0: "y", F63: &nan, Extra: &empty})
	})
	if err != nil { t.Fatal(err) }
	snap, err := db.SnapshotAt(head)
	if err != nil { t.Fatal(err) }
	defer snap.Close()
	for _, key := range []ItemKey{"old", "new"} {
		row, ok, err := GetItem(snap, key)
		if !ok || err != nil { t.Fatal(err) }
		value, present := row.Extra()
		if present != (key == "new") || len(value) != 0 { t.Fatal(key, value, present) }
		if n := testing.AllocsPerRun(25, func(){ _, _ = row.Extra(); _ = row.Key(); _ = row.F0() }); n != 0 { t.Fatal(n) }
	}
	sum, err := Items(snap).Sum(ItemFieldF63)
	if err != nil || math.Float64bits(sum.(float64)) != 0x7ff8000000000000 { t.Fatal(sum, err) }
	n, err := Items(snap).Filter(ItemFieldF63.IsNull()).Count()
	if err != nil || n != 1 { t.Fatal(n, err) }
	n, err = Items(snap).AllowFullScan().Where(func(v ItemView) bool { return v.F0() == "y" }).Count()
	if err != nil || n != 1 { t.Fatal(n, err) }
}
`))
	bin := filepath.Join(dir, "aether-fuse")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./cmd/aether-fuse")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	for _, args := range [][]string{{"test", "."}, {"test", "-toolexec=" + bin, "."}} {
		c := exec.CommandContext(t.Context(), "go", args...)
		c.Dir = dir
		c.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOTOOLCHAIN=local", "CGO_ENABLED=0")
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}
}

func TestGeneratedIdentifierSpace(t *testing.T) {
	for n, p := range map[string]string{"Series": "Serieses", "Actress": "Actresses", "ActressAlias": "ActressAliases", "Key": "Keys", "Day": "Days", "Box": "Boxes", "Quiz": "Quizes", "Match": "Matches", "Brush": "Brushes", "Category": "Categories", "Entry": "Entries", "A1y": "A1ys"} {
		if got, err := pluralName(n, ""); err != nil || got != p {
			t.Fatal(n, got, err)
		}
	}
	for lower, abbr := range initialisms {
		got, err := exported("my_"+lower, "")
		if err != nil || got != "My"+abbr {
			t.Fatal(lower, got, err)
		}
	}
	for _, name := range []string{"Order", "OrderKey", "DiffLogs", "GetOrderTx", "OrderFieldIDType", "AetherDSLVersion", "private"} {
		var in input
		json.Unmarshal(example(t), &in)
		in.Tables[0].GoPlural = name
		if name == "DiffLogs" {
			in.Tables = append(in.Tables, inputTable{ID: 2, Name: "Log", PrimaryKey: in.Tables[0].PrimaryKey, Fields: in.Tables[0].Fields})
		}
		raw, _ := json.Marshal(in)
		if _, err := Parse(raw); err == nil {
			t.Fatal(name)
		}
	}
	var in input
	json.Unmarshal(example(t), &in)
	in.Tables[0].Fields[0].GoName = "Copy"
	raw, _ := json.Marshal(in)
	if _, err := Parse(raw); err == nil {
		t.Fatal("reserved field")
	}
	for _, tables := range [][]inputTable{{}, {{ID: 1, Name: "Row", PrimaryKey: Key{"collection_key", "bytes"}, Fields: []inputField{{Field: Field{ID: 0, Name: "n", Type: "int64"}}}}}} {
		raw, _ := json.Marshal(input{SpecVersion: 1, SchemaVersion: 1, Package: "model", Tables: tables, Search: []aether.SearchDefinition{}})
		ir, err := Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		lock, err := reconcile(nil, ir, false)
		if err != nil {
			t.Fatal(err)
		}
		src, err := render(ir, lock)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(src, []byte("\"bytes\"")) || bytes.Contains(src, []byte("\"iter\"")) != (len(tables) > 0) {
			t.Fatal(string(src))
		}
	}
}
