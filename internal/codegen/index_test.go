package codegen

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	a "github.com/mayahiro/aether-go"
)

func TestIndexPortableIRAndLock(t *testing.T) {
	raw, err := os.ReadFile("../../spec/vectors/secondary_index_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Input    json.RawMessage   `json:"schema_input"`
		IR       IR                `json:"schema_ir"`
		Rejected []json.RawMessage `json:"rejected_indexes"`
	}
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	ir, err := Parse(v.Input)
	if err != nil || !reflect.DeepEqual(ir, v.IR) {
		t.Fatal(ir, v.IR, err)
	}
	var doc struct {
		Tables []map[string]json.RawMessage `json:"tables"`
	}
	if err = json.Unmarshal(v.Input, &doc); err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err = json.Unmarshal(v.Input, &top); err != nil {
		t.Fatal(err)
	}
	for _, bad := range append(v.Rejected, json.RawMessage("[{\"id\":1,\"go_name\":\"X\",\"fields\":[{\"id\":0}]}]")) {
		for _, t := range doc.Tables {
			if string(t["id"]) == "1" {
				t["indexes"] = bad
			}
		}
		top["tables"], _ = json.Marshal(doc.Tables)
		raw, _ := json.Marshal(top)
		if _, e := Parse(raw); e == nil {
			t.Fatal("invalid declaration accepted", string(bad))
		}
	}
	l, err := reconcile(nil, ir, false)
	if err != nil {
		t.Fatal(err)
	}
	old, _ := pretty(l)
	next := ir
	next.Indexes = nil
	retired, err := reconcile(old, next, false)
	if err != nil || len(retired.RetiredIndexes) != 1 {
		t.Fatal(retired, err)
	}
	prior, _ := pretty(retired)
	if _, e := reconcile(prior, ir, false); !errors.Is(e, a.ErrIncompatibleIndex) {
		t.Fatal("reused retired ID", e)
	}
	next = ir
	next.Indexes = append([]Index(nil), ir.Indexes...)
	next.Indexes[0].Unique = true
	if _, e := reconcile(old, next, false); !errors.Is(e, a.ErrIncompatibleIndex) {
		t.Fatal("changed definition", e)
	}
	var schema input
	if err = json.Unmarshal(v.Input, &schema); err != nil {
		t.Fatal(err)
	}
	schema.SchemaVersion++
	for i := range schema.Tables {
		if schema.Tables[i].ID == 1 {
			for j := range schema.Tables[i].Fields {
				if schema.Tables[i].Fields[j].ID == 0 {
					schema.Tables[i].Fields[j].Deprecated = true
				}
			}
		}
	}
	evolved, _ := pretty(schema)
	changed, err := Parse(evolved)
	if err != nil {
		t.Fatal(err)
	}
	if _, e := reconcile(old, changed, false); e != nil {
		t.Fatal("existing deprecated", e)
	}
	changed.Indexes[0].IndexID++
	if _, e := reconcile(old, changed, false); !errors.Is(e, a.ErrInvalidIndex) {
		t.Fatal("new deprecated", e)
	}
}
func TestGeneratedIndexExternal(t *testing.T) {
	root, e := filepath.Abs("../..")
	if e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	model := filepath.Join(dir, "model")
	if e = os.Mkdir(model, 0700); e != nil {
		t.Fatal(e)
	}
	write := func(p, s string) {
		t.Helper()
		if e := os.WriteFile(filepath.Join(dir, p), []byte(s), 0600); e != nil {
			t.Fatal(e)
		}
	}
	write("go.mod", "module example.org/indexed\n\ngo 1.26\n\nrequire github.com/mayahiro/aether-go v0.0.0\nreplace github.com/mayahiro/aether-go => "+filepath.ToSlash(root)+"\n")
	var schema input
	if err := json.Unmarshal(example(t), &schema); err != nil {
		t.Fatal(err)
	}
	schema.Tables[0].Indexes = []inputIndex{{ID: 1, Name: "note_amount", Fields: []IndexField{{2, false}, {1, true}}}, {ID: 2, Name: "token", Unique: true, Fields: []IndexField{{0, false}}}}
	opts := Options{In: filepath.Join(model, "in.json"), Out: filepath.Join(model, "generated.go")}
	generate := func() {
		p, _ := pretty(schema)
		write("model/in.json", string(p))
		if err := Generate(opts); err != nil {
			t.Fatal(err)
		}
	}
	generate()
	tool := filepath.Join(dir, "aether-fuse")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", tool, "./cmd/aether-fuse")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	run := func(fail string, args ...string) {
		t.Helper()
		c := exec.CommandContext(t.Context(), "go", args...)
		c.Dir = dir
		c.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOTOOLCHAIN=local", "CGO_ENABLED=0")
		out, e := c.CombinedOutput()
		if fail == "" && e != nil || fail != "" && (e == nil || !strings.Contains(string(out), fail)) {
			t.Fatal(args, e, string(out))
		}
	}
	write("client.go", `package indexed

import (
	m "example.org/indexed/model"
	a "github.com/mayahiro/aether-go"
)

func Counts(s a.Snapshot) (uint64, uint64, error) {
	rows, err := m.Orders(s).Filter(m.OrderPrimaryKey.EQ("one")).Count()
	if err != nil {
		return 0, 0, err
	}
	entries, err := m.OrdersByNoteAmount(s).IsNull().GE(1).Count()
	return rows, entries, err
}
`)
	write("client_test.go", `package indexed_test
import("testing"; "errors"; "path/filepath"; plain "github.com/mayahiro/aether-go/examples/orders"; client "example.org/indexed"; m "example.org/indexed/model"; a "github.com/mayahiro/aether-go")
func TestGeneratedUniqueViolation(t *testing.T) {
	db, err := a.Open(filepath.Join(t.TempDir(), "db"), nil)
	if err != nil { t.Fatal(err) }
	defer db.Close()
	check := func(err error) {
		t.Helper()
		var v *a.UniqueViolationError
		if !errors.Is(err, a.ErrUniqueViolation) || !errors.As(err, &v) || v.TableID != 1 || v.IndexID != 2 || string(v.Key) != "two" || string(v.ExistingKey) != "one" {
			t.Fatalf("unexpected violation %#v (%v)", v, err)
		}
	}
	_, err = db.Update("main", func(tx a.WriteTx) error {
		if err := plain.RegisterSchema(tx); err != nil { return err }
		for _, k := range []string{"one", "two"} {
			if err := plain.PutOrder(tx, plain.Order{Key:plain.OrderKey(k), ID:"duplicate"}); err != nil { return err }
		}
		return nil
	})
	if err != nil { t.Fatal(err) }
	_, err = db.Update("main", m.RegisterSchema)
	check(err)
	_, err = m.MigrateSchema(t.Context(), db, "main")
	check(err)
	_, err = db.Update("main", func(tx a.WriteTx) error {
		c, err := tx.Table(1)
		if err != nil { return err }
		if err := c.Delete([]byte("two")); err != nil { return err }
		if err := m.RegisterSchema(tx); err != nil { return err }
		return m.PutOrder(tx, m.Order{Key:"two", ID:"duplicate"})
	})
	check(err)
}
func TestMixed(t *testing.T){
 db,e:=a.Open(filepath.Join(t.TempDir(),"db"),nil);if e!=nil{t.Fatal(e)};defer db.Close()
 h,e:=db.Update("main",func(tx a.WriteTx)error{if e:=m.RegisterSchema(tx);e!=nil{return e};if e:=m.PutOrder(tx,m.Order{Key:"one",ID:"one",Amount:1});e!=nil{return e};v,ok,e:=m.GetOrderByTokenTx(tx,"one");if !ok||e!=nil||v.Key()!="one"{t.Fatal(v,ok,e)};return nil});if e!=nil{t.Fatal(e)}
 s,e:=db.SnapshotAt(h);if e!=nil{t.Fatal(e)};defer s.Close()
 rows,n,e:=client.Counts(s);if rows!=1||n!=1||e!=nil{t.Fatal(rows,n,e)}
 q:=m.OrdersByNoteAmount(s).IsNull().Between(1,3)
 for row,e:=range q.Where(func(v m.OrderView)bool{return v.Amount()==1}).Iter(){if e!=nil||row.Key()!="one"{t.Fatal(row,e)}}
 n,e=q.Count();if n!=1||e!=nil{t.Fatal(n,e)}
 v,ok,e:=m.GetOrderByToken(s,"one");if !ok||e!=nil||v.Key()!="one"{t.Fatal(ok,e)}
}
`)
	run("", "build", "-toolexec="+tool, "./...")
	run("", "test", "-count=1", "-toolexec="+tool, ".")
	write("bad.go", "package indexed\nimport(m \"example.org/indexed/model\";a \"github.com/mayahiro/aether-go\")\nfunc invalid(s a.Snapshot){_=m.OrdersByNoteAmount(s).EQ(\"x\").GE(1).EQ(2)}")
	run("EQ undefined", "build", ".")
	write("bad.go", "package indexed\nimport(m \"example.org/indexed/model\";a \"github.com/mayahiro/aether-go\")\nfunc invalid(s a.Snapshot){_=m.OrdersByNoteAmount(s).Where(func(m.OrderView)bool{return true}).Keys()}")
	run("Keys undefined", "build", ".")
	write("bad.go", "package indexed")
	write("client.go", "package indexed")
	schema.Tables[0].Indexes = nil
	generate()
	lock, err := os.ReadFile(filepath.Join(model, "schema.lock.json"))
	if err != nil || !bytes.Contains(lock, []byte("\"retired_indexes\"")) {
		t.Fatal(err)
	}
	write("client_test.go", `package indexed_test
import("testing";"path/filepath";m "example.org/indexed/model";a "github.com/mayahiro/aether-go")
func TestRetired(t *testing.T){db,e:=a.Open(filepath.Join(t.TempDir(),"db"),nil);if e!=nil{t.Fatal(e)};defer db.Close();h,e:=m.MigrateSchema(t.Context(),db,"main");if e!=nil{t.Fatal(e)}
 _,e=db.Update("main",func(tx a.WriteTx)error{return a.EnsureIndexes(tx,[]a.IndexDefinition{{TableID:1,IndexID:2,Unique:true,Columns:[]a.IndexColumn{{FieldID:0}}}})});if e!=nil{t.Fatal(e)}
 p,e:=m.PruneIndexes(t.Context(),db,"main");if e!=nil||p==h{t.Fatal(e)};q,e:=m.PruneIndexes(t.Context(),db,"main");if e!=nil||q!=p{t.Fatal(e)}}
`)
	run("", "test", "-count=1", ".")
}

func TestGeneratedIndexNameConflicts(t *testing.T) {
	var src input
	if err := json.Unmarshal(example(t), &src); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"TokenTx", "TokenColumn1"} {
		src.Tables[0].Indexes = []inputIndex{{ID: 1, Name: "token", Fields: []IndexField{{ID: 0}}}, {ID: 2, Name: name, Fields: []IndexField{{ID: 1}}}}
		p, _ := pretty(src)
		if _, e := Parse(p); e == nil || !strings.Contains(e.Error(), "duplicate generated name") {
			t.Fatal(name, e)
		}
	}
}
