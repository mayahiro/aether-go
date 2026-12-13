package codegen

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/storage"
)

type Options struct {
	In, Out, Lock, IR        string
	Check, AllowSearchChange bool
}

func pretty(x any) ([]byte, error) {
	b, e := json.MarshalIndent(x, "", "  ")
	return append(b, '\n'), e
}

type generationPath struct {
	dir, base           string
	parent, entry, file os.FileInfo
}

func inspectPaths(paths []string) (map[string]generationPath, error) {
	seen := make(map[string]generationPath, len(paths))
	for _, path := range paths {
		dir, base := filepath.Split(path)
		if dir == "" {
			dir = "."
		}
		dir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return nil, err
		}
		parent, err := os.Stat(dir)
		if err != nil {
			return nil, err
		}
		if !parent.IsDir() || base == "" || base == "." || base == ".." {
			return nil, fmt.Errorf("invalid generation path: %s", path)
		}
		entry, err := os.Lstat(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		file := entry
		if entry != nil && entry.Mode()&os.ModeSymlink != 0 {
			file, err = os.Stat(path)
			if err != nil {
				return nil, err
			}
		}
		for other, old := range seen {
			sameName := base == old.base || file == nil && old.file == nil && strings.EqualFold(base, old.base)
			if sameName && os.SameFile(parent, old.parent) || os.SameFile(file, old.file) {
				return nil, fmt.Errorf("overlapping paths: %s and %s", path, other)
			}
		}
		seen[path] = generationPath{dir, base, parent, entry, file}
	}
	return seen, nil
}

func recheckPaths(paths []string, prior map[string]generationPath) error {
	current, err := inspectPaths(paths)
	if err != nil {
		return err
	}
	same := func(a, b os.FileInfo) bool { return a == nil && b == nil || os.SameFile(a, b) }
	for path, p := range current {
		old := prior[path]
		if !os.SameFile(p.parent, old.parent) || !same(p.entry, old.entry) || !same(p.file, old.file) {
			return fmt.Errorf("generation path changed: %s", path)
		}
	}
	return nil
}

func Generate(o Options) error {
	if o.In == "" || o.Out == "" {
		return errors.New("--in and --out are required")
	}
	if o.Lock == "" {
		o.Lock = filepath.Join(filepath.Dir(o.In), "schema.lock.json")
	}
	paths := []string{o.In, o.Out, o.Lock, o.Lock + ".guard"}
	if o.IR != "" {
		paths = append(paths, o.IR)
	}
	checked, e := inspectPaths(paths)
	if e != nil {
		return e
	}
	if !o.Check {
		guard, e := guardLock(o.Lock + ".guard")
		if e != nil {
			return e
		}
		defer guard.Close()
		checked, e = inspectPaths(paths)
		if e != nil {
			return e
		}
	}
	data, e := os.ReadFile(o.In)
	if e != nil {
		return e
	}
	ir, e := Parse(data)
	if e != nil {
		return e
	}
	old, e := os.ReadFile(o.Lock)
	if e != nil && (!errors.Is(e, os.ErrNotExist) || o.Check) {
		return e
	}
	l, e := reconcile(old, ir, o.AllowSearchChange)
	if e != nil {
		return e
	}
	src, e := render(ir, l)
	if e != nil {
		return e
	}
	type output struct {
		path string
		data []byte
		temp string
		info os.FileInfo
	}
	outputs := []output{{path: o.Out, data: src}}
	if o.IR != "" {
		b, e := pretty(ir)
		if e != nil {
			return e
		}
		outputs = append(outputs, output{path: o.IR, data: b})
	}
	b, e := pretty(l)
	if e != nil {
		return e
	}
	outputs = append(outputs, output{path: o.Lock, data: b})
	for i := range outputs {
		x := &outputs[i]
		b, e := os.ReadFile(x.path)
		if e == nil && bytes.Equal(x.data, b) {
			if o.Check {
				continue
			}
			info, err := os.Stat(x.path)
			if err != nil {
				return err
			}
			if info.Mode().Perm() == 0o644 {
				continue
			}
		}
		if o.Check {
			return fmt.Errorf("%s is missing or stale", x.path)
		}
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return e
		}
		f, e := os.CreateTemp(checked[x.path].dir, ".aether-gen-*")
		if e != nil {
			return e
		}
		x.temp = f.Name()
		x.info, e = f.Stat()
		defer func() {
			if st, err := os.Lstat(x.temp); err == nil && os.SameFile(st, x.info) {
				os.Remove(x.temp)
			}
		}()
		if e == nil {
			_, e = f.Write(x.data)
		}
		if e == nil {
			e = f.Chmod(0o644)
		}
		if e == nil {
			e = f.Sync()
		}
		e = errors.Join(e, f.Close())
		if e != nil {
			return e
		}
	}
	for _, x := range outputs {
		if x.temp != "" {
			if e = recheckPaths(paths, checked); e != nil {
				return e
			}
			st, err := os.Lstat(x.temp)
			if err != nil {
				return err
			}
			if !os.SameFile(st, x.info) {
				return fmt.Errorf("generation candidate changed: %s", x.path)
			}
			dest := checked[x.path]
			if e = os.Rename(x.temp, filepath.Join(dest.dir, dest.base)); e != nil {
				return e
			}
			dest.entry, dest.file = st, st
			checked[x.path] = dest
		}
	}
	return nil
}
func guardLock(path string) (storage.File, error) {
	fs := storage.OSFS{}
	until := time.Now().Add(10 * time.Second)
	for {
		f, e := fs.CreateExclusive(path)
		if e == nil {
			return f, nil
		}
		if !errors.Is(e, os.ErrExist) {
			return nil, e
		}
		f, e = fs.OpenExistingOwned(path)
		if e == nil {
			return f, nil
		}
		if time.Now().After(until) {
			return nil, fmt.Errorf("generation lock: %w", e)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type goField struct {
	Name, GoType, Getter, Physical, Metric string
	ID                                     uint16
	Nullable, FTS, Vector                  bool
	Dimension                              int
}
type goTable struct {
	Name, Plural, Def, IndexSlice string
	Index                         int
	ID                            uint32
	Fields                        []goField
}

func render(ir IR, l Lock) ([]byte, error) {
	var buf bytes.Buffer
	imports := []string{"context"}
	if len(ir.GoNames) > 0 {
		imports = append(imports, "iter", "strings")
	}
	for _, t := range ir.Physical.Tables {
		if slices.ContainsFunc(t.Fields, func(f Field) bool { return f.Type == "bytes" }) {
			imports = append(imports, "bytes")
			break
		}
	}
	slices.Sort(imports)
	fmt.Fprintf(&buf, "// Code generated by aether-gen. DO NOT EDIT.\npackage %s\nimport (\n", ir.GoPackage)
	for _, path := range imports {
		fmt.Fprintf(&buf, "%q\n", path)
	}
	fmt.Fprint(&buf, "\naether \"github.com/mayahiro/aether-go\"\n)\n")
	fmt.Fprintf(&buf, "// AetherDSLVersion identifies the generated query metadata format.\nconst AetherDSLVersion = 1\n// SchemaHash identifies the latest schema chunk.\nconst SchemaHash=%q\n", ir.Physical.Hash)
	fmt.Fprintln(&buf, "var schemaHistory=[]aether.Schema{")
	for _, v := range l.Schemas {
		fmt.Fprintf(&buf, "{Version:%d,Tables:[]aether.TableSchema{", v.Version)
		for _, t := range v.Tables {
			fmt.Fprintf(&buf, "{TableID:%d,Name:%q,Fields:[]aether.FieldSchema{", t.ID, t.Name)
			for _, f := range t.Fields {
				fmt.Fprintf(&buf, "{FieldID:%d,Name:%q,Type:%d,Nullable:%t,Deprecated:%t},", f.ID, f.Name, types[f.Type], f.Nullable, f.Deprecated)
			}
			fmt.Fprint(&buf, "}},")
		}
		fmt.Fprintln(&buf, "}},")
	}
	fmt.Fprintln(&buf, "}\nvar latest = &schemaHistory[len(schemaHistory)-1]")
	hash, err := hex.DecodeString(ir.Physical.Hash)
	if err != nil {
		return nil, err
	}
	fmt.Fprint(&buf, "var digest=aether.Hash32{")
	for _, b := range hash {
		fmt.Fprintf(&buf, "0x%02x,", b)
	}
	fmt.Fprintln(&buf, "}")
	indexed := len(l.Indexes)+len(l.RetiredIndexes) > 0
	if indexed {
		renderIndexList(&buf, "declaredIndexes", l.Indexes)
		renderIndexList(&buf, "retiredIndexes", l.RetiredIndexes)
		fmt.Fprint(&buf, `
// RegisterSchema stages the generated schema and its indexes atomically.
func RegisterSchema(tx aether.WriteTx)error{return aether.RegisterSchemaWithIndexes(tx,*latest,declaredIndexes)}
// MigrateSchema advances the branch and backfills the declared indexes.
func MigrateSchema(ctx context.Context,db *aether.DB,branch string)(aether.Hash32,error){return aether.MigrateSchemaWithIndexes(ctx,db,branch,schemaHistory,declaredIndexes)}
// PruneIndexes removes explicitly retired definitions after old writers have stopped.
func PruneIndexes(ctx context.Context,db *aether.DB,branch string)(aether.Hash32,error){return aether.PruneIndexes(ctx,db,branch,retiredIndexes)}
`)
	} else {
		fmt.Fprint(&buf, `
// RegisterSchema stages the generated version in one transaction.
func RegisterSchema(tx aether.WriteTx)error{return tx.SetSchema(*latest)}
// MigrateSchema advances a branch through all missing physical versions.
func MigrateSchema(ctx context.Context, db *aether.DB, branch string)(aether.Hash32,error){return aether.MigrateSchema(ctx,db,branch,schemaHistory)}
`)
	}
	offset := 0
	for i, t := range ir.Physical.Tables {
		names := ir.GoNames[i]
		gt := goTable{Name: names.Table, Plural: names.Plural, Index: i, ID: t.ID, Def: "nil"}
		var d a.SearchDefinition
		for _, v := range ir.Search {
			if v.TableID == t.ID {
				d = v
				raw, _ := v.MarshalJSON()
				gt.Def = "aether.GeneratedSearchDefinition(" + strconv.Quote(string(raw)) + ")"
			}
		}
		for j, f := range t.Fields {
			n := names.Fields[j]
			typ := map[string]string{"timestamp_ns": "int64", "bytes": "[]byte", "hash32": "[32]byte"}[f.Type]
			if typ == "" {
				typ = f.Type
			}
			getter := map[string]string{"bool": "Bool", "int64": "Int64", "uint64": "Uint64", "float64": "Float64", "timestamp_ns": "TimestampNS", "bytes": "Bytes", "string": "String", "hash32": "Hash32"}[f.Type]
			g := goField{Name: n, GoType: typ, Getter: getter, Physical: f.Type, ID: f.ID, Nullable: f.Nullable, FTS: slices.Contains(d.IndexedFTS, f.ID)}
			if v := d.Vector; v != nil && (v.Field != nil && *v.Field == f.ID || v.AutoEmbedFromField != nil && *v.AutoEmbedFromField == f.ID) {
				g.Vector = true
				g.Metric = v.Metric
				g.Dimension = v.Dimension
			}
			gt.Fields = append(gt.Fields, g)
		}
		start := offset
		if indexed {
			offset += len(names.Indexes)
			gt.IndexSlice = fmt.Sprintf("declaredIndexes[%d:%d]", start, offset)
		}
		if e := tableTemplate.Execute(&buf, gt); e != nil {
			return nil, e
		}
		for j, name := range names.Indexes {
			renderIndexAPI(&buf, gt, name, l.Indexes[start+j], start+j)
		}
	}
	src, e := format.Source(buf.Bytes())
	if e != nil {
		return nil, e
	}
	_, e = parser.ParseFile(token.NewFileSet(), "generated.go", src, parser.DeclarationErrors)
	return src, e
}

var tableTemplate = template.Must(template.New("table").Parse(`
// {{.Name}}TableID identifies the physical table.
const {{.Name}}TableID uint32={{.ID}}
// {{.Name}}Key is an arbitrary nonempty physical key of up to 2043 bytes.
type {{.Name}}Key string
// {{.Name}} holds a complete row and its independent physical key.
type {{.Name}} struct{Key {{.Name}}Key
{{range .Fields}}{{.Name}} {{if .Nullable}}*{{end}}{{.GoType}}
{{end}}}
// {{.Name}}View borrows a validated row and its key for the reader's lifetime.
type {{.Name}}View struct{key {{.Name}}Key; row aether.RecordView}
// Key returns the borrowed physical key.
func(v {{.Name}}View)Key(){{.Name}}Key{return v.key}
// Copy returns an independently owned key and row.
func(v {{.Name}}View)Copy() {{.Name}} {
 out := {{.Name}}{Key:{{.Name}}Key(strings.Clone(string(v.key)))}
 {{range .Fields}}{{if .Nullable}}if x,ok:=v.{{.Name}}(); ok {
 {{if eq .Physical "string"}}x = strings.Clone(x){{else if eq .Physical "bytes"}}x = bytes.Clone(x){{end}}
 out.{{.Name}}=&x
 }{{else}}out.{{.Name}}={{if eq .Physical "string"}}strings.Clone(v.{{.Name}}()){{else if eq .Physical "bytes"}}bytes.Clone(v.{{.Name}}()){{else}}v.{{.Name}}(){{end}}{{end}}
 {{end}}return out
}
// {{.Name}}QueryName names the generated snapshot query.
const {{.Name}}QueryName={{printf "%q" .Plural}}
// {{.Name}}PrimaryKey selects a physical point or range.
const {{.Name}}PrimaryKey aether.PrimaryKey[{{.Name}}View,{{.Name}}Key]=0
var table{{.Name}}=&latest.Tables[{{.Index}}]
var search{{.Name}}={{if eq .Def "nil"}}(*aether.SearchDefinition)(nil){{else}}{{.Def}}{{end}}
{{range .Fields}}
// {{$.Name}}Field{{.Name}} selects a typed column. Its value is the field ID.
const {{$.Name}}Field{{.Name}} aether.Field[{{$.Name}}View,{{.GoType}}]={{.ID}}
const (
 {{$.Name}}Field{{.Name}}ID uint16={{.ID}}
 {{$.Name}}Field{{.Name}}Type={{printf "%q" .Physical}}
 {{$.Name}}Field{{.Name}}FTS={{.FTS}}
 {{$.Name}}Field{{.Name}}Vector={{.Vector}}
 {{$.Name}}Field{{.Name}}Dimension={{.Dimension}}
 {{$.Name}}Field{{.Name}}Metric={{printf "%q" .Metric}}
)
// {{.Name}} reads the borrowed {{.Physical}} column{{if .Nullable}} and reports a non-NULL value{{end}}.
func(v {{$.Name}}View){{.Name}}() {{if .Nullable}}({{.GoType}},bool){x,ok,_:=v.row.{{.Getter}}({{.ID}});return x,ok}{{else}}{{.GoType}}{x,_,_:=v.row.{{.Getter}}({{.ID}});return x}{{end}}
{{end}}
func view{{.Name}}(k string,r aether.RecordView){{.Name}}View{return {{.Name}}View{ {{.Name}}Key(k),r}}
// Put{{.Name}} stores the complete row using its physical key.
func Put{{.Name}}(tx aether.WriteTx,v {{.Name}})error{
 c,e:=aether.BindWriteTable{{if .IndexSlice}}WithIndexes{{end}}(tx,table{{.Name}},digest{{if .IndexSlice}},{{.IndexSlice}}{{end}});if e!=nil{return e}
 vals:=[{{len .Fields}}]any{ {{range .Fields}}{{if .Nullable}}nil{{else}}v.{{.Name}}{{end}},{{end}} }
 {{range .Fields}}{{if .Nullable}}if v.{{.Name}}!=nil{vals[{{.ID}}]=*v.{{.Name}}}
 {{end}}{{end}}return c.Put([]byte(v.Key),aether.RecordBuilder{Values:vals[:]})
}
// Get{{.Name}} reads a single key from the supplied snapshot.
func Get{{.Name}}(s aether.Snapshot,k {{.Name}}Key)({{.Name}}View,bool,error){
 c,e:=aether.BindTable(s,table{{.Name}});if e!=nil{return {{.Name}}View{},false,e}
 r,ok,e:=c.Get([]byte(k));if !ok||e!=nil{return {{.Name}}View{},false,e};return view{{.Name}}(strings.Clone(string(k)),r),true,nil
}
// Get{{.Name}}Tx reads a staged row until the next mutation or callback return.
func Get{{.Name}}Tx(tx aether.WriteTx,k {{.Name}}Key)({{.Name}}View,bool,error){
 c,e:=aether.BindTxTable(tx,table{{.Name}});if e!=nil{return {{.Name}}View{},false,e}
 r,ok,e:=c.Get([]byte(k));if !ok||e!=nil{return {{.Name}}View{},false,e};return view{{.Name}}(strings.Clone(string(k)),r),true,nil
}
// Delete{{.Name}} deletes a physical key in the supplied transaction.
func Delete{{.Name}}(tx aether.WriteTx,k {{.Name}}Key)error{
 c,e:=aether.BindWriteTable{{if .IndexSlice}}WithIndexes{{end}}(tx,table{{.Name}},digest{{if .IndexSlice}},{{.IndexSlice}}{{end}});if e!=nil{return e};return c.Delete([]byte(k))
}
// {{.Plural}} borrows a snapshot for typed iteration, aggregates and search.
func {{.Plural}}(s aether.Snapshot,opts ...aether.QueryOption)aether.TypedQuery[{{.Name}}View]{return aether.TypedRows(s,table{{.Name}},view{{.Name}},search{{.Name}},opts...)}
// {{.Plural}}Tx reads staged rows in the caller's transaction.
func {{.Plural}}Tx(tx aether.WriteTx)aether.TypedQuery[{{.Name}}View]{return aether.TypedTxRows(tx,table{{.Name}},view{{.Name}})}
// Diff{{.Plural}} compares committed rows, borrowing values during each yield.
func Diff{{.Plural}}(ctx context.Context,src aether.DiffSource,from,to aether.Hash32)iter.Seq2[aether.TypedDiffEntry[{{.Name}}Key,{{.Name}}View],error] {
 return aether.TypedDiffCommits[{{.Name}}Key](ctx,src,table{{.Name}},view{{.Name}},from,to)
}
// Diff{{.Plural}}Branches compares both branch heads from one generation per iteration.
func Diff{{.Plural}}Branches(ctx context.Context,src aether.DiffSource,from,to string)iter.Seq2[aether.TypedDiffEntry[{{.Name}}Key,{{.Name}}View],error] {
 return aether.TypedDiffBranches[{{.Name}}Key](ctx,src,table{{.Name}},view{{.Name}},from,to)
}
`))
