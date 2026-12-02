package codegen

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/token"
	"io"
	"reflect"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/record"
)

type Field struct {
	ID         uint16 `json:"id"`
	Name       string `json:"name"`
	Type       string `json:"type"`
	Nullable   bool   `json:"nullable"`
	Deprecated bool   `json:"deprecated"`
}
type Table struct {
	ID     uint32  `json:"id"`
	Name   string  `json:"name"`
	Fields []Field `json:"fields"`
}
type Key struct {
	Source string `json:"source"`
	Type   string `json:"type"`
}
type Primary struct {
	TableID uint32 `json:"table_id"`
	Key
}
type Version struct {
	Version uint32  `json:"version"`
	Tables  []Table `json:"tables"`
	Hash    string  `json:"hash"`
}
type Lock struct {
	LockVersion uint32               `json:"lock_version"`
	Schemas     []Version            `json:"schemas"`
	PrimaryKeys []Primary            `json:"primary_keys"`
	Search      []a.SearchDefinition `json:"search"`
}
type Names struct {
	TableID uint32   `json:"table_id"`
	Table   string   `json:"table"`
	Fields  []string `json:"fields"`
}
type IR struct {
	Physical    Version              `json:"physical"`
	PrimaryKeys []Primary            `json:"primary_keys"`
	Search      []a.SearchDefinition `json:"search"`
	GoPackage   string               `json:"go_package"`
	GoNames     []Names              `json:"go_names"`
}
type inputField struct {
	Field
	GoName string `json:"go_name,omitempty"`
}
type inputTable struct {
	ID         uint32       `json:"id"`
	Name       string       `json:"name"`
	GoName     string       `json:"go_name,omitempty"`
	PrimaryKey Key          `json:"primary_key"`
	Fields     []inputField `json:"fields"`
}
type input struct {
	SpecVersion   uint32               `json:"spec_version"`
	SchemaVersion uint32               `json:"schema_version"`
	Package       string               `json:"package"`
	Tables        []inputTable         `json:"tables"`
	Search        []a.SearchDefinition `json:"search"`
}

var types = map[string]a.FieldType{"bool": a.FieldBool, "int64": a.FieldInt64, "uint64": a.FieldUint64, "float64": a.FieldFloat64, "timestamp_ns": a.FieldTimestampNS, "bytes": a.FieldBytes, "string": a.FieldString, "hash32": a.FieldHash32}

func unique(d *json.Decoder) error {
	tok, e := d.Token()
	if e != nil {
		return e
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return e
			}
			name := k.(string)
			if seen[name] || name != strings.ToLower(name) {
				return fmt.Errorf("invalid or duplicate JSON key %q", name)
			}
			seen[name] = true
			if e = unique(d); e != nil {
				return e
			}
		}
		_, e = d.Token()
	case json.Delim('['):
		for d.More() {
			if e = unique(d); e != nil {
				return e
			}
		}
		_, e = d.Token()
	case nil:
		return fmt.Errorf("unexpected JSON null")
	}
	return e
}
func decode(data []byte, dst any) error {
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid UTF-8")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if e := unique(d); e != nil {
		return e
	}
	if _, e := d.Token(); e != io.EOF {
		return fmt.Errorf("trailing JSON")
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(dst)
}
func (v Version) schema() (a.Schema, error) {
	s := a.Schema{Version: v.Version}
	for _, t := range v.Tables {
		table := a.TableSchema{TableID: t.ID, Name: t.Name}
		for _, f := range t.Fields {
			table.Fields = append(table.Fields, a.FieldSchema{FieldID: f.ID, Name: f.Name, Type: types[f.Type], Nullable: f.Nullable, Deprecated: f.Deprecated})
		}
		s.Tables = append(s.Tables, table)
	}
	h, e := a.SchemaDigest(s)
	if e == nil && v.Hash != "" && hex.EncodeToString(h[:]) != v.Hash {
		e = fmt.Errorf("schema v%d digest mismatch", v.Version)
	}
	return s, e
}
func exported(name, override string) (string, error) {
	if override != "" {
		name = override
	} else {
		parts := strings.FieldsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		for i, s := range parts {
			if strings.EqualFold(s, "id") {
				parts[i] = "ID"
			} else {
				r := []rune(s)
				r[0] = unicode.ToUpper(r[0])
				parts[i] = string(r)
			}
		}
		name = strings.Join(parts, "")
	}
	if !token.IsIdentifier(name) || !token.IsExported(name) {
		return "", fmt.Errorf("invalid exported identifier %q", name)
	}
	return name, nil
}
func Parse(data []byte) (IR, error) {
	var src input
	var ir IR
	if e := decode(data, &src); e != nil {
		return ir, e
	}
	var shape struct {
		Tables *[]struct{ Fields []map[string]json.RawMessage }
	}
	if e := json.Unmarshal(data, &shape); e != nil {
		return ir, e
	}
	if shape.Tables == nil {
		return ir, fmt.Errorf("missing tables")
	}
	for _, t := range *shape.Tables {
		for _, f := range t.Fields {
			for _, name := range []string{"id", "name", "type", "nullable"} {
				if f[name] == nil {
					return ir, fmt.Errorf("missing field attribute %q", name)
				}
			}
		}
	}
	if src.SpecVersion != 1 || src.Package == "_" || !token.IsIdentifier(src.Package) {
		return ir, a.ErrInvalidSchema
	}
	ir = IR{Physical: Version{Version: src.SchemaVersion, Tables: []Table{}}, GoPackage: src.Package, GoNames: []Names{}, PrimaryKeys: []Primary{}, Search: append([]a.SearchDefinition{}, src.Search...)}
	slices.SortFunc(src.Tables, func(x, y inputTable) int { return cmpID(x.ID, y.ID) })
	for _, t := range src.Tables {
		n, e := exported(t.Name, t.GoName)
		if e != nil {
			return ir, e
		}
		names := Names{TableID: t.ID, Table: n}
		tab := Table{ID: t.ID, Name: t.Name}
		slices.SortFunc(t.Fields, func(x, y inputField) int { return int(x.ID) - int(y.ID) })
		for _, f := range t.Fields {
			n, e := exported(f.Name, f.GoName)
			if e != nil {
				return ir, e
			}
			names.Fields = append(names.Fields, n)
			tab.Fields = append(tab.Fields, f.Field)
		}
		ir.Physical.Tables = append(ir.Physical.Tables, tab)
		ir.GoNames = append(ir.GoNames, names)
		ir.PrimaryKeys = append(ir.PrimaryKeys, Primary{t.ID, t.PrimaryKey})
	}
	s, e := ir.Physical.schema()
	if e != nil {
		return ir, e
	}
	h, _ := a.SchemaDigest(s)
	ir.Physical.Hash = hex.EncodeToString(h[:])
	slices.SortFunc(ir.Search, func(x, y a.SearchDefinition) int { return cmpID(x.TableID, y.TableID) })
	return ir, validateDefs(s, ir.PrimaryKeys, ir.Search)
}
func cmpID(a, b uint32) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
func validateDefs(s a.Schema, keys []Primary, defs []a.SearchDefinition) error {
	if len(keys) != len(s.Tables) {
		return a.ErrInvalidSchema
	}
	for i, t := range s.Tables {
		if keys[i] != (Primary{t.TableID, Key{"collection_key", "bytes"}}) {
			return fmt.Errorf("invalid primary key for %s", t.Name)
		}
	}
	var last uint32
	for _, d := range defs {
		t := s.Table(d.TableID)
		if t == nil || d.TableID <= last {
			return a.ErrInvalidSearchDefinition
		}
		last = d.TableID
		valid := func(id uint16, typ a.FieldType) bool { return int(id) < len(t.Fields) && t.Fields[id].Type == typ }
		for _, id := range d.IndexedFTS {
			if !valid(id, a.FieldString) {
				return a.ErrInvalidSearchDefinition
			}
		}
		if v := d.Vector; v != nil {
			if v.Field != nil && !valid(*v.Field, a.FieldBytes) || v.AutoEmbedFromField != nil && !valid(*v.AutoEmbedFromField, a.FieldString) {
				return a.ErrInvalidSearchDefinition
			}
		}
	}
	return nil
}
func compatible(old, next []a.SearchDefinition) bool {
	for _, d := range old {
		i, ok := slices.BinarySearchFunc(next, d.TableID, func(x a.SearchDefinition, id uint32) int { return cmpID(x.TableID, id) })
		if !ok {
			return false
		}
		n := next[i]
		for _, id := range d.IndexedFTS {
			if !slices.Contains(n.IndexedFTS, id) {
				return false
			}
		}
		if v := d.Vector; v != nil {
			w := n.Vector
			if w == nil || v.Dimension != w.Dimension || v.Metric != w.Metric || !sameID(v.Field, w.Field) || !sameID(v.AutoEmbedFromField, w.AutoEmbedFromField) {
				return false
			}
		}
	}
	return true
}
func sameID(a, b *uint16) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
func reconcile(old []byte, ir IR, allow bool) (Lock, error) {
	l := Lock{LockVersion: 1}
	var prev *a.Schema
	if old != nil {
		l = Lock{}
		if e := decode(old, &l); e != nil {
			return l, e
		}
		if l.LockVersion != 1 || len(l.Schemas) == 0 || l.PrimaryKeys == nil || l.Search == nil {
			return l, a.ErrInvalidSchema
		}
		for _, v := range l.Schemas {
			s, e := v.schema()
			if e != nil || v.Hash == "" {
				return l, a.ErrInvalidSchema
			}
			if prev != nil && reflect.DeepEqual(prev.Tables, s.Tables) {
				return l, a.ErrIncompatibleSchema
			}
			if e = record.Evolution(prev, &s, true); e != nil {
				return l, e
			}
			prev = &s
		}
		if e := validateDefs(*prev, l.PrimaryKeys, l.Search); e != nil {
			return l, e
		}
		if !allow && !compatible(l.Search, ir.Search) {
			return l, fmt.Errorf("incompatible search definition (use --allow-search-change to replace it)")
		}
	}
	v := ir.Physical
	s, e := v.schema()
	if e != nil {
		return l, e
	}
	if prev != nil && v.Version == prev.Version {
		if v.Hash != l.Schemas[len(l.Schemas)-1].Hash {
			return l, a.ErrIncompatibleSchema
		}
	} else {
		if prev != nil && reflect.DeepEqual(prev.Tables, s.Tables) {
			return l, a.ErrIncompatibleSchema
		}
		if e = record.Evolution(prev, &s, true); e != nil {
			return l, e
		}
		l.Schemas = append(l.Schemas, v)
	}
	l.PrimaryKeys = ir.PrimaryKeys
	l.Search = ir.Search
	return l, nil
}
