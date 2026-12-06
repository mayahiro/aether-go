package codegen

import (
	"bytes"
	"fmt"
	"strings"
)

func renderIndexList(b *bytes.Buffer, name string, list []Index) {
	fmt.Fprintf(b, "var %s=[]aether.IndexDefinition{\n", name)
	for _, d := range list {
		fmt.Fprintf(b, "{TableID:%d, IndexID:%d, Unique:%t, Columns:[]aether.IndexColumn{", d.TableID, d.IndexID, d.Unique)
		for _, c := range d.Fields {
			fmt.Fprintf(b, "{FieldID:%d,Desc:%t},", c.ID, c.Desc)
		}
		fmt.Fprintln(b, "}},")
	}
	fmt.Fprintln(b, "}")
}
func renderIndexAPI(b *bytes.Buffer, t goTable, name string, d Index, offset int) {
	p := t.Plural + "By" + name
	params := fmt.Sprintf("[%sKey,%sView]", t.Name, t.Name)
	rng := "aether.IndexRange" + params
	query := "aether.IndexQuery" + params
	args := fmt.Sprintf("table%s,declaredIndexes[%d],view%s", t.Name, offset, t.Name)
	first := p + "Column1"
	fmt.Fprintf(b, "// %s scans the declared index at a pinned commit.\nfunc %s(s aether.Snapshot,opts ...aether.QueryOption)%s{return %s{%s(aether.BindIndex[%sKey](s,%s,opts...))}}\n", p, p, first, first, rng, t.Name, args)
	fmt.Fprintf(b, "// %sTx includes staged index entries.\nfunc %sTx(tx aether.WriteTx)%s{return %s{%s(aether.BindTxIndex[%sKey](tx,%s))}}\n", p, p, first, first, rng, t.Name, args)
	var sig, vals []string
	for i, c := range d.Fields {
		f := t.Fields[c.ID]
		typ := fmt.Sprintf("%sColumn%d", p, i+1)
		next := rng
		if i+1 < len(d.Fields) {
			next = fmt.Sprintf("%sColumn%d", p, i+2)
		}
		fmt.Fprintf(b, "// %s binds the %s column.\ntype %s struct{%s}\n", typ, f.Name, typ, rng)
		methods := []string{"EQ", "GE", "GT", "LE", "LT", "Between"}
		if f.Nullable {
			methods = append(methods, "IsNull")
		}
		if f.Physical == "bytes" || f.Physical == "string" {
			methods = append(methods, "Prefix")
		}
		for _, method := range methods {
			decl, val := "v "+f.GoType, "v"
			if method == "IsNull" {
				decl, val = "", ""
			} else if method == "Between" {
				decl, val = "lo, hi "+f.GoType, "lo, hi"
			}
			result := rng
			call := fmt.Sprintf("%s(%s(q.IndexRange).%s(%s))", rng, query, method, val)
			if method == "EQ" || method == "IsNull" {
				result = next
				if result != rng {
					call = result + "{" + call + "}"
				}
			}
			fmt.Fprintf(b, "// %s constrains %s in index order.\nfunc(q %s)%s(%s)%s{return %s}\n", method, f.Name, typ, method, decl, result, call)
		}
		v := fmt.Sprintf("v%d", i+1)
		sig = append(sig, v+" "+f.GoType)
		vals = append(vals, v)
	}
	if !d.Unique {
		return
	}
	for _, tx := range []bool{false, true} {
		method := "Get" + t.Name + "By" + name
		core := "GetByUniqueIndex"
		reader := "s"
		readType := "aether.Snapshot"
		if tx {
			method += "Tx"
			core += "Tx"
			reader = "tx"
			readType = "aether.WriteTx"
		}
		fmt.Fprintf(b, "// %s looks up a complete unique tuple.\nfunc %s(%s %s,%s)(%sView,bool,error){return aether.%s[%sKey](%s,%s,%s)}\n", method, method, reader, readType, strings.Join(sig, ","), t.Name, core, t.Name, reader, args, strings.Join(vals, ","))
	}
}
