package fuse

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"strings"
)

type checker struct {
	fs      *token.FileSet
	info    *types.Info
	aliases map[types.Object]ast.Expr
	edits   map[string][]edit
	errors  []error
}

func (a *checker) problem(n ast.Node, why string) {
	a.errors = append(a.errors, fmt.Errorf("%s: aether-fuse: %s", a.fs.Position(n.Pos()), why))
}
func (a *checker) object(e ast.Expr) types.Object {
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		return a.info.ObjectOf(x)
	case *ast.SelectorExpr:
		return a.info.Uses[x.Sel]
	}
	return nil
}
func (a *checker) bind(f *ast.File) {
	set := func(lhs, rhs ast.Expr) {
		id, ok := lhs.(*ast.Ident)
		if !ok || id.Name == "_" {
			return
		}
		obj := a.info.ObjectOf(id)
		if obj == nil {
			return
		}
		if _, seen := a.aliases[obj]; seen {
			rhs = nil
		}
		a.aliases[obj] = rhs
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, lhs := range x.Lhs {
				var rhs ast.Expr
				if (x.Tok == token.ASSIGN || x.Tok == token.DEFINE) && i < len(x.Rhs) {
					rhs = x.Rhs[i]
				}
				set(lhs, rhs)
			}
		case *ast.ValueSpec:
			for i, id := range x.Names {
				if i < len(x.Values) {
					set(id, x.Values[i])
				}
			}
		case *ast.IncDecStmt:
			set(x.X, nil)
		}
		return true
	})
}
func (a *checker) resolve(e ast.Expr) ast.Expr {
	seen := map[types.Object]bool{}
	for e != nil {
		e = ast.Unparen(e)
		id, ok := e.(*ast.Ident)
		if !ok {
			return e
		}
		o := a.info.ObjectOf(id)
		rhs := a.aliases[o]
		if rhs == nil || seen[o] {
			return e
		}
		seen[o] = true
		e = rhs
	}
	return nil
}
func named(t types.Type) *types.Named {
	if t == nil {
		return nil
	}
	t = types.Unalias(t)
	if p, ok := t.(*types.Pointer); ok {
		t = types.Unalias(p.Elem())
	}
	n, _ := t.(*types.Named)
	return n
}
func typeIs(t types.Type, name string) bool {
	n := named(t)
	return n != nil && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == core && n.Obj().Name() == name
}
func meta(p *types.Package, name string) *types.Const {
	if p == nil {
		return nil
	}
	c, _ := p.Scope().Lookup(name).(*types.Const)
	return c
}
func generated(p *types.Package) bool {
	v := meta(p, "AetherDSLVersion")
	return v != nil && v.Val().ExactString() == "1"
}
func (a *checker) method(c *ast.CallExpr) (string, ast.Expr) {
	s, ok := c.Fun.(*ast.SelectorExpr)
	if !ok || a.info.Selections[s] == nil {
		return "", nil
	}
	return s.Sel.Name, s.X
}
func (a *checker) view(e ast.Expr) *types.Package {
	t := a.info.TypeOf(e)
	if !typeIs(t, "TypedQuery") {
		return nil
	}
	n := named(named(t).TypeArgs().At(0))
	if n != nil && generated(n.Obj().Pkg()) {
		return n.Obj().Pkg()
	}
	return nil
}
func (a *checker) entry(c *ast.CallExpr) bool {
	o := a.object(c.Fun)
	if o == nil || !generated(o.Pkg()) || a.view(c) != o.Pkg() {
		return false
	}
	n := named(named(a.info.TypeOf(c)).TypeArgs().At(0)).Obj().Name()
	name := strings.TrimSuffix(n, "View") + "s"
	return o.Name() == name || o.Name() == name+"Tx"
}

type plan struct {
	known, bound, allow, opaque, search bool
	tx                                  ast.Expr
}

func (a *checker) plan(e ast.Expr, depth int) plan {
	if depth > 64 {
		return plan{}
	}
	c, ok := a.resolve(e).(*ast.CallExpr)
	if !ok {
		return plan{}
	}
	if a.entry(c) {
		p := plan{known: true}
		if strings.HasSuffix(a.object(c.Fun).Name(), "Tx") {
			p.tx = c.Args[0]
		}
		return p
	}
	m, r := a.method(c)
	if r == nil || a.view(r) == nil {
		return plan{}
	}
	p := a.plan(r, depth+1)
	switch m {
	case "AllowFullScan":
		p.allow = true
	case "Where", "FusedWhere":
		p.opaque = true
	case "MatchFTS", "NearVector":
		p.search = true
	case "Filter":
		for _, arg := range c.Args {
			if pred, ok := a.resolve(arg).(*ast.CallExpr); ok {
				_, r := a.method(pred)
				if r != nil && typeIs(a.info.TypeOf(r), "PrimaryKey") {
					p.bound = true
				}
			}
		}
	}
	return p
}
func (a *checker) queryCall(c *ast.CallExpr, m string, r ast.Expr, pkg *types.Package) {
	compiled := strings.HasPrefix(m, "Fused")
	terminal := strings.TrimPrefix(m, "Fused")
	switch terminal {
	case "Where":
		if !compiled {
			a.inlineWhere(c, pkg)
		}
	case "Iter", "Count", "Sum", "Avg", "Min", "Max", "Search":
		p := a.plan(r, 0)
		txAggregate := p.tx != nil && terminal != "Iter" && terminal != "Search"
		if !p.allow && !p.bound && (!p.known || p.opaque || txAggregate || terminal == "Iter" && !p.search) {
			a.problem(c, "full table scan requires AllowFullScan() or a physical key constraint")
			return
		}
		if compiled {
			return
		}
		id := c.Fun.(*ast.SelectorExpr).Sel
		pos := a.fs.PositionFor(id.Pos(), false)
		a.edits[pos.Filename] = append(a.edits[pos.Filename], edit{pos.Offset, len(id.Name), "Fused" + m, a.fs.Position(id.End())})
	case "MatchFTS", "NearVector":
		token, ok := a.object(a.resolve(c.Args[0])).(*types.Const)
		if !ok || token.Pkg() != pkg {
			return
		}
		attr := "FTS"
		if m == "NearVector" {
			attr = "Vector"
		}
		cap := meta(pkg, token.Name()+attr)
		if cap == nil || cap.Val().Kind() != constant.Bool || !constant.BoolVal(cap.Val()) {
			a.problem(c.Args[0], "field "+token.Name()+" is not indexed for "+attr)
			return
		}
		if m == "NearVector" {
			dim := meta(pkg, token.Name()+"Dimension")
			if dim == nil {
				return
			}
			want, ok := constant.Int64Val(dim.Val())
			if n, known := a.length(c.Args[1]); ok && known && n != want {
				a.problem(c.Args[1], fmt.Sprintf("vector dimension %d, expected %d", n, want))
			}
		}
	}
}
func (a *checker) length(e ast.Expr) (int64, bool) {
	switch v := a.resolve(e).(type) {
	case *ast.CompositeLit:
		var length, index int64
		for _, elt := range v.Elts {
			if k, ok := elt.(*ast.KeyValueExpr); ok {
				val := a.info.Types[k.Key].Value
				if val == nil {
					return 0, false
				}
				index, _ = constant.Int64Val(val)
			}
			index++
			length = max(length, index)
		}
		return length, true
	case *ast.SliceExpr:
		if v.Low != nil || v.High != nil || v.Max != nil {
			return 0, false
		}
		t := a.info.TypeOf(v.X).Underlying()
		if p, ok := t.(*types.Pointer); ok {
			t = p.Elem().Underlying()
		}
		arr, ok := t.(*types.Array)
		if ok {
			return arr.Len(), true
		}
	}
	return 0, false
}
func (a *checker) txOf(e ast.Expr) ast.Expr {
	if e == nil {
		return nil
	}
	if typeIs(a.info.TypeOf(e), "WriteTx") {
		return e
	}
	if c, ok := a.resolve(e).(*ast.CallExpr); ok {
		m, r := a.method(c)
		if m == "Table" && typeIs(a.info.TypeOf(r), "WriteTx") {
			return r
		}
	}
	return nil
}
func (a *checker) same(x, y ast.Expr) bool {
	if x == nil || y == nil {
		return false
	}
	x = a.resolve(x)
	y = a.resolve(y)
	if l, ok := x.(*ast.SelectorExpr); ok {
		r, ok := y.(*ast.SelectorExpr)
		return ok && a.object(l) == a.object(r) && a.same(l.X, r.X)
	}
	if x == y {
		return true
	}
	_, ok := x.(*ast.Ident)
	_, other := y.(*ast.Ident)
	return ok && other && a.object(x) != nil && a.object(x) == a.object(y)
}
func generatedMutation(obj types.Object) bool {
	fn, ok := obj.(*types.Func)
	if !ok || !generated(fn.Pkg()) || fn.Pkg().Scope().Lookup(fn.Name()) != fn {
		return false
	}
	if fn.Name() != "RegisterSchema" {
		return strings.HasPrefix(fn.Name(), "Put") || strings.HasPrefix(fn.Name(), "Delete")
	}
	sig := fn.Signature()
	if sig.Params().Len() != 1 || sig.Results().Len() != 1 {
		return false
	}
	tx, ok := types.Unalias(sig.Params().At(0).Type()).(*types.Named)
	return ok && typeIs(tx, "WriteTx") && types.Identical(sig.Results().At(0).Type(), types.Universe.Lookup("error").Type())
}

func (a *checker) guard(body ast.Node, target ast.Expr, db bool) {
	if target == nil || body == nil {
		return
	}
	ast.Inspect(body, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		m, r := a.method(c)
		if db {
			if (m == "Update" || m == "Batch" || m == "SyncToDisk" || m == "Close") && typeIs(a.info.TypeOf(r), "DB") && a.same(r, target) {
				a.problem(c, "reentrant "+m+" on the same DB during a write callback")
			}
			return true
		}
		if m == "Put" || m == "Delete" || m == "SetSchema" {
			if a.same(a.txOf(r), target) {
				a.problem(c, "mutation during scan of the same transaction")
			}
		}
		if len(c.Args) > 0 && generatedMutation(a.object(a.resolve(c.Fun))) && a.same(a.txOf(c.Args[0]), target) {
			a.problem(c, "generated mutation during scan of the same transaction")
		}
		return true
	})
}
func (a *checker) inspect(f *ast.File) {
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.RangeStmt:
			if c, ok := a.resolve(x.X).(*ast.CallExpr); ok {
				m, r := a.method(c)
				if (m == "Iter" || m == "FusedIter") && a.view(r) != nil {
					a.guard(x.Body, a.plan(r, 0).tx, false)
				}
			}
		case *ast.CallExpr:
			if seq, ok := a.resolve(x.Fun).(*ast.CallExpr); ok && len(x.Args) == 1 {
				m, r := a.method(seq)
				if (m == "Iter" || m == "FusedIter") && a.view(r) != nil {
					if fn, ok := a.resolve(x.Args[0]).(*ast.FuncLit); ok {
						a.guard(fn.Body, a.plan(r, 0).tx, false)
					}
				}
			}
			m, r := a.method(x)
			if r == nil {
				return true
			}
			if pkg := a.view(r); pkg != nil {
				a.queryCall(x, m, r, pkg)
				if m == "Where" && len(x.Args) == 1 {
					if fn, ok := a.resolve(x.Args[0]).(*ast.FuncLit); ok {
						a.guard(fn.Body, a.plan(r, 0).tx, false)
					}
				}
			}
			if len(x.Args) == 0 {
				return true
			}
			if fn, ok := a.resolve(x.Args[len(x.Args)-1]).(*ast.FuncLit); ok {
				switch m {
				case "Update", "Batch":
					if typeIs(a.info.TypeOf(r), "DB") {
						a.guard(fn.Body, r, true)
					}
				case "Scan", "ReverseScan":
					a.guard(fn.Body, a.txOf(r), false)
				}
			}
		}
		return true
	})
}
