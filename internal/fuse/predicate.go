package fuse

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/token"
	"go/types"
	"strings"
)

func (a *checker) comparisonConstant(e ast.Expr) bool {
	if a.info.Types[e].Value == nil {
		return false
	}
	for {
		switch x := ast.Unparen(e).(type) {
		case *ast.BasicLit:
			return true
		case *ast.Ident, *ast.SelectorExpr:
			_, ok := a.object(x).(*types.Const)
			return ok
		case *ast.UnaryExpr:
			if x.Op != token.ADD && x.Op != token.SUB {
				return false
			}
			e = x.X
		default:
			return false
		}
	}
}

func (a *checker) inlineWhere(c *ast.CallExpr, pkg *types.Package) {
	if len(c.Args) != 1 {
		return
	}
	fn, ok := c.Args[0].(*ast.FuncLit)
	if !ok || len(fn.Body.List) != 1 || len(fn.Type.Params.List) != 1 {
		return
	}
	param := fn.Type.Params.List[0]
	if len(param.Names) != 1 {
		return
	}
	ret, ok := fn.Body.List[0].(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		return
	}
	view := named(a.info.TypeOf(param.Type))
	if view == nil || view.Obj().Pkg() != pkg || !strings.HasSuffix(view.Obj().Name(), "View") {
		return
	}
	prefix := ""
	if sel, ok := param.Type.(*ast.SelectorExpr); ok {
		id, ok := sel.X.(*ast.Ident)
		if !ok {
			return
		}
		prefix = id.Name + "."
	}
	name := strings.TrimSuffix(view.Obj().Name(), "View")
	receiver := a.info.Defs[param.Names[0]]
	var expressions []string
	var match func(ast.Expr) bool
	match = func(expr ast.Expr) bool {
		test, ok := ast.Unparen(expr).(*ast.BinaryExpr)
		if !ok {
			return false
		}
		if test.Op == token.LAND {
			return match(test.X) && match(test.Y)
		}
		var op string
		switch test.Op {
		case token.EQL:
			op = "EQ"
		case token.GEQ:
			op = "GE"
		case token.GTR:
			op = "GT"
		case token.LEQ:
			op = "LE"
		case token.LSS:
			op = "LT"
		default:
			return false
		}
		getter, ok := ast.Unparen(test.X).(*ast.CallExpr)
		if !ok || len(getter.Args) != 0 {
			return false
		}
		m, r := a.method(getter)
		if r == nil || a.object(r) != receiver {
			return false
		}
		fieldName := name + "Field" + m
		field := meta(pkg, fieldName)
		if field == nil || !typeIs(field.Type(), "Field") {
			return false
		}
		if prefix == "" {
			scope := pkg.Scope().Innermost(c.Pos())
			if scope == nil {
				return false
			}
			_, obj := scope.LookupParent(fieldName, c.Pos())
			if obj != field {
				return false
			}
		}
		if !a.comparisonConstant(test.Y) {
			return false
		}
		var rhs bytes.Buffer
		if format.Node(&rhs, a.fs, test.Y) != nil {
			return false
		}
		expressions = append(expressions, prefix+fieldName+"."+op+"("+rhs.String()+")")
		return true
	}
	if !match(ret.Results[0]) {
		return
	}
	start := a.fs.PositionFor(c.Fun.(*ast.SelectorExpr).Sel.Pos(), false)
	end := a.fs.PositionFor(c.End(), false)
	a.edits[start.Filename] = append(a.edits[start.Filename], edit{start.Offset, end.Offset - start.Offset, "FusedWhere(" + strings.Join(expressions, ", ") + ")", a.fs.Position(c.End())})
}
