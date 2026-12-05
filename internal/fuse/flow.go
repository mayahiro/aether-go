package fuse

import (
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
)

type queryEnv map[types.Object]plan

func (a *checker) addressedQuery(pointer ast.Expr) types.Object {
	addr, ok := a.resolve(pointer).(*ast.UnaryExpr)
	if !ok || addr.Op != token.AND {
		return nil
	}
	id, ok := ast.Unparen(addr.X).(*ast.Ident)
	if !ok || !coreType(a.info.TypeOf(id), "TypedQuery") {
		return nil
	}
	return a.info.ObjectOf(id)
}

func (a *checker) forgetWrites(n ast.Node, env queryEnv) {
	if n == nil || len(env) == 0 {
		return
	}
	forget := func(e ast.Expr) {
		if id, ok := ast.Unparen(e).(*ast.Ident); ok {
			delete(env, a.info.ObjectOf(id))
		}
	}
	ast.Inspect(n, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				forget(lhs)
			}
		case *ast.RangeStmt:
			forget(x.Key)
			forget(x.Value)
		}
		return true
	})
}

func (a *checker) assignQueries(env queryEnv, lhs, rhs []ast.Expr) {
	for _, e := range rhs {
		a.flow(e, env)
	}
	for _, e := range lhs {
		if _, ok := ast.Unparen(e).(*ast.Ident); !ok {
			a.flow(e, env)
		}
	}
	for i, e := range lhs {
		id, ok := ast.Unparen(e).(*ast.Ident)
		if !ok {
			if ptr, ok := ast.Unparen(e).(*ast.StarExpr); ok && len(lhs) == len(rhs) {
				if obj := a.addressedQuery(ptr.X); obj != nil {
					a.querySources[obj] = append(a.querySources[obj], rhs[i])
				}
			}
			continue
		}
		obj := a.info.ObjectOf(id)
		if env == nil || a.escaped[obj] || !coreType(a.info.TypeOf(id), "TypedQuery") || a.view(id) == nil {
			continue
		}
		if len(lhs) != len(rhs) {
			delete(env, obj)
			continue
		}
		env[obj] = a.plan(rhs[i])
	}
}

func (a *checker) flow(n ast.Node, env queryEnv) {
	if n == nil {
		return
	}
	ast.Inspect(n, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			if p, ok := env[a.info.Uses[x]]; ok {
				a.queryPlans[x] = p
			}
		case *ast.FuncDecl:
			if x.Body != nil {
				a.flow(x.Body, queryEnv{})
			}
		case *ast.FuncLit:
			a.flow(x.Body, queryEnv{})
		case *ast.AssignStmt:
			a.assignQueries(env, x.Lhs, x.Rhs)
		case *ast.ValueSpec:
			names := make([]ast.Expr, len(x.Names))
			for i, id := range x.Names {
				names[i] = id
			}
			a.assignQueries(env, names, x.Values)
		case *ast.IfStmt:
			a.flow(x.Init, env)
			a.flow(x.Cond, env)
			a.flow(x.Body, maps.Clone(env))
			a.flow(x.Else, maps.Clone(env))
			a.forgetWrites(x.Body, env)
			a.forgetWrites(x.Else, env)
		case *ast.SwitchStmt:
			a.flow(x.Init, env)
			a.flow(x.Tag, env)
			a.flowClauses(x.Body, env)
		case *ast.TypeSwitchStmt:
			a.flow(x.Init, env)
			a.flow(x.Assign, env)
			a.flowClauses(x.Body, env)
		case *ast.SelectStmt:
			a.flowClauses(x.Body, env)
		case *ast.RangeStmt:
			a.flow(x.X, env)
			a.forgetWrites(x, env)
			a.flow(x.Key, env)
			a.flow(x.Value, env)
			a.flow(x.Body, maps.Clone(env))
		case *ast.ForStmt:
			a.flow(x.Init, env)
			a.forgetWrites(x.Body, env)
			a.forgetWrites(x.Post, env)
			a.flow(x.Cond, env)
			a.flow(x.Body, maps.Clone(env))
			a.flow(x.Post, maps.Clone(env))
		case *ast.LabeledStmt:
			clear(env)
			a.flow(x.Stmt, env)
		default:
			return true
		}
		return false
	})
}

func (a *checker) flowClauses(block *ast.BlockStmt, env queryEnv) {
	entry := maps.Clone(env)
	for _, clause := range block.List {
		switch c := clause.(type) {
		case *ast.CaseClause:
			for _, expr := range c.List {
				a.flow(expr, env)
			}
			body := maps.Clone(entry)
			for _, stmt := range c.Body {
				a.flow(stmt, body)
			}
			if fallsThrough(c.Body) {
				a.forgetWrites(c, entry)
			} else {
				entry = maps.Clone(env)
			}
		case *ast.CommClause:
			a.flow(c, maps.Clone(env))
		}
	}
	a.forgetWrites(block, env)
}

func fallsThrough(body []ast.Stmt) bool {
	for len(body) > 0 {
		if _, empty := body[len(body)-1].(*ast.EmptyStmt); !empty {
			break
		}
		body = body[:len(body)-1]
	}
	if len(body) == 0 {
		return false
	}
	stmt := body[len(body)-1]
	for {
		switch s := stmt.(type) {
		case *ast.LabeledStmt:
			stmt = s.Stmt
		case *ast.BranchStmt:
			return s.Tok == token.FALLTHROUGH
		default:
			return false
		}
	}
}

func (a *checker) guardQuery(body ast.Node, receiver ast.Expr) {
	seen := map[types.Object]bool{}
	var targets []ast.Expr
	var visit func(plan)
	visit = func(p plan) {
		if p.known {
			if p.tx != nil && !slices.ContainsFunc(targets, func(tx ast.Expr) bool { return a.same(tx, p.tx) }) {
				targets = append(targets, p.tx)
			}
			return
		}
		if p.source != nil && !seen[p.source] {
			seen[p.source] = true
			for _, rhs := range a.querySources[p.source] {
				visit(a.plan(rhs))
			}
		}
	}
	visit(a.plan(receiver))
	for _, tx := range targets {
		a.guard(body, tx, false)
	}
}
