package fuse

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestVersionAndResponse(t *testing.T) {
	release, e := version("compile version go1.27.4\n", []byte("one"), true)
	if e != nil || !strings.Contains(release, "aether-fuse=") {
		t.Fatal(release, e)
	}
	a, _ := version("compile version devel x buildID=a/b", []byte("one"), true)
	b, _ := version("compile version devel x buildID=a/b", []byte("two"), true)
	if a == b || !strings.Contains(a, " buildID=a/") || strings.HasSuffix(a, "/b") {
		t.Fatal(a, b)
	}
	if _, e := version("compile version devel x", nil, true); e == nil {
		t.Fatal("invalid identity")
	}
	if _, e := version("link version x", nil, false); e == nil {
		t.Fatal("wrong tool")
	}
	if args := splitArgs("  -p 'a b' \"a\\\"b\" '' a\\ b\n"); !slices.Equal(args, []string{"-p", "a b", "a\"b", "", "a b"}) {
		t.Fatal(args)
	}
}
func TestExternalToolchain(t *testing.T) {
	root, e := filepath.Abs("../..")
	if e != nil {
		t.Fatal(e)
	}
	d := t.TempDir()
	client := filepath.Join(d, "client")
	pkg := filepath.Join(client, "model")
	if e = os.MkdirAll(pkg, 0700); e != nil {
		t.Fatal(e)
	}
	bin := filepath.Join(d, "aether-fuse")
	gen := filepath.Join(d, "aether-gen")
	write := func(p, s string) {
		t.Helper()
		if e := os.WriteFile(p, []byte(s), 0600); e != nil {
			t.Fatal(e)
		}
	}
	execIn := func(dir string, cold bool, args ...string) (string, error) {
		t.Helper()
		c := exec.CommandContext(t.Context(), args[0], args[1:]...)
		c.Dir = dir
		c.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "CGO_ENABLED=0", "AETHER_FUSE_DUMP=1")
		if cold {
			c.Env = append(c.Env, "GOCACHE="+filepath.Join(d, "cache"))
		}
		out, e := c.CombinedOutput()
		return string(out), e
	}
	must := func(dir string, cold bool, args ...string) string {
		t.Helper()
		out, e := execIn(dir, cold, args...)
		if e != nil {
			t.Fatalf("%v: %v\n%s", args, e, out)
		}
		return out
	}
	must(root, false, "go", "build", "-o", bin, "./cmd/aether-fuse")
	must(root, false, "go", "build", "-o", gen, "./cmd/aether-gen")
	write(filepath.Join(client, "go.mod"), "module example.org/app\n\ngo 1.26\n\nrequire "+core+" v0.0.0\nreplace "+core+" => "+filepath.ToSlash(root)+"\n")
	schema := filepath.Join(pkg, "input.json")
	data, e := os.ReadFile(filepath.Join(root, "examples/orders/orders.aether.schema.json"))
	if e != nil {
		t.Fatal(e)
	}
	write(schema, string(data))
	generate := func(extra ...string) {
		args := []string{gen, "--in", schema, "--out", filepath.Join(pkg, "store.go")}
		must(client, false, append(args, extra...)...)
	}
	generate()
	generate("--check")
	source := filepath.Join(client, "client.go")
	header := "package app\nimport (m \"example.org/app/model\"; a \"" + core + "\")\n"
	good := "func rows(s a.Snapshot)int{n:=0;for _,e:=range m.Orders(s).Filter(m.OrderPrimaryKey.GE(\"a\")).Iter(){if e!=nil{panic(e)};n++};return n}\n"
	only := filepath.Join(client, "modelonly")
	if e = os.Mkdir(only, 0700); e != nil {
		t.Fatal(e)
	}
	write(filepath.Join(only, "reader.go"), "package modelonly\nimport m \"example.org/app/model\"\nfunc read(){for range m.Orders(nil).AllowFullScan().Where(func(v m.OrderView)bool{return v.Amount()>=4}).Iter(){}}")
	write(source, header+good)
	testSrc := "package app_test\nimport(\"testing\";m \"example.org/app/model\"; a \"" + core + "\"; \"path/filepath\")\nfunc TestRead(t *testing.T){db,e:=a.Open(filepath.Join(t.TempDir(),\"db\"),nil);if e!=nil{t.Fatal(e)};defer db.Close();h,e:=db.Update(\"main\",func(tx a.WriteTx)error{if e:=m.RegisterSchema(tx);e!=nil{return e};return m.PutOrder(tx,m.Order{Key:\"a\",ID:\"z\",Amount:5})});if e!=nil{t.Fatal(e)};r,e:=db.SnapshotAt(h);if e!=nil{t.Fatal(e)};defer r.Close();seen:=0;for v,e:=range m.Orders(r).AllowFullScan().Desc().Where(func(v m.OrderView)bool{seen++;return v.ID()==\"z\"}).Iter(){if e!=nil||v.Key()!=\"a\"||v.Amount()!=5{t.Fatal(v,e)}};if seen!=1{t.Fatal(seen)}}"
	write(filepath.Join(client, "client_test.go"), testSrc)
	tool := "-toolexec=" + bin
	must(client, false, "go", "build", ".")
	must(client, false, "go", "test", ".")
	dump := must(client, true, "go", "build", "-x", tool, ".")
	if !strings.Contains(dump, ".FusedIter") {
		t.Fatal("missing build transformation")
	}
	count := func(s string) int {
		n := 0
		for line := range strings.SplitSeq(s, "\n") {
			if strings.Contains(line, bin) && strings.Contains(line, "/compile ") && strings.Contains(line, " -p example.org/app ") {
				n++
			}
		}
		return n
	}
	if count(dump) == 0 || count(must(client, true, "go", "build", "-x", tool, ".")) != 0 {
		t.Fatal("unexpected compiler cache behavior")
	}
	if out := must(client, true, "go", "build", tool, "./modelonly"); !strings.Contains(out, ".FusedIter") || !strings.Contains(out, ".FusedWhere") {
		t.Fatal("failed to detect generated-only import", out)
	}
	write(source, header+`const floor = 5
func signed(s a.Snapshot, n int64) {
	q := m.Orders(s).Filter(m.OrderPrimaryKey.GE("a"))
	for range q.Desc().Where(func(v m.OrderView) bool { return v.Amount() >= -5 && v.Amount() < +floor }).Desc().Iter() {}
	for range q.Where(func(v m.OrderView) bool { return v.Amount() >= -9223372036854775808 }).Iter() {}
	for range q.Where(func(v m.OrderView) bool { return v.Amount() > -n }).Iter() {}
	for range q.Where(func(v m.OrderView) bool { return v.Amount() < -get() }).Iter() {}
}
func get() int64 { return 5 }
`)
	signed := must(client, true, "go", "build", tool, ".")
	for _, want := range []string{"FusedWhere(m.OrderFieldAmount.GE(-5), m.OrderFieldAmount.LT(+floor))", "FusedWhere(m.OrderFieldAmount.GE(-9223372036854775808))", "return v.Amount() > -n", "return v.Amount() < -get()"} {
		if !strings.Contains(signed, want) {
			t.Fatalf("missing %q in signed predicate dump:\n%s", want, signed)
		}
	}
	write(source, header+good)

	write(source, header+`func plans(s a.Snapshot, tx, other a.WriteTx, cond bool) {
	q := m.Orders(s)
	q = q.Filter(m.OrderPrimaryKey.GE("a"))
	q = q.Filter(m.OrderPrimaryKey.LT("z"))
	for range q.Where(func(v m.OrderView) bool { return v.Amount() >= 1 }).Iter() {}
	q = m.Orders(s).AllowFullScan()
	for range q.Iter() {}
	var declared a.TypedQuery[m.OrderView]
	declared = m.Orders(s)
	declared = declared.Filter(m.OrderPrimaryKey.EQ("a"))
	for range declared.Iter() {}
	parent := m.Orders(s).Filter(m.OrderPrimaryKey.EQ("a"))
	if cond { for range parent.Iter() {} }
	tq := m.OrdersTx(tx)
	tq = tq.Filter(m.OrderPrimaryKey.EQ("a"))
	for range tq.Iter() {}
	tq = m.OrdersTx(other).AllowFullScan()
	for range tq.Iter() { m.PutOrder(tx, m.Order{}) }
}`)
	linear := must(client, true, "go", "build", tool, ".")
	if strings.Count(linear, ".FusedIter") != 6 || !strings.Contains(linear, ".FusedWhere") {
		t.Fatal("incomplete sequential query fusion", linear)
	}
	write(source, header+good)

	alt := filepath.Join(d, "alternate-fuse")
	must(root, false, "go", "build", "-ldflags=-s -w", "-o", alt, "./cmd/aether-fuse")
	if output := must(client, true, "go", "build", "-x", "-toolexec="+alt, "."); !strings.Contains(output, " -p example.org/app ") {
		t.Fatal("compiler cache survived wrapper content change")
	}
	if v := must(client, true, "go", "test", "-trimpath", tool, "."); !strings.Contains(v, "client_test.go") || !strings.Contains(v, ".FusedIter") {
		t.Fatal("missing test transformation")
	}
	write(source, header+strings.Replace(good, "n++", "n+=2", 1))
	if count(must(client, true, "go", "build", "-x", tool, ".")) == 0 {
		t.Fatal("cached changed query")
	}
	cases := []struct{ body, reason string }{
		{`rows:=m.Orders(s).Iter; for range rows(){}`, "full table scan"},
		{`var rows=m.Orders(s).Iter; alias:=rows; for range alias(){}`, "full table scan"},
		{`d.Update("main",func(tx a.WriteTx)error{finish:=d.Close; done:=finish; return done()})`, "reentrant Close"},
		{`var finish=d.Close; write:=d.Update; write("main",func(tx a.WriteTx)error{return finish()})`, "reentrant Close"},
		{`put:=tx.Put; rows:=m.OrdersTx(tx).AllowFullScan().Iter; for range rows(){put(nil,nil)}`, "mutation during scan"},
		{`scan:=tx.Scan; var put=tx.Put; scan(nil,nil,func(a.Entry)bool{put(nil,nil); return false})`, "mutation during scan"},
		{`near:=m.Orders(s).NearVector; near(m.OrderFieldEmbedding, []float32{1})`, "vector dimension 1"},
		{"for range m.Orders(s).Desc().Iter(){}", "full table scan"},
		{"m.Orders(s).MatchFTS(m.OrderFieldID,\"x\")", "not indexed for FTS"},
		{"m.Orders(s).NearVector(m.OrderFieldNote,[]float32{1,0})", "not indexed for Vector"},
		{"m.Orders(s).NearVector(m.OrderFieldEmbedding,[]float32{1})", "vector dimension 1"},
		{"var raw [3]float32; m.Orders(s).NearVector(m.OrderFieldEmbedding,raw[:])", "vector dimension 3"},
		{"d.Update(\"main\",func(tx a.WriteTx)error{alias:=d;return alias.Close()})", "reentrant Close"},
		{"d.Update(\"main\",func(tx a.WriteTx)error{_,e:=d.Update(\"main\",nil);return e})", "reentrant Update"},
		{"alias:=tx;alias.Scan(nil,nil,func(a.Entry)bool{tx.Put(nil,nil);return false})", "mutation during scan"},
		{"c,_:=tx.Table(1);alias:=c;alias.Scan(nil,nil,func([]byte,a.RecordView)bool{c.Delete(nil);return false})", "mutation during scan"},
		{"var c,_=tx.Table(1);c.Scan(nil,nil,func([]byte,a.RecordView)bool{tx.Delete(nil);return false})", "mutation during scan"},
		{"m.OrdersTx(tx).AllowFullScan().Iter()(func(m.OrderView,error)bool{tx.Delete(nil);return false})", "mutation during scan"},
		{"alias:=tx;for range m.OrdersTx(alias).AllowFullScan().Iter(){m.DeleteOrder(tx,\"a\")}", "mutation during scan"},
		{"for range m.OrdersTx(tx).AllowFullScan().Desc().Iter(){m.RegisterSchema(tx)}", "generated mutation during scan"},
		{"alias:=tx;register:=m.RegisterSchema;tx.Scan(nil,nil,func(a.Entry)bool{register(alias);return true})", "generated mutation during scan"},
		{"c,_:=tx.Table(1);c.Scan(nil,nil,func([]byte,a.RecordView)bool{m.RegisterSchema(tx);return true})", "generated mutation during scan"},
		{"m.OrdersTx(tx).Count()", "full table scan"},
		{"q:=m.OrdersTx(tx).Filter(m.OrderFieldAmount.GE(0));q.Sum(m.OrderFieldAmount)", "full table scan"},
		{"m.OrdersTx(tx).Min(m.OrderFieldAmount)", "full table scan"},
		{"m.OrdersTx(tx).FusedMax(m.OrderFieldAmount)", "full table scan"},
		{"m.OrdersTx(tx).Avg(m.OrderFieldAmount)", "full table scan"},
		{`q:=m.Orders(s); if cond { q=q.Filter(m.OrderPrimaryKey.EQ("a")) }; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); for range 2 { q=q.Filter(m.OrderPrimaryKey.EQ("a")) }; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); goto skip; q=q.Filter(m.OrderPrimaryKey.EQ("a")); skip: for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s).Filter(m.OrderPrimaryKey.EQ("a")); q=m.Orders(s); for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); fn:=func(){q=m.Orders(s)}; q=q.Filter(m.OrderPrimaryKey.EQ("a")); fn(); for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); p:=&q; *p=m.Orders(s); q=q.Filter(m.OrderPrimaryKey.EQ("a")); for range q.Iter(){}`, "full table scan"},
		{`q:=m.OrdersTx(tx); q=q.Filter(m.OrderPrimaryKey.EQ("a")); for range q.Iter(){m.PutOrder(tx,m.Order{})}`, "generated mutation during scan"},
		{`q:=m.OrdersTx(tx); if cond {q=m.OrdersTx(other)}; for range q.AllowFullScan().Iter(){m.PutOrder(tx,m.Order{})}`, "generated mutation during scan"},
		{`q:=m.OrdersTx(tx); if cond {q=m.OrdersTx(other)}; for range q.AllowFullScan().Iter(){m.PutOrder(other,m.Order{})}`, "generated mutation during scan"},
		{`q:=m.OrdersTx(tx); if cond {q=m.OrdersTx(other)}; copy:=q.Desc(); copy.AllowFullScan().Iter()(func(m.OrderView,error)bool{tx.Delete(nil);return true})`, "mutation during scan"},
		{`q:=m.OrdersTx(tx); p:=&q; *p=m.OrdersTx(other); for range q.AllowFullScan().Iter(){m.DeleteOrder(other,"a")}`, "generated mutation during scan"},
		{`q:=m.Orders(s); switch {case cond: q=q.AllowFullScan()}; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); switch any(s).(type){case nil: q=q.AllowFullScan()}; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); select {default: q=q.AllowFullScan()}; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s).AllowFullScan(); switch {case cond: q=m.Orders(s); fallthrough; default: for range q.Iter(){}}`, "full table scan"},
		{`q:=m.Orders(s).AllowFullScan(); for cond { for range q.Iter(){}; q=m.Orders(s) }`, "full table scan"},
		{`q:=m.Orders(s).AllowFullScan(); fn:=func(){for range q.Iter(){}}; fn()`, "full table scan"},
		{`q:=m.Orders(s); if cond {q=q.MatchFTS(m.OrderFieldNote,"x")}; for range q.Iter(){}`, "full table scan"},
		{`q:=m.Orders(s); if cond {q=m.Orders(s)}; q.Count()`, "full table scan"},
	}
	for _, tc := range cases {
		write(source, header+"func bad(s a.Snapshot,d *a.DB,tx,other a.WriteTx,cond bool){\n"+tc.body+"\n}\nvar _=m.Order{}\n")
		out, e := execIn(client, true, "go", "build", tool, ".")
		if e == nil || !strings.Contains(out, tc.reason) || !regexp.MustCompile(`client.go:4:[0-9]+: aether-fuse:`).MatchString(out) {
			t.Fatalf("%s: %s %v", tc.body, out, e)
		}
	}
	write(source, header+good+"type other struct{};func(other)Close()error{return nil};func(other)Iter(){};func okay(d,second *a.DB){d.Update(\"main\",func(tx a.WriteTx)error{other{}.Iter();_=other{}.Close();return second.Close()})}")
	write(filepath.Join(client, "allowed.go"), header+`
func RegisterSchema(a.WriteTx) error { return nil }
func allowed(s a.Snapshot, tx, other a.WriteTx) {
	rows := m.Orders(s).AllowFullScan().Iter
	for range rows() {}
	where := m.Orders(s).AllowFullScan().Where
	for range where(func(v m.OrderView) bool { return v.Amount()>0 }).Iter() {}
	put := tx.Put
	put = other.Put
	for range m.OrdersTx(tx).AllowFullScan().Iter() { put(nil, nil) }
	q := m.OrdersTx(tx)
	q.AllowFullScan().Count()
	q.Filter(m.OrderPrimaryKey.EQ("a")).Sum(m.OrderFieldAmount)
	q.Filter(m.OrderPrimaryKey.GE("a")).Min(m.OrderFieldAmount)
	q.AllowFullScan().Max(m.OrderFieldAmount)
	q.AllowFullScan().Avg(m.OrderFieldAmount)
	m.Orders(s).Filter(m.OrderFieldAmount.GE(0)).Count()
	m.Orders(s).Sum(m.OrderFieldAmount)
	for range q.AllowFullScan().Iter() {
		m.RegisterSchema(other)
		RegisterSchema(tx)
	}
}
`)
	must(client, true, "go", "build", tool, ".")
	location := filepath.Join(client, "location_test.go")
	write(location, "package app_test\nimport (m \"example.org/app/model\"; \"testing\";a \""+core+"\";\"path/filepath\")\nfunc TestLocation(t *testing.T){db,e:=a.Open(filepath.Join(t.TempDir(),\"db\"),nil);if e!=nil{t.Fatal(e)};defer db.Close();h,e:=db.Update(\"main\",func(tx a.WriteTx)error{if e:=m.RegisterSchema(tx);e!=nil{return e};return m.PutOrder(tx,m.Order{Key:\"k\"})});if e!=nil{t.Fatal(e)};snap,_:=db.SnapshotAt(h);defer snap.Close();\nfor range m.Orders(snap).AllowFullScan().Iter(){panic(\"location probe\")} }")
	loc, err := execIn(client, true, "go", "test", "-trimpath", tool, "-run", "TestLocation", ".")
	if err == nil || !strings.Contains(loc, "example.org/app/location_test.go:4") {
		t.Fatalf("lost source location: %s", loc)
	}
	os.Remove(location)
	data = []byte(strings.Replace(string(data), "\"dimension\": 2", "\"dimension\": 3", 1))
	write(schema, string(data))
	generate("--allow-search-change")
	write(source, header+"func query(s a.Snapshot){m.Orders(s).NearVector(m.OrderFieldEmbedding,[]float32{1,0})}")
	os.Remove(schema)
	os.Remove(filepath.Join(pkg, "schema.lock.json"))
	out, e := execIn(client, true, "go", "build", tool, ".")
	if e == nil || !strings.Contains(out, "expected 3") {
		t.Fatal("stale archive metadata", out, e)
	}
	write(source, header+good)
	rsp := filepath.Join(d, "response")
	write(rsp, "-V=full\n")
	compiler := filepath.Join(runtime.GOROOT(), "pkg", "tool", runtime.GOOS+"_"+runtime.GOARCH, "compile")
	if s := must(client, false, bin, compiler, "@"+rsp); !strings.Contains(s, "aether-fuse=") {
		t.Fatal(s)
	}
	for _, p := range []string{"AuditTx", "PutLogs"} {
		write(schema, strings.Replace(string(data), "\"name\": \"Order\"", "\"name\": \"Order\", \"go_plural\": \""+p+"\"", 1))
		generate()
		allowed := strings.ReplaceAll(good, "Orders", p)
		write(filepath.Join(client, "allowed.go"), header+"var _=m.Order{};var _ a.Snapshot")
		write(source, header+allowed+"func ok(s a.Snapshot,tx,other a.WriteTx){m."+p+"(s).Count(); open:=m."+p+"Tx; for range open(tx).AllowFullScan().Iter(){m.GetOrderTx(tx,\"k\");m.PutOrder(other,m.Order{});m."+p+"Tx(tx)}}")
		must(client, true, "go", "build", tool, ".")
		pre := "type opener func(a.WriteTx) a.TypedQuery[m.OrderView];func (p *opener) Set(v opener){*p=v}\n"
		for _, body := range []string{
			"open:=m." + p + "Tx;for range open(tx).AllowFullScan().Iter(){m.PutOrder(tx,m.Order{})}",
			"open:=m." + p + "Tx;for range open(tx).AllowFullScan().Iter(){m.DeleteOrder(tx,\"k\")}",
			"open:=m." + p + ";for _,open=range []func(a.Snapshot,...a.QueryOption)a.TypedQuery[m.OrderView]{open}{};open(s).Count()",
			"open:=m." + p + ";_= &open;open(s).Count()",
			"open:=m." + p + ";open=m." + p + ";open(s).Count()",
			"var open func(a.Snapshot,...a.QueryOption)a.TypedQuery[m.OrderView];if s!=nil{open=m." + p + "};open(s).Count()",
			"var open opener=m." + p + "Tx;open.Set(m." + p + "Tx);open(tx).Count()",
		} {
			write(source, header+pre+"func bad(s a.Snapshot,tx a.WriteTx){"+body+"}")
			out, e := execIn(client, true, "go", "build", tool, ".")
			if e == nil || !strings.Contains(out, "aether-fuse:") {
				t.Fatalf("%s: %s %v", body, out, e)
			}
		}
	}
	_, e = execIn(client, false, bin, compiler, "-unknown-aether-flag")
	var exit *exec.ExitError
	if !errors.As(e, &exit) {
		t.Fatal("missing exit code", e)
	}
}
