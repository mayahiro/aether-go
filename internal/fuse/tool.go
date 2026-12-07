package fuse

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	goversion "go/version"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

const core = "github.com/mayahiro/aether-go"

func Run(args []string, in io.Reader, out, stderr io.Writer) int {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Fprint(out, toolHelp)
		return 0
	}
	dump := os.Getenv("AETHER_FUSE_DUMP") == "1"
	if len(args) > 0 && args[0] == "-aether-fuse-dump" {
		dump = true
		args = args[1:]
	}
	fail := func(e error) int { fmt.Fprintln(stderr, e); return 1 }
	if len(args) == 0 {
		fmt.Fprintln(stderr, "aether-fuse: missing tool\nsee: aether-fuse --help")
		return 2
	}
	tool, args := args[0], args[1:]
	invoke := func(args []string, out io.Writer) int {
		cmd := exec.Command(tool, args...)
		cmd.Stdin = in
		cmd.Stdout = out
		cmd.Stderr = stderr
		if e := cmd.Run(); e != nil {
			var exit *exec.ExitError
			if errors.As(e, &exit) {
				return exit.ExitCode()
			}
			return fail(e)
		}
		return 0
	}
	if name := filepath.Base(tool); name != "compile" && name != "compile.exe" {
		return invoke(args, out)
	}
	hasResponse := slices.ContainsFunc(args, func(s string) bool { return strings.HasPrefix(s, "@") })
	legacy := false
	if hasResponse {
		release := runtime.Version()
		if b, e := os.ReadFile(filepath.Join(filepath.Dir(tool), "..", "..", "..", "VERSION")); e == nil {
			release, _, _ = strings.Cut(string(b), "\n")
		}
		legacy = goversion.Lang(release) == "go1.26"
	}
	expanded, e := expand(args, 0, legacy)
	if e != nil {
		return fail(e)
	}
	if len(expanded) == 1 && (expanded[0] == "-V=full" || expanded[0] == "-V") {
		var b bytes.Buffer
		if code := invoke(expanded, &b); code != 0 {
			return code
		}
		path, e := os.Executable()
		if e != nil {
			return fail(e)
		}
		f, e := os.Open(path)
		if e != nil {
			return fail(e)
		}
		h := sha256.New()
		_, e = io.Copy(h, f)
		f.Close()
		if e != nil {
			return fail(e)
		}
		fmt.Fprintf(h, "/dsl=1/dump=%t", dump)
		v, e := version(b.String(), h.Sum(nil), expanded[0] == "-V=full")
		if e != nil {
			return fail(e)
		}
		fmt.Fprintln(out, v)
		return 0
	}
	cfg, e := readConfig(flagValue(expanded, "-importcfg"))
	if e != nil {
		return fail(e)
	}
	yes, e := cfg.relevant()
	if e != nil {
		return fail(e)
	}
	if !yes {
		return invoke(args, out)
	}
	plan, e := analyze(expanded, cfg)
	if e != nil {
		return fail(e)
	}
	if len(plan) == 0 {
		return invoke(args, out)
	}
	dir, e := os.MkdirTemp("", "aether-fuse-*")
	if e != nil {
		return fail(e)
	}
	defer os.RemoveAll(dir)
	for i, arg := range expanded {
		edits, ok := plan[arg]
		if !ok {
			continue
		}
		data, e := os.ReadFile(arg)
		if e != nil {
			return fail(e)
		}
		name, e := filepath.Abs(arg)
		if e != nil {
			return fail(e)
		}
		var b bytes.Buffer
		fmt.Fprintf(&b, "//line %s:1:1\n", name)
		prev := 0
		for _, edit := range edits {
			b.Write(data[prev:edit.offset])
			b.WriteString(edit.name)
			prev = edit.offset + edit.length
			fmt.Fprintf(&b, "/*line %s:%d:%d*/", edit.original.Filename, edit.original.Line, edit.original.Column)
		}
		b.Write(data[prev:])
		p := filepath.Join(dir, strconv.Itoa(i)+"_"+filepath.Base(arg))
		if e = os.WriteFile(p, b.Bytes(), 0600); e != nil {
			return fail(e)
		}
		expanded[i] = p
		if dump {
			fmt.Fprintf(stderr, "aether-fuse: %s\n%s\n", arg, b.Bytes())
		}
	}
	if hasResponse {
		var b strings.Builder
		for _, arg := range expanded {
			if legacy {
				b.WriteString(strings.NewReplacer("\\", "\\\\", "\n", "\\n").Replace(arg))
			} else {
				b.WriteByte(39)
				b.WriteString(strings.ReplaceAll(arg, "'", "'\\''"))
				b.WriteByte(39)
			}
			b.WriteByte('\n')
		}
		p := filepath.Join(dir, "compile.args")
		if e := os.WriteFile(p, []byte(b.String()), 0600); e != nil {
			return fail(e)
		}
		return invoke([]string{"@" + p}, out)
	}
	return invoke(expanded, out)
}

const toolHelp = `Usage: aether-fuse [-aether-fuse-dump] <go-tool> [tool arguments]
Use as a Go compiler wrapper to specialize generated queries.
  go build -toolexec=/path/to/aether-fuse ./...
  go test -race -toolexec=/path/to/aether-fuse ./...
  AETHER_FUSE_DUMP=1 go build -toolexec=/path/to/aether-fuse ./...
  go build -toolexec="/path/to/aether-fuse -aether-fuse-dump" ./...
Dump writes transformed source to stderr. Use -a to force a cached build to run.
Eligible Where predicates become FusedWhere. Iter, Count, Sum, Avg, Min, Max
and Search use their Fused* implementations.

Static checks and fixes
  Full table scan: add Filter(<T>PrimaryKey.EQ/GE/GT/LE/LT(...)) or
    AllowFullScan() to unbounded iteration and transaction aggregates. Build
    constraints in one chain or unconditionally in the same block. Conditional
    filters and loop-carried constraints cannot establish a bound.
  Mutation during scan: move Put/Delete/SetSchema and generated Put<T>,
    Delete<T> or RegisterSchema on the scanned transaction outside its range
    loop or callback. Collect keys or call Copy() on rows, then update.
  Reentrant DB write: finish the Update/Batch callback before calling Update,
    Batch, SyncToDisk or Close on the same *DB.
  Search fields and vector dimensions: use an indexed column for MatchFTS or
    NearVector. Match fixed array and slice literal lengths to the schema dimension.

Exit codes: 0 success or help, 1 static check or tool launch failure,
2 missing tool. A child Go tool's exit code is passed through.
Docs: https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aether-fuse
`

func version(line string, digest []byte, full bool) (string, error) {
	fields := strings.Fields(line)
	if len(fields) < 3 || fields[0] != "compile" || fields[1] != "version" {
		return "", fmt.Errorf("aether-fuse: unknown compiler identity %q", line)
	}
	line = strings.TrimSpace(line)
	suffix := base64.RawURLEncoding.EncodeToString(digest)
	if full && strings.Contains(fields[2], "devel") {
		id := fields[len(fields)-1]
		if !strings.HasPrefix(id, "buildID=") {
			return "", fmt.Errorf("aether-fuse: missing development buildID")
		}
		prefix, content, ok := strings.Cut(id, "/")
		if !ok || content == "" {
			return "", fmt.Errorf("aether-fuse: invalid development buildID")
		}
		h := sha256.Sum256([]byte(content + "/" + suffix))
		return strings.TrimSuffix(line, id) + prefix + "/" + base64.RawURLEncoding.EncodeToString(h[:]), nil
	}
	return line + " aether-fuse=" + suffix, nil
}
func flagValue(args []string, key string) string {
	for i, arg := range args {
		if arg == key && i+1 < len(args) {
			return args[i+1]
		}
		if s, ok := strings.CutPrefix(arg, key+"="); ok {
			return s
		}
	}
	return ""
}
func expand(args []string, depth int, legacy bool) ([]string, error) {
	if depth > 32 {
		return nil, errors.New("aether-fuse: nested response files exceed limit")
	}
	var out []string
	for _, arg := range args {
		if !strings.HasPrefix(arg, "@") {
			out = append(out, arg)
			continue
		}
		b, e := os.ReadFile(arg[1:])
		if e != nil {
			return nil, e
		}
		var words []string
		if legacy {
			words = strings.Split(strings.TrimSpace(strings.ReplaceAll(string(b), "\r", "")), "\n")
			for i, s := range words {
				words[i] = strings.NewReplacer(`\\`, `\`, `\n`, "\n").Replace(s)
			}
		} else {
			words = splitArgs(string(b))
		}
		list, e := expand(words, depth+1, legacy)
		if e != nil {
			return nil, e
		}
		out = append(out, list...)
	}
	return out, nil
}
func splitArgs(s string) []string {
	var args []string
	var b strings.Builder
	var quote byte
	started := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote == 0 && strings.ContainsRune(" \t\r\n", rune(c)) {
			if started {
				args = append(args, b.String())
				b.Reset()
				started = false
			}
			continue
		}
		if quote == 0 && (c == '"' || c == 39) {
			quote = c
			started = true
			continue
		}
		if quote != 0 && c == quote {
			quote = 0
			continue
		}
		if c == 92 && quote != 39 && i+1 < len(s) {
			next := s[i+1]
			if next == '\n' {
				i++
				continue
			}
			if next == '\r' && i+2 < len(s) && s[i+2] == '\n' {
				i += 2
				continue
			}
			if quote == 0 || strings.ContainsRune("\\\""+"$"+string(rune(96)), rune(next)) {
				i++
				c = next
			}
		}
		started = true
		b.WriteByte(c)
	}
	if started {
		args = append(args, b.String())
	}
	return args
}

type config struct{ files, aliases map[string]string }

func readConfig(path string) (config, error) {
	c := config{map[string]string{}, map[string]string{}}
	if path == "" {
		return c, nil
	}
	b, e := os.ReadFile(path)
	if e != nil {
		return c, e
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		kind, pair, _ := strings.Cut(strings.TrimSpace(line), " ")
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		switch kind {
		case "packagefile":
			c.files[k] = v
		case "importmap":
			c.aliases[k] = v
		}
	}
	return c, nil
}
func (c config) relevant() (bool, error) {
	if c.files[core] != "" {
		return true, nil
	}
	for path, file := range c.files {
		if !strings.Contains(strings.Split(path, "/")[0], ".") {
			if st, e := os.Stat(filepath.Join(runtime.GOROOT(), "src", filepath.FromSlash(path))); e == nil && st.IsDir() {
				continue
			}
		}
		f, e := os.Open(file)
		if e != nil {
			return false, e
		}
		var header [68]byte
		_, e = io.ReadFull(f, header[:])
		if e != nil {
			f.Close()
			return false, e
		}
		if string(header[:8]) != "!<arch>\n" || strings.TrimSpace(string(header[8:24])) != "__.PKGDEF" {
			f.Close()
			continue
		}
		n, e := strconv.ParseInt(strings.TrimSpace(string(header[56:66])), 10, 64)
		if e != nil {
			f.Close()
			return false, e
		}
		b, e := io.ReadAll(io.LimitReader(f, n))
		f.Close()
		if e != nil {
			return false, e
		}
		if bytes.Contains(b, []byte("AetherDSLVersion")) {
			return true, nil
		}
	}
	return false, nil
}

type mappedImporter struct {
	base types.Importer
	cfg  config
}

func (m mappedImporter) Import(path string) (*types.Package, error) {
	if mapped := m.cfg.aliases[path]; mapped != "" {
		path = mapped
	}
	return m.base.Import(path)
}

type edit struct {
	offset, length int
	name           string
	original       token.Position
}

func analyze(args []string, c config) (map[string][]edit, error) {
	fs := token.NewFileSet()
	var files []*ast.File
	for _, arg := range args {
		if strings.HasSuffix(arg, ".go") {
			f, e := parser.ParseFile(fs, arg, nil, parser.SkipObjectResolution)
			if e != nil {
				return nil, e
			}
			files = append(files, f)
		}
	}
	if len(files) == 0 {
		return nil, nil
	}
	imp := importer.ForCompiler(fs, "gc", func(path string) (io.ReadCloser, error) {
		p := c.files[path]
		if p == "" {
			return nil, fmt.Errorf("missing importcfg packagefile for %s", path)
		}
		return os.Open(p)
	})
	arch := os.Getenv("GOARCH")
	if arch == "" {
		arch = runtime.GOARCH
	}
	conf := types.Config{GoVersion: flagValue(args, "-lang"), Importer: mappedImporter{imp, c}, Sizes: types.SizesFor("gc", arch), FakeImportC: true}
	info := &types.Info{Scopes: map[ast.Node]*types.Scope{}, Types: map[ast.Expr]types.TypeAndValue{}, Uses: map[*ast.Ident]types.Object{}, Defs: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
	path := flagValue(args, "-p")
	if path == "" {
		path = files[0].Name.Name
	}
	if _, e := conf.Check(path, fs, files, info); e != nil {
		return nil, e
	}
	a := checker{info: info, fs: fs, aliases: map[types.Object]ast.Expr{}, edits: map[string][]edit{},
		escaped: map[types.Object]bool{}, querySources: map[types.Object][]ast.Expr{}, queryPlans: map[*ast.Ident]plan{}}
	for _, f := range files {
		a.bind(f)
	}
	for _, f := range files {
		a.flow(f, nil)
	}
	for _, f := range files {
		a.inspect(f)
	}
	if len(a.errors) > 0 {
		return nil, errors.Join(a.errors...)
	}
	for _, edits := range a.edits {
		slices.SortFunc(edits, func(x, y edit) int { return x.offset - y.offset })
	}
	return a.edits, nil
}
