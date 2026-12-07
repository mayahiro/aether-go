package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mayahiro/aether-go/internal/codegen"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, out, stderr io.Writer) int {
	var o codegen.Options
	f := flag.NewFlagSet("aether-gen", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&o.In, "in", "", "path (required)   Input schema JSON")
	f.StringVar(&o.Out, "out", "", "path (required)   Generated Go file")
	f.StringVar(&o.IR, "ir", "", "path (optional)   Write canonical schema IR")
	f.StringVar(&o.Lock, "lock", "", "path (default <dir of --in>/schema.lock.json)   Schema history")
	f.BoolVar(&o.Check, "check", false, "bool (default false)   Verify output contents without writing")
	f.BoolVar(&o.AllowSearchChange, "allow-search-change", false, "bool (default false)   Permit incompatible search changes")
	err := f.Parse(args)
	if err == flag.ErrHelp || len(args) == 1 && args[0] == "help" {
		fmt.Fprintln(out, "Usage: aether-gen --in schema.json --out store.go [flags]")
		f.VisitAll(func(v *flag.Flag) { fmt.Fprintf(out, "  --%s %s\n", v.Name, v.Usage) })
		fmt.Fprint(out, genHelp)
		return 0
	}
	switch {
	case err != nil:
	case f.NArg() != 0:
		err = fmt.Errorf("unexpected positional argument %q", f.Arg(0))
	case o.In == "" || o.Out == "":
		err = fmt.Errorf("--in and --out are required")
	}
	if err != nil {
		fmt.Fprintf(stderr, "%v\nsee: aether-gen --help\n", err)
		return 2
	}
	if e := codegen.Generate(o); e != nil {
		fmt.Fprintln(stderr, e)
		return 1
	}
	return 0
}

const genHelp = `  -h, --help, help   Show this help

Schema input
  {"spec_version":1,"schema_version":1,"package":"store","tables":[{"id":1,"name":"Order","primary_key":{"source":"collection_key","type":"bytes"},"fields":[{"id":0,"name":"amount","type":"int64","nullable":false}]}]}
  Set go_plural on a table to override its generated query name. Physical field
  types: bool, int64, uint64, float64, timestamp_ns, bytes, string, hash32.
  Optional search entries specify version, table_id, indexed_fts and/or vector.
  Tables can declare indexes with id, name and ordered fields. Set unique for
  uniqueness, and desc on a field for descending order.

Generated API
  MigrateSchema, RegisterSchema, Put<T>, Delete<T>, Get<T>, Get<T>Tx,
  <T>View.Copy(), <Plural>(snap), <Plural>Tx(tx), Diff<Plural>, Diff<Plural>Branches
  Indexed schemas also expose <Plural>By<Index>, unique lookups and PruneIndexes.

Files and compatibility
  Use distinct paths for input, Go output, lock, IR and the adjacent .guard,
  including symlinks and hard links. Generated outputs have mode 0644.
  Keep schema.lock.json with the bindings. Start at schema_version 1 and
  advance one version for compatible physical changes (new tables, appended
  nullable fields, deprecations). Review incompatible search changes before
  using --allow-search-change, then rebuild affected indexes.

Examples
  aether-gen --in orders.aether.schema.json --out store_aether.go
  aether-gen --in orders.aether.schema.json --out store_aether.go --check
  //go:generate aether-gen --in orders.aether.schema.json --out store_aether.go

Exit codes
  0 generated, checked or displayed help
  1 input, compatibility, output or stale-file error (regenerate before CI --check)
  2 invalid arguments (see flags above)

Docs
  https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aether-gen
`
