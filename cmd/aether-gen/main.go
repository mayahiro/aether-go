package main

import (
	"flag"
	"fmt"
	"github.com/mayahiro/aether-go/internal/codegen"
	"os"
)

func main() {
	var o codegen.Options
	flag.StringVar(&o.In, "in", "", "input schema JSON")
	flag.StringVar(&o.Out, "out", "", "generated Go file")
	flag.StringVar(&o.IR, "ir", "", "canonical IR output")
	flag.StringVar(&o.Lock, "lock", "", "schema lock file")
	flag.BoolVar(&o.Check, "check", false, "verify generated outputs without writing")
	flag.BoolVar(&o.AllowSearchChange, "allow-search-change", false, "permit incompatible search definitions")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if e := codegen.Generate(o); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
