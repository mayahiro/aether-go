package main

import (
	"github.com/mayahiro/aether-go/internal/fuse"
	"os"
)

func main() { os.Exit(fuse.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }
