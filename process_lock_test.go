//go:build darwin || linux || dragonfly || freebsd || netbsd || openbsd || windows

package aether

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestProcessLock(t *testing.T) {
	if mode := os.Getenv("AETHER_TEST_PROCESS_LOCK"); mode != "" {
		if mode == "race" {
			done := make(chan struct{})
			go func() { io.Copy(io.Discard, os.Stdin); close(done) }()
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				d, err := Open(os.Getenv("AETHER_TEST_LOCK_PATH"), nil)
				if d != nil {
					d.Close()
				}
				wantErr(t, err, ErrAlreadyOpen)
				if i == 0 {
					fmt.Fprintln(os.Stdout, "ready")
				}
			}
		}
		db, err := Open(os.Getenv("AETHER_TEST_LOCK_PATH"), nil)
		if mode == "busy" {
			wantErr(t, err, ErrAlreadyOpen)
			return
		}
		requireOK(t, err)
		defer db.Close()
		if mode == "hold" {
			fmt.Fprintln(os.Stdout, "ready")
			io.Copy(io.Discard, os.Stdin)
		}
		return
	}
	path := filepath.Join(t.TempDir(), "data")
	child := func(mode string) *exec.Cmd {
		c := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestProcessLock$")
		c.Env = append(os.Environ(), "AETHER_TEST_PROCESS_LOCK="+mode, "AETHER_TEST_LOCK_PATH="+path)
		return c
	}
	probe := func(mode string) {
		t.Helper()
		if out, err := child(mode).CombinedOutput(); err != nil {
			t.Fatalf("%s: %s: %v", mode, out, err)
		}
	}
	db, err := Open(path, nil)
	requireOK(t, err)
	head := mustPut(t, db, "main", "k", []byte("v"))
	probe("busy")
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	probe("busy")
	racer := child("race")
	stop, err := racer.StdinPipe()
	requireOK(t, err)
	defer stop.Close()
	ready, err := racer.StdoutPipe()
	requireOK(t, err)
	requireOK(t, racer.Start())
	defer racer.Process.Kill()
	if line, err := bufio.NewReader(ready).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatal(line, err)
	}
	for range 6 {
		_, err = db.Compact(t.Context(), RetentionPolicy{})
		requireOK(t, err)
	}
	requireOK(t, stop.Close())
	requireOK(t, racer.Wait())
	sn, err := db.SnapshotAt(head)
	requireOK(t, err)
	requireOK(t, db.Close())
	probe("busy")
	requireOK(t, sn.Close())
	probe("free")
	c := child("hold")
	in, err := c.StdinPipe()
	requireOK(t, err)
	defer in.Close()
	out, err := c.StdoutPipe()
	requireOK(t, err)
	requireOK(t, c.Start())
	defer c.Process.Kill()
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || line != "ready\n" {
		t.Fatal(line, err)
	}
	probe("busy")
	requireOK(t, c.Process.Kill())
	var killed *exec.ExitError
	if !errors.As(c.Wait(), &killed) {
		t.Fatal("child was not killed")
	}
	probe("free")
}
