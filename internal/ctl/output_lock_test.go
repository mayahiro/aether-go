package ctl

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	a "github.com/mayahiro/aether-go"
)

func holdOutput(t *testing.T, path string, attempt func()) {
	t.Helper()
	db, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	put := func(key string) {
		t.Helper()
		if _, err := db.Update("main", func(tx a.WriteTx) error {
			return tx.Put([]byte(key), []byte(key))
		}); err != nil {
			t.Fatal(err)
		}
	}
	put("before")
	attempt()
	put("after")
	if err := db.SyncToDisk(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLockedOutput(t *testing.T) {
	if path := os.Getenv("AETHER_TEST_OUTPUT_WRITER"); path != "" {
		holdOutput(t, path, func() {
			fmt.Fprintln(os.Stdout, "ready")
			io.Copy(io.Discard, os.Stdin)
		})
		return
	}
	for _, mode := range []string{"local", "process"} {
		t.Run(mode, func(t *testing.T) {
			path, _ := seed(t)
			target := filepath.Join(filepath.Dir(path), "busy")
			attempt := func() {
				before := image(t, target)
				src, err := a.Open(path, nil)
				if err != nil {
					t.Fatal(err)
				}
				_, err = src.ExportSnapshot(t.Context(), target, a.SnapshotExportOptions{})
				if closeErr := src.Close(); closeErr != nil || !errors.Is(err, a.ErrAlreadyOpen) {
					t.Fatal(err, closeErr)
				}
				for _, args := range [][]string{{"snapshot"}, {"export", "--table", "Order"}} {
					var out bytes.Buffer
					code := Run(t.Context(), append(args, "--json", "--out", target, path), &out, &out)
					if code != 1 || !bytes.Contains(out.Bytes(), []byte(`"kind":"already_open"`)) {
						t.Fatal(code, out.String())
					}
				}
				if !bytes.Equal(before, image(t, target)) {
					t.Fatal("locked file changed")
				}
			}
			if mode == "local" {
				holdOutput(t, target, attempt)
			} else {
				cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLockedOutput$")
				cmd.Env = append(os.Environ(), "AETHER_TEST_OUTPUT_WRITER="+target)
				cmd.Stderr = os.Stderr
				stop, err := cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				ready, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				func() {
					defer func() {
						stop.Close()
						if err := cmd.Wait(); err != nil {
							t.Error(err)
						}
					}()
					if line, err := bufio.NewReader(ready).ReadString('\n'); err != nil || line != "ready\n" {
						t.Fatal(line, err)
					}
					attempt()
				}()
			}
			db, err := a.Open(target, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			err = db.View("main", func(s a.Snapshot) error {
				for _, key := range []string{"before", "after"} {
					if v, ok, err := s.Get([]byte(key)); err != nil || !ok || string(v) != key {
						return fmt.Errorf("%s: %q %v %v", key, v, ok, err)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
