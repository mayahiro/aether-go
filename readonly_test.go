package aether

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestReadOnlyObservation(t *testing.T) {
	for _, v := range []uint32{1, 2} {
		path := filepath.Join(t.TempDir(), "main")
		db, err := Open(path, &Options{FormatVersion: v})
		requireOK(t, err)
		a := mustPut(t, db, "main", "a", []byte("1"))
		requireOK(t, db.Branch("before", "main"))
		mustPut(t, db, "main", "b", []byte("2"))
		b := mustPut(t, db, "main", "c", []byte("3"))
		held, err := OpenReadOnly(path)
		requireOK(t, err)
		requireOK(t, held.Close())
		requireOK(t, db.Close())
		raw, err := os.ReadFile(path)
		requireOK(t, err)
		raw = append(raw, []byte("uncommitted tail")...)
		requireOK(t, os.WriteFile(path, raw, 0600))
		side := []byte("external sidecar")
		requireOK(t, os.WriteFile(path+".derived", side, 0600))
		r, err := OpenReadOnlyContext(t.Context(), path)
		requireOK(t, err)
		names, err := r.Branches()
		if err != nil || !slices.Equal(names, []string{"before", "main"}) {
			t.Fatal(names, err)
		}
		got, err := r.Head("main")
		if err != nil || got != b {
			t.Fatal(got, err)
		}
		snap, err := r.SnapshotAt(a)
		requireOK(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for _, e := range r.DiffBranches(ctx, "before", "main") {
			wantErr(t, e, context.Canceled)
		}
		rows := 0
		for change, e := range r.DiffCommits(t.Context(), a, b) {
			requireOK(t, e)
			if rows >= 2 || string(change.Key) != []string{"b", "c"}[rows] {
				t.Fatal(change)
			}
			requireOK(t, r.Close())
			rows++
		}
		if rows != 2 {
			t.Fatal(rows)
		}
		_, err = r.Head("main")
		wantErr(t, err, ErrClosed)
		requireOK(t, ReverseScan(snap, nil, nil, func(e Entry) bool { return string(e.Key) == "a" }))
		requireOK(t, snap.Close())
		for name, want := range map[string][]byte{path: raw, path + ".derived": side} {
			got, err := os.ReadFile(name)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal(name, err)
			}
		}
	}
	for _, raw := range [][]byte{nil, {}, []byte("corrupt")} {
		path := filepath.Join(t.TempDir(), "invalid")
		if raw != nil {
			requireOK(t, os.WriteFile(path, raw, 0600))
		}
		if _, err := OpenReadOnly(path); err == nil {
			t.Fatal("accepted invalid database")
		}
		got, err := os.ReadFile(path)
		if raw == nil && !errors.Is(err, os.ErrNotExist) || raw != nil && (err != nil || !bytes.Equal(raw, got)) {
			t.Fatal(got, err)
		}
		if _, err = os.Stat(path + ".derived"); !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}
