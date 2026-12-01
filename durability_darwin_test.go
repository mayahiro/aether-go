package aether

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/mayahiro/aether-go/internal/storage"
)

func cloneLiveFile(t *testing.T, path string) string {
	t.Helper()
	clone := filepath.Join(t.TempDir(), "copy")
	if out, err := exec.Command("/bin/cp", "-c", path, clone).CombinedOutput(); err != nil {
		t.Fatalf("file clone: %s: %v", out, err)
	}
	return clone
}

func TestAcknowledgedFileClone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "live")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	checkClone := func(branch string, head Hash32, value []byte) {
		t.Helper()
		copied, err := Open(cloneLiveFile(t, path), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := copied.Close(); err != nil {
				t.Error(err)
			}
		}()
		err = copied.View(branch, func(s Snapshot) error {
			v, ok, err := s.Get([]byte("key"))
			if err != nil || !ok || !bytes.Equal(v, value) || s.CommitHash() != head {
				t.Fatalf("clone lost head or value for %q at %x: %v", branch, head, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 8; i++ {
		value := bytes.Repeat([]byte{byte(1 + i)}, 3300)
		head, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("key"), value) })
		if err != nil {
			t.Fatal(err)
		}
		checkClone("main", head, value)
		branch := "branch-" + string(rune('a'+i))
		if err := db.Branch(branch, "main"); err != nil {
			t.Fatal(err)
		}
		checkClone(branch, head, value)
	}
}

func TestSyncedResizeFileClone(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
	}{{"grow", 16384}, {"shrink", 4096}} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "live")
			f, err := (storage.OSFS{}).OpenOwned(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err := f.Truncate(8192); err != nil {
				t.Fatal(err)
			}
			payload := []byte("written before resize")
			if err := storage.WriteAt(f, payload, 256); err != nil {
				t.Fatal(err)
			}
			if err := f.Truncate(tc.size); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(cloneLiveFile(t, path))
			if err != nil {
				t.Fatal(err)
			}
			want := make([]byte, tc.size)
			copy(want[256:], payload)
			if !bytes.Equal(got, want) {
				t.Fatalf("clone contents differ after resize to %d (got %d bytes)", tc.size, len(got))
			}
		})
	}
}

func TestCompactedFileClone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "live")
	db, err := Open(path, nil)
	requireOK(t, err)
	defer db.Close()
	h := mustPut(t, db, "main", "v", blobValue)
	g := db.current.Load().store.Generation
	probes := 0
	db.checkpoint = func(point string) {
		if point == "compact-verified" || point == "compact-before-publish" {
			done := make(chan error, 1)
			go func() {
				other, err := Open(path, nil)
				if err == nil {
					other.Close()
				}
				done <- err
			}()
			wantErr(t, await(t, done), ErrAlreadyOpen)
			probes++
		}
	}
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if probes != 2 {
		t.Fatal("ownership probes", probes)
	}
	for slot := range 2 {
		copy := cloneLiveFile(t, path)
		f, err := os.OpenFile(copy, os.O_RDWR, 0)
		requireOK(t, err)
		_, err = f.WriteAt([]byte{0}, int64(slot*storage.BlockSize))
		requireOK(t, err)
		requireOK(t, f.Sync())
		requireOK(t, f.Close())
		recovered, err := Open(copy, nil)
		requireOK(t, err)
		want := g + 1
		if int((want+1)&1) == slot {
			want--
		}
		got, err := recovered.Head("main")
		requireOK(t, err)
		if got != h || recovered.current.Load().store.Generation != want {
			t.Fatal("clone recovered the wrong slot", slot, want)
		}
		checkView(t, recovered, "main", 1, func(int) Entry { return Entry{[]byte("v"), blobValue} })
		requireOK(t, recovered.Close())
	}
}
