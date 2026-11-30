package aether

import (
	"bytes"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestAcknowledgedFileClone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "live")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 8; i++ {
		value := bytes.Repeat([]byte{byte(1 + i)}, 3300)
		head, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("key"), value) })
		if err != nil {
			t.Fatal(err)
		}
		clone := filepath.Join(dir, "copy-"+string(rune('a'+i)))
		if out, err := exec.Command("/bin/cp", "-c", path, clone).CombinedOutput(); err != nil {
			t.Fatalf("file clone: %s: %v", out, err)
		}
		copied, err := Open(clone, nil)
		if err != nil {
			t.Fatalf("generation %d: %v", i, err)
		}
		err = copied.View("main", func(s Snapshot) error {
			v, ok, err := s.Get([]byte("key"))
			if err != nil || !ok || !bytes.Equal(v, value) || s.CommitHash() != head {
				t.Fatalf("clone lost generation %d: %v", i, err)
			}
			return nil
		})
		copied.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}
