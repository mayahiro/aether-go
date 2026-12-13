package dst

import (
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/storage"
)

func TestSnapshotBusyTarget(t *testing.T) {
	fs := New(1)
	f, err := fs.OpenOwned("source")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w, err := fs.BeginSnapshot(f, "out")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Cleanup()
	if err := w.Candidate().Close(); err != nil {
		t.Fatal(err)
	}
	writer, err := fs.OpenOwned("out")
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := fs.BeginSnapshot(f, "out"); !errors.Is(err, storage.ErrAlreadyOpen) {
		t.Fatal(err)
	}
	if err := w.Publish(t.Context()); !errors.Is(err, storage.ErrAlreadyOpen) {
		t.Fatal(err)
	}
}

func TestSnapshotNamespace(t *testing.T) {
	fs := New(1)
	fs.Restore("dir/source", []byte("source"))
	fs.Restore("link.derived", []byte("sidecar"))
	fs.files["link"] = &inode{symlink: "dir/source"}
	fs.files["other"] = fs.files["dir/source"]
	fs.files["side-alias"] = fs.files["link.derived"]
	f, err := fs.OpenOwned("link")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	names := fs.Names()
	for _, path := range []string{"dir", "dir/source", "link", "other", "side-alias", "link.derived", "dir/source.derived", "link.lock", "dir/source.lock"} {
		if _, err := fs.BeginSnapshot(f, path); !errors.Is(err, os.ErrInvalid) {
			t.Fatal(path, err)
		}
	}
	work, err := fs.BeginSnapshot(f, "out")
	if err != nil {
		t.Fatal(err)
	}
	if err := work.Candidate().Close(); err != nil {
		t.Fatal(err)
	}
	fs.files["out"] = fs.files["dir/source"]
	if err := work.Publish(t.Context()); !errors.Is(err, os.ErrInvalid) {
		t.Fatal(err)
	}
	if err := work.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if fs.files["out"] != fs.files["dir/source"] {
		t.Fatal("published over source alias")
	}
	delete(fs.files, "out")
	if !slices.Equal(names, fs.Names()) {
		t.Fatal(fs.Names())
	}
}
