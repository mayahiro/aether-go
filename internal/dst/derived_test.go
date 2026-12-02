package dst

import (
	"bytes"
	"testing"

	"github.com/mayahiro/aether-go/internal/derived"
)

func TestDerivedNamespace(t *testing.T) {
	fs := New(7)
	f, _ := fs.OpenOwned("db")
	defer f.Close()
	s := derived.Open(fs, "db", f)
	s.Put(derived.Key{1}, derived.Key{2}, []byte("cache"))
	s.Close()
	original := fs.Image("db.derived")
	owner := fs.files["db.derived"]
	for _, tc := range []string{"hard", "symbolic", "foreign", "empty", "future", "broken", "locked"} {
		fs.files["db.derived"] = owner
		raw := bytes.Clone(original)
		switch tc {
		case "hard":
			fs.files["alias"] = owner
		case "symbolic":
			fs.files["alias"] = owner
			fs.files["db.derived"] = &inode{symlink: "alias"}
		case "foreign":
			raw = []byte("foreign")
			fs.Restore("db.derived", raw)
		case "empty":
			raw = nil
			fs.Restore("db.derived", raw)
		case "future":
			raw[8] = 2
			fs.Restore("db.derived", raw)
		case "broken":
			raw[0] = 0
			raw[4096] = 0
			fs.Restore("db.derived", raw)
		case "locked":
			h, e := fs.OpenExistingOwned("db.derived")
			if e != nil {
				t.Fatal(e)
			}
			defer h.Close()
		}
		if got := derived.Open(fs, "db", f); got != nil {
			got.Close()
			t.Fatal(tc)
		}
		if tc == "symbolic" || tc == "hard" {
			if !bytes.Equal(original, fs.Image("alias")) {
				t.Fatal(tc)
			}
			delete(fs.files, "alias")
		} else if !bytes.Equal(raw, fs.Image("db.derived")) {
			t.Fatal(tc)
		}
	}
}
