package ctl

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestInspectChunkIndex(t *testing.T) {
	path, _ := seed(t)
	db, err := a.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	previous, err := db.Head("main")
	if err != nil {
		t.Fatal(err)
	}
	head, err := db.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("new"), nil) })
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	commandEnvelope(t, 0, path, "index", "build")
	original, index := image(t, path), image(t, path+".cidx")
	for _, kind := range []string{"absent", "valid", "stale", "table", "anchor", "management", "management-location", "header", "unknown", "symlink", "directory", "hardlink", "body", "body-no-index"} {
		t.Run(kind, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "db")
			idx := p + ".cidx"
			body, raw := bytes.Clone(original), bytes.Clone(index)
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			hasHeader := true
			switch kind {
			case "absent", "body-no-index":
				hasHeader = false
				raw = nil
			case "header":
				raw[288] ^= 1
				hasHeader = false
			case "unknown":
				raw = []byte("unknown index")
				hasHeader = false
			case "table":
				raw[len(raw)-1] ^= 1
			case "anchor":
				raw[200] ^= 1
			case "management", "management-location":
				le := binary.LittleEndian
				if le.Uint32(raw[12:]) != 0 {
					t.Fatal("expected a single directory bucket")
				}
				entry := func(h a.Hash32) int {
					t.Helper()
					for i := 328; i < len(raw); i += 44 {
						if a.Hash32(raw[i:i+32]) == h {
							return i
						}
					}
					t.Fatal("missing fixture entry", h)
					return 0
				}
				i := entry(head)
				if kind == "management" {
					raw = slices.Delete(raw, i, i+44)
					n := le.Uint64(raw[104:]) - 1
					le.PutUint64(raw[104:], n)
					le.PutUint32(raw[324:], uint32(n))
				} else {
					j := entry(previous)
					copy(raw[i+32:i+44], raw[j+32:j+44])
				}
				table := blake3.Sum256(raw[320:])
				copy(raw[120:], table[:])
			case "symlink", "hardlink", "directory":
				hasHeader = false
				raw = nil
			}
			if kind == "anchor" || kind == "management" || kind == "management-location" {
				header := blake3.Sum256(raw[:288])
				copy(raw[288:], header[:])
			}
			if kind == "body" || kind == "body-no-index" {
				body[storage.DataStart] ^= 1
			}
			check(os.WriteFile(p, body, 0600))
			if raw != nil {
				check(os.WriteFile(idx, raw, 0600))
			}
			switch kind {
			case "stale":
				writer, err := a.Open(p, nil)
				check(err)
				_, err = writer.Update("main", func(tx a.WriteTx) error { return tx.Put([]byte("stale"), nil) })
				check(err)
				check(writer.Close())
				body = image(t, p)
			case "symlink":
				check(os.Symlink(path+".cidx", idx))
			case "hardlink":
				check(os.Link(p, idx))
			case "directory":
				check(os.Mkdir(idx, 0700))
			case "body", "body-no-index":
				env := commandEnvelope(t, 1, p, "inspect")
				if env["error"].(obj)["kind"] != "corrupt" {
					t.Fatal(env)
				}
				return
			}
			before, statErr := os.Lstat(idx)
			result := commandEnvelope(t, 0, p, "inspect")["result"].(obj)
			status := result["chunk_index"].(obj)
			want := obj{"available": kind != "absent", "matches": kind == "valid"}
			if hasHeader {
				want["entries"] = float64(binary.LittleEndian.Uint64(raw[104:]))
				want["generation"] = float64(binary.LittleEndian.Uint64(raw[16:]))
				want["bytes"] = float64(len(raw))
			}
			if !maps.Equal(want, status) || !bytes.Equal(body, image(t, p)) {
				t.Fatal(status, want)
			}
			lazy, err := storage.ObserveIndexed(t.Context(), p, storage.RecoveryOptions{IndexFS: storage.OSFS{}, Lazy: true})
			check(err)
			if lazy.IndexedGeneration() != status["matches"] {
				t.Fatal("lazy open disagrees", status)
			}
			lazy.Close()
			after, err := os.Lstat(idx)
			if before == nil {
				if !errors.Is(statErr, os.ErrNotExist) || !errors.Is(err, os.ErrNotExist) {
					t.Fatal(statErr, err)
				}
			} else if err != nil || !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) || (raw != nil && !bytes.Equal(raw, image(t, idx))) {
				t.Fatal("inspect changed index", err)
			}
		})
	}
}

func TestInspectEmptyChunkIndex(t *testing.T) {
	p := filepath.Join(t.TempDir(), "empty")
	db, err := a.Open(p, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.WriteChunkIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	result := commandEnvelope(t, 0, p, "inspect")["result"].(obj)
	want := obj{"available": true, "matches": true, "entries": float64(0), "bytes": float64(storage.ChunkIndexSize(0)), "generation": result["generation"]}
	if !maps.Equal(result["chunk_index"].(obj), want) {
		t.Fatal(result)
	}
	o, err := storage.Observe(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = storage.InspectChunkIndex(ctx, o.File, o.Store); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
