package aether

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

type vectorEntry struct {
	Key   string `json:"key_hex"`
	Value string `json:"val_hex"`
}

type vectorChunk struct {
	Hash  string `json:"hash"`
	Kind  byte   `json:"kind"`
	Level byte   `json:"level"`
	Raw   string `json:"bytes_hex"`
}

type vector struct {
	Version     int           `json:"spec_version"`
	Description string        `json:"description"`
	Entries     []vectorEntry `json:"entries"`
	Root        string        `json:"expected_root_hash"`
	Count       int           `json:"expected_chunk_count"`
	Chunks      []vectorChunk `json:"expected_chunks"`
}

var makeVectors = flag.Bool("write-vectors", false, "regenerate the portable conformance fixtures")

func TestGenerateVectors(t *testing.T) {
	if !*makeVectors {
		t.Skip("explicit fixture generation")
	}
	many := make([]Entry, 1000)
	for i := range many {
		many[i] = Entry{numberKey(i), []byte(fmt.Sprintf("value-%04d", i))}
	}
	for name, rows := range map[string][]Entry{
		"empty": {}, "single_leaf": {{nil, nil}, {[]byte{0}, []byte("zero")}, {[]byte{0, 255}, []byte{0x80}}, {[]byte{255}, nil}},
		"multi_level_1000": many, "blob_reference": {{[]byte("inline"), bytes.Repeat([]byte{0x6d}, 2048)}, {[]byte("large"), bytes.Repeat([]byte{0xa6}, 2049)}},
	} {
		o := oracle{}
		root := o.tree(rows)
		v := vector{Version: 1, Description: name, Root: fmt.Sprintf("%x", root), Entries: []vectorEntry{}, Chunks: []vectorChunk{}, Count: len(o)}
		for _, e := range rows {
			v.Entries = append(v.Entries, vectorEntry{hex.EncodeToString(e.Key), hex.EncodeToString(e.Value)})
		}
		for h, p := range o {
			v.Chunks = append(v.Chunks, vectorChunk{fmt.Sprintf("%x", h), p[3], p[4], hex.EncodeToString(p)})
		}
		slices.SortFunc(v.Chunks, func(a, b vectorChunk) int { return bytes.Compare([]byte(a.Hash), []byte(b.Hash)) })
		p, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join("spec", "vectors", name+".json"), append(p, '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func fromHex(t *testing.T, s string) []byte {
	t.Helper()
	p, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestGoldenVectors(t *testing.T) {
	for _, name := range []string{"empty", "single_leaf", "multi_level_1000", "blob_reference"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("spec", "vectors", name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var v vector
			if err = json.Unmarshal(raw, &v); err != nil {
				t.Fatal(err)
			}
			if v.Version != 1 || v.Count != len(v.Chunks) || v.Description != name {
				t.Fatal("fixture header")
			}
			db := openTest(t, dst.New(1))
			h, err := db.Update("main", func(tx WriteTx) error {
				for _, e := range v.Entries {
					if err := tx.Put(fromHex(t, e.Key), fromHex(t, e.Value)); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			g := db.current.Load()
			root, err := g.root(h)
			if err != nil || fmt.Sprintf("%x", root) != v.Root {
				t.Fatal("root", root, err)
			}
			chunks := reachableData(t, g.store, root)
			if len(chunks) != v.Count {
				t.Fatal("reachable chunks", len(chunks), v.Count)
			}
			last := ""
			for _, c := range v.Chunks {
				if last >= c.Hash {
					t.Fatal("chunk order")
				}
				last = c.Hash
				hash := Hash32(fromHex(t, c.Hash))
				p := chunks[hash]
				if !bytes.Equal(p, fromHex(t, c.Raw)) || blake3.Sum256(p) != hash || p[3] != c.Kind || p[4] != c.Level {
					t.Fatalf("chunk %s", c.Hash)
				}
			}
			checkView(t, db, "main", len(v.Entries), func(i int) Entry { e := v.Entries[i]; return Entry{fromHex(t, e.Key), fromHex(t, e.Value)} })
		})
	}
}

func reachableData(t *testing.T, s *storage.Store, root Hash32) oracle {
	t.Helper()
	o := oracle{}
	var visit func(Hash32)
	visit = func(h Hash32) {
		if h == (Hash32{}) || o[h] != nil {
			return
		}
		v, err := s.Borrow(h)
		if err != nil {
			t.Fatal(err)
		}
		o[h] = v
		if v.Kind() == 1 || v.Kind() == 2 {
			for i := 0; i < v.Len(); i++ {
				if c := v.Item(i).Hash; c != (Hash32{}) {
					visit(c)
				}
			}
		}
	}
	visit(root)
	return o
}
