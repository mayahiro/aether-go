package graph

import (
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/index"
	"github.com/mayahiro/aether-go/internal/record"
)

type indexLeafReader struct {
	graphReader
	forbidden Hash
}

func (r indexLeafReader) Borrow(h Hash) (chunk.View, error) {
	if h == r.forbidden {
		return nil, errors.New("followed an index Blob reference")
	}
	return r.graphReader.Borrow(h)
}

func TestIndexDefinitionArrivalAndCacheIdentity(t *testing.T) {
	head, root, leaf, def, sh := Hash{1}, Hash{2}, Hash{3}, Hash{4}, Hash{5}
	schema := record.Schema{Version: 1, Tables: []record.TableSchema{{TableID: 1, Name: "T", Fields: []record.FieldSchema{{Name: "flag", Type: record.Bool}}}}}
	schemaRaw, err := chunk.EncodeSchema(schema)
	if err != nil {
		t.Fatal(err)
	}
	d := index.Definition{TableID: 1, IndexID: 1, Unique: true, Columns: []index.Column{{FieldID: 0}}}
	k := append(index.IDOf(d).Prefix(2), 1)
	mkRoot := func(dkey []byte, dh Hash) chunk.View {
		return chunk.EncodeTree(1, []chunk.Item{{Key: k, Hash: leaf, Count: 1}, {Key: dkey, Hash: dh, Count: 1}})
	}
	for _, mode := range []string{"valid", "orphan", "badBool", "entryBlob", "defBlob"} {
		t.Run(mode, func(t *testing.T) {
			entry := chunk.Item{Key: k, Val: []byte("p")}
			dk := index.IDOf(d).Prefix(3)
			if mode == "orphan" {
				dk[6] = 2
			}
			if mode == "badBool" {
				entry.Key = append(index.IDOf(d).Prefix(2), 2)
			}
			if mode == "entryBlob" {
				entry.Hash = Hash{99}
			}
			definition := chunk.Item{Key: dk, Val: index.DefinitionValue(d)}
			if mode == "defBlob" {
				definition.Hash = Hash{99}
			}
			r := graphReader{sh: schemaRaw, head: chunk.EncodeCommitRoots(Hash{}, root, sh, 0, nil), leaf: chunk.EncodeTree(0, []chunk.Item{entry}), def: chunk.EncodeTree(0, []chunk.Item{definition}), Hash{99}: chunk.EncodeBlob(make([]byte, 3000))}
			r[root] = chunk.EncodeTree(1, []chunk.Item{{Key: entry.Key, Hash: leaf, Count: 1}, {Key: dk, Hash: def, Count: 1}})
			if mode == "entryBlob" || mode == "defBlob" {
				if err := index.Verify(t.Context(), indexLeafReader{r, Hash{99}}, root, &schema); !errors.Is(err, chunk.ErrCorrupt) {
					t.Fatal("index verification", err)
				}
			}
			c := NewCache()
			m := boundaries{{Owner: root, Role: chunk.ChildRole, Slot: 1}: def}
			e := c.Verify(r, head, m.Skip)
			if mode == "entryBlob" {
				if !errors.Is(e, chunk.ErrCorrupt) {
					t.Fatal(e)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			tr := NewTracker()
			if err := tr.AddRoots(t.Context(), r, m, []Hash{head}); err != nil {
				t.Fatal(err)
			}
			clear(m)
			for _, err := range []error{tr.VerifyAdded(t.Context(), r, m, def, r[def]), c.Verify(r, head, nil)} {
				if (err == nil) != (mode == "valid") || err != nil && !errors.Is(err, chunk.ErrCorrupt) {
					t.Fatal(mode, err)
				}
			}
			if mode == "valid" {
				h2, r2, d2 := Hash{10}, Hash{11}, Hash{12}
				other := index.IDOf(d).Prefix(3)
				other[6] = 2
				r[h2] = chunk.EncodeCommitRoots(Hash{}, r2, sh, 1, []Hash{head})
				r[r2] = mkRoot(other, d2)
				r[d2] = chunk.EncodeTree(0, []chunk.Item{{Key: other, Val: index.DefinitionValue(d)}})
				if err := c.Verify(r, h2, nil); !errors.Is(err, chunk.ErrCorrupt) {
					t.Fatal("shared leaf cached across index definitions", err)
				}
			}
		})
	}
}
