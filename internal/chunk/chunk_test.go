package chunk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/record"
)

func TestLayoutsAndInvalidChunks(t *testing.T) {
	leaf := EncodeTree(0, []Item{{Key: nil, Val: nil}, {Key: []byte("k"), Hash: Hash32{1}}})
	internal := EncodeTree(1, []Item{{Key: []byte("k"), Hash: Hash32{1}, Count: 2}})
	parents := []Hash32{{1}, {2}}
	commit := EncodeCommit(Hash32{3}, -1, parents)
	blob := EncodeBlob(make([]byte, 2049))
	schema, err := EncodeSchema(record.Schema{Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []View{leaf, internal, commit, blob, schema} {
		for _, version := range []byte{0, 2} {
			bad := bytes.Clone(p)
			bad[2] = version
			if _, err := Decode(bad); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("kind %d version %d: %v", p.Kind(), version, err)
			}
		}
		v, err := Decode(p)
		if err != nil || !bytes.Equal(v, p) {
			t.Fatal(err)
		}
		for _, i := range []int{0, 2, 5, 8, 12} {
			bad := bytes.Clone(p)
			bad[i] ^= 255
			if _, err := Decode(bad); !errors.Is(err, ErrCorrupt) {
				t.Fatal(i, err)
			}
		}
		for _, n := range []int{0, 15, len(p) - 1} {
			if _, err := Decode(p[:n]); !errors.Is(err, ErrCorrupt) {
				t.Fatal(n, err)
			}
		}
	}
	if commit.Parent(1) != parents[1] || binary.LittleEndian.Uint64(commit[80:]) != ^uint64(0) {
		t.Fatal("commit fields")
	}
	for _, tc := range []struct {
		raw    View
		offset int
		value  byte
	}{
		{leaf, 16, 1}, {leaf, 18, 255}, {leaf, 20, 255}, {leaf, 30, 31}, {leaf, 31, 0x81}, {leaf, 4, 2}, {internal, 20, 1}, {internal, 24, 0}, {internal, 32, 0}, {internal, 4, 0}, {commit, 88, 1}, {commit, 120, 0}, {blob, 6, 1}, {blob, 4, 1},
	} {
		bad := bytes.Clone(tc.raw)
		bad[tc.offset] = tc.value
		if _, err := Decode(bad); !errors.Is(err, ErrCorrupt) {
			t.Fatal(tc.offset, err)
		}
	}
	for _, p := range []View{EncodeTree(0, nil), EncodeTree(0, []Item{{Key: []byte("same")}, {Key: []byte("same")}}), EncodeBlob(make([]byte, 2048)), EncodeCommit(Hash32{}, 0, []Hash32{{1}, {2}, {3}})} {
		if _, err := Decode(p); err == nil {
			t.Fatal("accepted invalid kind", p.Kind())
		}
	}
}

func TestRejectShortLegacyCommits(t *testing.T) {
	for n := 0; n <= 2; n++ {
		v := header(Commit, 0, n, 88+32*n)
		for i := range n {
			v[88+32*i] = byte(i + 1)
		}
		if _, err := Decode(v); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("legacy %d bytes: %v", len(v), err)
		}
	}
}

func searchSample(level byte) View {
	rows := make([]Item, 128)
	for i := range rows {
		rows[i] = Item{Key: []byte{byte(i)}, Count: 1, Hash: Hash32{1}}
	}
	return EncodeTree(level, rows)
}

func TestSearchAllocs(t *testing.T) {
	for _, level := range []byte{0, 1} {
		v := searchSample(level)
		if n := testing.AllocsPerRun(1000, func() {
			if v.LowerBound([]byte{64}) != 64 {
				panic("search")
			}
		}); n != 0 {
			t.Fatal(n)
		}
	}
}

func BenchmarkSearch(b *testing.B) {
	for _, name := range []string{"Leaf", "Internal"} {
		b.Run(name, func(b *testing.B) {
			level := byte(0)
			if name == "Internal" {
				level = 1
			}
			v := searchSample(level)
			key := []byte{93}
			b.ReportAllocs()
			for b.Loop() {
				if v.LowerBound(key) != 93 {
					b.Fatal("search")
				}
			}
		})
	}
}
