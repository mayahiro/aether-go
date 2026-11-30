package blake3

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestOfficialVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/test_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Cases []struct {
			Len  int `json:"input_len"`
			Hash string
		}
	}
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Cases) != 35 {
		t.Fatalf("official vector count: %d", len(v.Cases))
	}
	for _, c := range v.Cases {
		p := make([]byte, c.Len)
		for i := range p {
			p[i] = byte(i % 251)
		}
		sum := Sum256(p)
		if hex.EncodeToString(sum[:]) != c.Hash[:64] {
			t.Fatalf("length %d: %x", c.Len, sum)
		}
	}
}
