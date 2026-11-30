package prolly

import (
	"bytes"
	"errors"
	"testing"

	"github.com/mayahiro/aether-go/internal/chunk"
)

func TestForcedHashBoundaries(t *testing.T) {
	for _, n := range []int{2040, 2048} {
		key := bytes.Repeat([]byte{0xff}, n)
		e := chunk.Item{Key: key, Val: make([]byte, 2048)}
		if !boundary(0, key, e.Size(0)) {
			t.Fatal(e.Size(0))
		}
	}
}

func TestLevelOverflow(t *testing.T) {
	_, err := buildRoot(nil, 256, make([]chunk.Item, 2))
	if !errors.Is(err, ErrMaxTreeDepth) {
		t.Fatal(err)
	}
}
