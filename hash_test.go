package aether_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	a "github.com/mayahiro/aether-go"
)

func TestHash32Text(t *testing.T) {
	for _, digits := range []string{strings.Repeat("0", 64), strings.Repeat("09abcdef", 8)} {
		for _, input := range []string{digits, strings.ToUpper(digits)} {
			h, err := a.ParseHash32(input)
			if err != nil || h.String() != digits || fmt.Sprint(h) != digits ||
				fmt.Sprintf("%x", h) != digits || fmt.Sprintf("%X", h) != strings.ToUpper(digits) ||
				fmt.Sprintf("%#.3x", h) != fmt.Sprintf("%#.3x", h[:]) {
				t.Fatal(input, h, err)
			}
			raw, err := json.Marshal(h)
			if err != nil {
				t.Fatal(err)
			}
			array, err := json.Marshal([32]byte(h))
			if err != nil || string(array) != string(raw) {
				t.Fatal(string(raw), err)
			}
		}
	}
	zero := strings.Repeat("0", 64)
	for _, input := range []string{"", zero[1:], zero + "0", zero[1:] + "z", "0x" + zero, "0x" + zero[2:], " " + zero, zero + " ", zero[1:] + " ", zero[2:] + "é"} {
		h, err := a.ParseHash32(input)
		if h != (a.Hash32{}) || !errors.Is(err, a.ErrInvalidHash) {
			t.Fatal(input, h, err)
		}
	}
}
