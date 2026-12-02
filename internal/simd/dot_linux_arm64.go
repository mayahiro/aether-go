//go:build !purego

package simd

import (
	"encoding/binary"
	"os"
)

func dotProduct() bool {
	b, e := os.ReadFile("/proc/self/auxv")
	if e != nil {
		return false
	}
	for len(b) >= 16 {
		if binary.LittleEndian.Uint64(b) == 16 {
			return binary.LittleEndian.Uint64(b[8:])&(1<<20) != 0
		}
		b = b[16:]
	}
	return false
}
