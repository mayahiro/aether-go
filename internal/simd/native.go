//go:build !purego && (arm64 || amd64)

package simd

import (
	"math/bits"
	"runtime"
)

//go:noescape
func dotBlocks(a, b *float32, n int, s *[8]float64)

//go:noescape
func l2Blocks(a, b *float32, n int, s *[8]float64)

//go:noescape
func dotInt(a, b *int8, n int) int32

//go:noescape
func hamWords(a, b *uint64, n int) uint64

func blocks(a, b []float32, squared bool, s *[8]float64) {
	if !hasVector {
		scalarBlocks(a, b, squared, s)
		return
	}
	if squared {
		l2Blocks(&a[0], &b[0], len(a), s)
	} else {
		dotBlocks(&a[0], &b[0], len(a), s)
	}
}
func intBlock(a, b []int8) int32 {
	n := len(a) &^ 15
	var sum int32
	if hasInt && n != 0 {
		sum = dotInt(&a[0], &b[0], n)
	} else {
		n = 0
	}
	return sum + intScalar(a[n:], b[n:])
}
func populationOfThree(x, y, z uint64) int {
	parity := x ^ y
	carry := (x & y) | (parity & z)
	return bits.OnesCount64(parity^z) + 2*bits.OnesCount64(carry)
}
func hamBlock(a, b []uint64) uint64 {
	if runtime.GOARCH == "arm64" && len(a) == len(b) {
		switch len(a) {
		case 4:
			return uint64(bits.OnesCount64(a[0]^b[0]) + bits.OnesCount64(a[1]^b[1]) + bits.OnesCount64(a[2]^b[2]) + bits.OnesCount64(a[3]^b[3]))
		case 6:
			return uint64(populationOfThree(a[0]^b[0], a[1]^b[1], a[2]^b[2]) + populationOfThree(a[3]^b[3], a[4]^b[4], a[5]^b[5]))
		}
	}
	n := len(a) &^ (hamUnit - 1)
	var sum uint64
	if hasVector && n > 0 {
		sum = hamWords(&a[0], &b[0], n)
		if n == len(a) {
			return sum
		}
	} else {
		n = 0
	}
	return sum + hamScalar(a[n:], b[n:])
}

//go:noescape
func cosBlocks(a, b *float32, n int) (dot, aa, bb float64)
func cosineProducts(a, b []float32) (float64, float64, float64) {
	if !hasVector {
		return scalarCosine(a, b)
	}
	return cosBlocks(&a[0], &b[0], len(a))
}
