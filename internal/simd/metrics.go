package simd

import (
	"errors"
	"math"
	"math/bits"
)

var ErrInvalid = errors.New("aether: invalid vector")

const (
	Dot    = "dot"
	L2     = "l2"
	Cosine = "cosine"
)

func Valid(v []float32) bool {
	for _, x := range v {
		if math.Float32bits(x)&0x7f800000 == 0x7f800000 {
			return false
		}
	}
	return true
}
func term(a, b float32, squared bool) float64 {
	x, y := float64(a), float64(b)
	if squared {
		x -= y
		y = x
	}
	return float64(x * y)
}
func scalarBlocks(a, b []float32, squared bool, acc *[8]float64) {
	for i := 0; i+8 <= len(a); i += 8 {
		for j := range acc {
			acc[j] += term(a[i+j], b[i+j], squared)
		}
	}
}
func product(a, b []float32, squared bool) float64 {
	var s [8]float64
	n := len(a) &^ 7
	if n != 0 {
		blocks(a[:n], b[:n], squared, &s)
	}
	v := reduce(&s)
	for i := n; i < len(a); i++ {
		v += term(a[i], b[i], squared)
	}
	return v
}
func Score(a, b []float32, metric string) float64 {
	if metric == L2 {
		return product(a, b, true)
	}
	if metric != Cosine {
		return product(a, b, false)
	}
	n := len(a) &^ 7
	var d, aa, bb float64
	if n != 0 {
		d, aa, bb = cosineProducts(a[:n], b[:n])
	}
	for i := n; i < len(a); i++ {
		x, y := float64(a[i]), float64(b[i])
		d += float64(x * y)
		aa += float64(x * x)
		bb += float64(y * y)
	}
	return 1 - min(1, max(-1, d/(math.Sqrt(aa)*math.Sqrt(bb))))
}
func checked(a, b []float32, metric string) (float32, error) {
	if len(a) != len(b) || !Valid(a) || !Valid(b) {
		return 0, ErrInvalid
	}
	x := Score(a, b, metric)
	if math.IsNaN(x) {
		return 0, ErrInvalid
	}
	return float32(x), nil
}
func DotF32(a, b []float32) (float32, error)  { return checked(a, b, Dot) }
func L2SqF32(a, b []float32) (float32, error) { return checked(a, b, L2) }
func CosineDistanceF32(a, b []float32) (float32, error) {
	if len(a) != len(b) {
		return 0, ErrInvalid
	}
	distance := Score(a, b, Cosine)
	if math.IsNaN(distance) {
		return 0, ErrInvalid
	}
	return float32(distance), nil
}
func intScalar(a, b []int8) int32 {
	var v int32
	for i, x := range a {
		v += int32(x) * int32(b[i])
	}
	return v
}
func IntScore(a, b []int8) int64 {
	var sum int64
	for len(a) > 0 {
		n := min(131071, len(a))
		sum += int64(intBlock(a[:n], b[:n]))
		a = a[n:]
		b = b[n:]
	}
	return sum
}
func DotI8(a, b []int8) (int64, error) {
	if len(a) != len(b) {
		return 0, ErrInvalid
	}
	return IntScore(a, b), nil
}
func hamScalar(a, b []uint64) uint64 {
	var n uint64
	for i, x := range a {
		n += scalarPopcount(x ^ b[i])
	}
	return n
}
func HammingU64(a, b []uint64, dim int) (uint64, error) {
	if dim < 0 || len(a) != len(b) || len(a) != dim/64+min(1, dim%64) {
		return 0, ErrInvalid
	}
	n := dim / 64
	sum := hamBlock(a[:n], b[:n])
	if dim%64 != 0 {
		sum += uint64(bits.OnesCount64((a[n] ^ b[n]) & ((uint64(1) << (dim % 64)) - 1)))
	}
	return sum, nil
}

func reduce(s *[8]float64) float64 {
	return ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]))
}
func scalarCosine(a, b []float32) (float64, float64, float64) {
	var acc [3][8]float64
	scalarBlocks(a, b, false, &acc[0])
	scalarBlocks(a, a, false, &acc[1])
	scalarBlocks(b, b, false, &acc[2])
	return reduce(&acc[0]), reduce(&acc[1]), reduce(&acc[2])
}
func scalarPopcount(x uint64) uint64 {
	x -= x >> 1 & 0x5555555555555555
	x = (x & 0x3333333333333333) + (x >> 2 & 0x3333333333333333)
	x = (x + x>>4) & 0x0f0f0f0f0f0f0f0f
	return x * 0x0101010101010101 >> 56
}
