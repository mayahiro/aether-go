package columnar

import (
	"encoding/binary"
	"math"
	"math/bits"
)

type Exact [34]uint64

func (a *Exact) shifted(lo, hi uint64, shift int, negative bool) {
	i := shift / 64
	s := uint(shift % 64)
	words := [3]uint64{lo << s, hi << s, 0}
	if s != 0 {
		words[1] |= lo >> (64 - s)
		words[2] = hi >> (64 - s)
	}
	var carry uint64
	for j, v := range words {
		if negative {
			a[i+j], carry = bits.Sub64(a[i+j], v, carry)
		} else {
			a[i+j], carry = bits.Add64(a[i+j], v, carry)
		}
	}
	for j := i + 3; carry != 0 && j < len(a); j++ {
		if negative {
			a[j], carry = bits.Sub64(a[j], 0, carry)
		} else {
			a[j], carry = bits.Add64(a[j], 0, carry)
		}
	}
}

func (a *Exact) AddFloat(x float64) {
	u := math.Float64bits(x)
	e := int(u >> 52 & 2047)
	m := u & ((1 << 52) - 1)
	if e == 0 {
		if m == 0 {
			return
		}
	} else {
		m |= 1 << 52
		e--
	}
	a.shifted(m, 0, e, u>>63 != 0)
}
func (a *Exact) Add(b *Exact) {
	var carry uint64
	for i, v := range b {
		a[i], carry = bits.Add64(a[i], v, carry)
	}
}
func (a *Exact) negate() {
	var carry uint64 = 1
	for i := range a {
		a[i], carry = bits.Add64(^a[i], 0, carry)
	}
}
func (a Exact) Float(divisor uint64) float64 {
	negative := a[len(a)-1]>>63 != 0
	if negative {
		a.negate()
	}
	var rem uint64
	top := -1
	for i := len(a) - 1; i >= 0; i-- {
		if divisor != 1 {
			a[i], rem = bits.Div64(rem, a[i], divisor)
		}
		if top < 0 && a[i] != 0 {
			top = i*64 + bits.Len64(a[i]) - 1
		}
	}
	shift := max(0, top-52)
	word := shift / 64
	s := uint(shift % 64)
	mant := a[word] >> s
	if s != 0 && word+1 < len(a) {
		mant |= a[word+1] << (64 - s)
	}
	up := false
	if shift == 0 {
		up = rem > divisor-rem || (rem == divisor-rem && mant&1 != 0)
	} else {
		bit := shift - 1
		half := a[bit/64]&(uint64(1)<<(bit%64)) != 0
		if half {
			sticky := rem != 0 || a[bit/64]&((uint64(1)<<(bit%64))-1) != 0
			for _, v := range a[:bit/64] {
				sticky = sticky || v != 0
			}
			up = sticky || mant&1 != 0
		}
	}
	if up {
		mant++
	}
	if mant == 0 {
		return 0
	}
	x := math.Ldexp(float64(mant), shift-1074)
	if negative {
		return -x
	}
	return x
}
func (a Exact) Append(dst []byte) []byte {
	negative := a[len(a)-1]>>63 != 0
	if negative {
		a.negate()
	}
	lo, hi := 0, len(a)
	for lo < hi && a[lo] == 0 {
		lo++
	}
	for hi > lo && a[hi-1] == 0 {
		hi--
	}
	if lo == hi {
		return append(dst, 0, 0, 0, 0)
	}
	var sign byte
	if negative {
		sign = 1
	}
	dst = append(dst, byte(lo), byte(hi-lo), sign, 0)
	for _, v := range a[lo:hi] {
		dst = binary.LittleEndian.AppendUint64(dst, v)
	}
	return dst
}
func ParseExact(raw []byte) (Exact, bool) {
	var a Exact
	if len(raw) < 4 {
		return a, false
	}
	lo, n := int(raw[0]), int(raw[1])
	if len(raw) != 4+8*n || lo+n > len(a) || raw[2] > 1 || raw[3] != 0 {
		return a, false
	}
	if n == 0 {
		return a, lo == 0 && raw[2] == 0
	}
	for i := range n {
		a[lo+i] = binary.LittleEndian.Uint64(raw[4+8*i:])
	}
	if a[lo] == 0 || a[lo+n-1] == 0 || a[len(a)-1]>>63 != 0 {
		return Exact{}, false
	}
	if raw[2] != 0 {
		a.negate()
	}
	return a, true
}

type Int128 struct{ Lo, Hi uint64 }

func (a *Int128) Add(b Int128) {
	lo, c := bits.Add64(a.Lo, b.Lo, 0)
	a.Lo = lo
	a.Hi, _ = bits.Add64(a.Hi, b.Hi, c)
}
func (a Int128) Mean(n uint64) float64 {
	neg := int64(a.Hi) < 0
	if neg {
		a.Lo, a.Hi = ^a.Lo, ^a.Hi
		a.Add(Int128{Lo: 1})
	}
	var sum Exact
	sum.shifted(a.Lo, a.Hi, 1074, neg)
	return sum.Float(n)
}
