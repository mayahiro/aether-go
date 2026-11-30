// Package blake3 implements the unkeyed 256-bit BLAKE3 hash.
package blake3

import (
	"encoding/binary"
	"math/bits"
)

var iv = [8]uint32{0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19}
var schedule = func() (s [7][16]uint8) {
	permutation := [16]uint8{2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8}
	for i := range s[0] {
		s[0][i] = uint8(i)
	}
	for r := 1; r < len(s); r++ {
		for i, p := range permutation {
			s[r][i] = s[r-1][p]
		}
	}
	return
}()

type output struct {
	cv          [8]uint32
	block       [16]uint32
	counter     uint64
	size, flags uint32
}

func mix(a, b, c, d, x, y uint32) (uint32, uint32, uint32, uint32) {
	a += b + x
	d = bits.RotateLeft32(d^a, -16)
	c += d
	b = bits.RotateLeft32(b^c, -12)
	a += b + y
	d = bits.RotateLeft32(d^a, -8)
	c += d
	b = bits.RotateLeft32(b^c, -7)
	return a, b, c, d
}

func (o *output) compress() [8]uint32 {
	v := [16]uint32{0, 0, 0, 0, 0, 0, 0, 0, iv[0], iv[1], iv[2], iv[3], uint32(o.counter), uint32(o.counter >> 32), o.size, o.flags}
	copy(v[:8], o.cv[:])
	m := &o.block
	for _, s := range schedule {
		v[0], v[4], v[8], v[12] = mix(v[0], v[4], v[8], v[12], m[s[0]], m[s[1]])
		v[1], v[5], v[9], v[13] = mix(v[1], v[5], v[9], v[13], m[s[2]], m[s[3]])
		v[2], v[6], v[10], v[14] = mix(v[2], v[6], v[10], v[14], m[s[4]], m[s[5]])
		v[3], v[7], v[11], v[15] = mix(v[3], v[7], v[11], v[15], m[s[6]], m[s[7]])
		v[0], v[5], v[10], v[15] = mix(v[0], v[5], v[10], v[15], m[s[8]], m[s[9]])
		v[1], v[6], v[11], v[12] = mix(v[1], v[6], v[11], v[12], m[s[10]], m[s[11]])
		v[2], v[7], v[8], v[13] = mix(v[2], v[7], v[8], v[13], m[s[12]], m[s[13]])
		v[3], v[4], v[9], v[14] = mix(v[3], v[4], v[9], v[14], m[s[14]], m[s[15]])
	}
	var out [8]uint32
	for i := range out {
		out[i] = v[i] ^ v[i+8]
	}
	return out
}

func subtree(data []byte, counter uint64) output {
	if len(data) > 1024 {
		leftChunks := 1 << (bits.Len(uint((len(data)-1)/1024)) - 1)
		cut := leftChunks * 1024
		left, right := subtree(data[:cut], counter), subtree(data[cut:], counter+uint64(cut/1024))
		a, b := left.compress(), right.compress()
		o := output{cv: iv, size: 64, flags: 4}
		copy(o.block[:8], a[:])
		copy(o.block[8:], b[:])
		return o
	}
	o := output{cv: iv, counter: counter, flags: 1}
	for len(data) > 64 {
		for i := range o.block {
			o.block[i] = binary.LittleEndian.Uint32(data[4*i:])
		}
		o.size = 64
		o.cv = o.compress()
		o.flags = 0
		data = data[64:]
	}
	var last [64]byte
	copy(last[:], data)
	for i := range o.block {
		o.block[i] = binary.LittleEndian.Uint32(last[4*i:])
	}
	o.size = uint32(len(data))
	o.flags |= 2
	return o
}

// Sum256 returns the first 32 bytes of the unkeyed BLAKE3 output.
func Sum256(data []byte) (digest [32]byte) {
	o := subtree(data, 0)
	o.flags |= 8
	for i, w := range o.compress() {
		binary.LittleEndian.PutUint32(digest[4*i:], w)
	}
	return
}
