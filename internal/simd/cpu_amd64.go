//go:build !purego

package simd

func avx2() bool

var hasVector = avx2()
var hasInt = hasVector
var Backend = func() string {
	if hasVector {
		return "AVX2"
	}
	return "scalar"
}()

const hamUnit = 4
