//go:build !purego

package simd

const hasVector = true

var hasInt = dotProduct()
var Backend = func() string {
	if hasInt {
		return "NEON+DotProd"
	}
	return "NEON"
}()

const hamUnit = 2
