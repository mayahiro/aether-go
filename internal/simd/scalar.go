//go:build purego || (!arm64 && !amd64)

package simd

func blocks(a, b []float32, squared bool, s *[8]float64) { scalarBlocks(a, b, squared, s) }
func intBlock(a, b []int8) int32                         { return intScalar(a, b) }
func hamBlock(a, b []uint64) uint64                      { return hamScalar(a, b) }

const Backend = "scalar"

func cosineProducts(a, b []float32) (float64, float64, float64) { return scalarCosine(a, b) }
