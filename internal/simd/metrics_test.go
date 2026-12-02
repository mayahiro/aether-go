package simd

import (
	"encoding/json"
	"fmt"
	"math"

	"math/rand/v2"
	"os"
	"strconv"
	"testing"
)

func TestMetricsFixture(t *testing.T) {
	var v struct {
		Version int
		Cases   []struct {
			A, B            []string
			Dot, L2, Cosine string
		}
		Invalid  [][]string
		Integers struct {
			A, B []int8
			Dot  int64
		}
		Hamming struct {
			A, B      string
			Dimension int
			Count     uint64
		}
	}
	b, e := os.ReadFile("../../spec/vectors/simd_metrics.json")
	if e != nil {
		t.Fatal(e)
	}
	if json.Unmarshal(b, &v) != nil || v.Version != 1 {
		t.Fatal("fixture")
	}
	values := func(bits []string) []float32 {
		var out []float32
		for _, s := range bits {
			n, e := strconv.ParseUint(s, 16, 32)
			if e != nil {
				t.Fatal(e)
			}
			out = append(out, math.Float32frombits(uint32(n)))
		}
		return out
	}
	for _, c := range v.Cases {
		a, b := values(c.A), values(c.B)
		for i, fn := range []func([]float32, []float32) (float32, error){DotF32, L2SqF32, CosineDistanceF32} {
			x, e := fn(a, b)
			want := []string{c.Dot, c.L2, c.Cosine}[i]
			if e != nil && want == "ErrInvalidVector" {
				continue
			}
			if e != nil || fmt.Sprintf("%08x", math.Float32bits(x)) != want {
				t.Fatal(i, x, want, e)
			}
		}
	}
	for _, s := range v.Invalid {
		x := values(s)
		for _, fn := range []func([]float32, []float32) (float32, error){DotF32, L2SqF32, CosineDistanceF32} {
			if _, e := fn(x, x); e != ErrInvalid {
				t.Fatal(e)
			}
			if _, e := fn(x, nil); e != ErrInvalid {
				t.Fatal(e)
			}
		}
	}
	if n, e := DotI8(v.Integers.A, v.Integers.B); e != nil || n != v.Integers.Dot {
		t.Fatal(n, e)
	}
	a, _ := strconv.ParseUint(v.Hamming.A, 16, 64)
	b64, _ := strconv.ParseUint(v.Hamming.B, 16, 64)
	if n, e := HammingU64([]uint64{a}, []uint64{b64}, v.Hamming.Dimension); e != nil || n != v.Hamming.Count {
		t.Fatal(n, e)
	}
}
func TestNativeAgreement(t *testing.T) {
	t.Log(Backend)
	rng := rand.New(rand.NewPCG(1, 9))
	for _, n := range []int{0, 1, 2, 3, 4, 7, 8, 15, 16, 31, 64, 128, 256, 384, 768, 1536} {
		a := make([]float32, n+1)[1:]
		b := make([]float32, n+1)[1:]
		for i := range a {
			a[i] = float32(rng.NormFloat64())
			b[i] = float32(rng.NormFloat64())
		}
		for _, l2 := range []bool{true, false} {
			var s [8]float64
			scalarBlocks(a, b, l2, &s)
			want := ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]))
			for i := n &^ 7; i < n; i++ {
				want += term(a[i], b[i], l2)
			}
			if v := product(a, b, l2); v != want {
				t.Fatal(n, l2, v, want)
			}
		}
		if n > 0 {
			sums := func(a, b []float32) float64 {
				var s [8]float64
				scalarBlocks(a, b, false, &s)
				v := reduce(&s)
				for i := n &^ 7; i < n; i++ {
					v += term(a[i], b[i], false)
				}
				return v
			}
			want := 1 - min(1, max(-1, sums(a, b)/(math.Sqrt(sums(a, a))*math.Sqrt(sums(b, b)))))
			if got := Score(a, b, Cosine); got != want {
				t.Fatal(n, got, want)
			}
		}
		u, w := make([]uint64, (n+63)/64), make([]uint64, (n+63)/64)
		for i := range u {
			u[i] = rng.Uint64()
			w[i] = rng.Uint64()
		}
		var want uint64
		for i := range n {
			want += ((u[i/64] ^ w[i/64]) >> (i % 64)) & 1
		}
		if got, e := HammingU64(u, w, n); e != nil || got != want {
			t.Fatal(n, got, want, e)
		}
	}
	for _, n := range []int{15, 16, 31, 131070, 131071, 131072, 262143} {
		a, b := make([]int8, n+1)[1:], make([]int8, n)
		var want int64
		for i := range a {
			a[i] = -128
			b[i] = int8(rng.Uint32())
			want += int64(a[i]) * int64(b[i])
		}
		got, e := DotI8(a, b)
		if e != nil || got != want {
			t.Fatal(n, got, want, e)
		}
	}
}
func BenchmarkMetrics(b *testing.B) {
	sizes := []int{256, 384}
	if os.Getenv("AETHER_SIMD_SWEEP") == "1" {
		sizes = []int{0, 1, 2, 3, 4, 7, 8, 15, 16, 31, 64, 128, 256, 384, 768, 1536}
	}
	for _, n := range sizes {
		a, c := make([]float32, n), make([]float32, n)
		u, v := make([]int8, n), make([]int8, n)
		x, y := make([]uint64, (n+63)/64), make([]uint64, (n+63)/64)
		for i := range a {
			a[i] = float32(1 + i%13)
			c[i] = float32(1 + i%7)
			u[i] = int8(i)
			v[i] = int8(i * 3)
		}
		for i := range x {
			x[i] = 0x9999753135798888 + uint64(i)
			y[i] = 0x5555555555555555 - uint64(i)
		}
		if n%64 != 0 {
			x[n/64] &= (1 << (n % 64)) - 1
			y[n/64] &= (1 << (n % 64)) - 1
		}
		for _, metric := range []string{Dot, L2, Cosine, "i8", "hamming"} {
			for _, native := range []bool{false, true} {
				b.Run(fmt.Sprintf("%s/%d/native=%t", metric, n, native), func(b *testing.B) {
					var answer float64
					for b.Loop() {
						switch metric {
						case "i8":
							if native {
								answer = float64(IntScore(u, v))
							} else {
								answer = float64(intScalar(u, v))
							}
						case "hamming":
							if native {
								answer = float64(hamBlock(x, y))
							} else {
								answer = float64(hamScalar(x, y))
							}
						default:
							if native {
								answer = Score(a, c, metric)
							} else {
								answer = sequential(a, c, metric)
							}
						}
					}
					if math.IsNaN(answer) && n != 0 {
						b.Fatal(answer)
					}
				})
			}
		}
	}
}

func sequential(a, b []float32, metric string) float64 {
	var d, aa, bb float64
	switch metric {
	case Dot:
		for i, x := range a {
			d += float64(float64(x) * float64(b[i]))
		}
	case L2:
		for i, x := range a {
			v := float64(x) - float64(b[i])
			d += float64(v * v)
		}
	default:
		for i, x := range a {
			u, v := float64(x), float64(b[i])
			d += float64(u * v)
			aa += float64(u * u)
			bb += float64(v * v)
		}
		d = 1 - min(1, max(-1, d/(math.Sqrt(aa)*math.Sqrt(bb))))
	}
	return d
}

func TestCheckedCosineMatchesReferenceBits(t *testing.T) {
	rng := rand.New(rand.NewPCG(23, 5))
	for _, n := range []int{256, 384} {
		a, b := make([]float32, n), make([]float32, n)
		for range 32 {
			for i := range a {
				a[i] = float32(rng.NormFloat64())
				b[i] = float32(rng.NormFloat64())
			}
			dot, aa, bb := scalarCosine(a, b)
			want := float32(1 - min(1, max(-1, dot/(math.Sqrt(aa)*math.Sqrt(bb)))))
			got, e := CosineDistanceF32(a, b)
			if e != nil || math.Float32bits(want) != math.Float32bits(got) {
				t.Fatal(n, want, got, e)
			}
		}
		for _, bad := range []float32{float32(math.Inf(-1)), float32(math.Inf(1)), float32(math.NaN())} {
			for _, i := range []int{0, n - 1} {
				a[i] = bad
				for _, other := range []float32{0, -1, 1, bad} {
					b[i] = other
					if _, e := CosineDistanceF32(a, b); e != ErrInvalid {
						t.Fatal(i, bad, other, e)
					}
				}
				a[i], b[i] = 1, 1
			}
		}
	}
}
func BenchmarkCheckedCosine(b *testing.B) {
	for _, n := range []int{256, 384} {
		x, y := make([]float32, n), make([]float32, n)
		for i := range x {
			x[i] = float32(i%13 + 1)
			y[i] = float32(i%7 + 1)
		}
		b.Run(fmt.Sprintf("%d/SeparateValidation", n), func(b *testing.B) {
			for b.Loop() {
				if _, e := checked(x, y, Cosine); e != nil {
					b.Fatal(e)
				}
			}
		})
		b.Run(fmt.Sprintf("%d/Distance", n), func(b *testing.B) {
			for b.Loop() {
				if _, e := CosineDistanceF32(x, y); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}

func BenchmarkCheckedHamming(b *testing.B) {
	for _, dimension := range []int{256, 384} {
		x, y := make([]uint64, dimension/64), make([]uint64, dimension/64)
		for i := range x {
			x[i] = 0x9999753135798888 + uint64(i)
			y[i] = 0x5555555555555555 - uint64(i)
		}
		want := hamScalar(x, y)
		b.Run(strconv.Itoa(dimension), func(b *testing.B) {
			for b.Loop() {
				got, err := HammingU64(x, y, dimension)
				if err != nil || got != want {
					b.Fatal(got, err)
				}
			}
		})
	}
}
