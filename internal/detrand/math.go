// Package detrand draws random variates whose values are bit-for-bit
// identical on every architecture.
//
// The standard library's math.Exp and math.Log use architecture-specific
// assembly, and the compiler may fuse a multiply and an add into one
// instruction on arm64 but not on amd64. Either makes a seeded simulation
// produce different numbers on a laptop and on a CI or cluster machine.
// This package therefore implements exp and log from operations that IEEE
// 754 rounds identically everywhere (+, −, ×, ÷, square root and exact
// scaling by powers of two), wraps every intermediate product in an explicit
// float64 conversion, which the Go specification says prevents fusion, and
// draws only from the architecture-independent methods of math/rand/v2.
package detrand

import "math"

// Split of ln 2 into a high part with trailing zero bits and a low
// correction, so that k·ln2Hi is exact for the k used in range reduction.
// Values from fdlibm.
const (
	ln2Hi  = 6.93147180369123816490e-01
	ln2Lo  = 1.90821492927058770002e-10
	ln2    = 0.693147180559945309417232121458176568
	sqrt2  = 1.41421356237309504880168872420969808
	expMax = 7.09782712893383973096e+02  // largest x with finite e^x
	expMin = -7.45133219101941108420e+02 // below this e^x rounds to 0
)

// Exp returns e^x. It agrees with math.Exp to within a few units in the last
// place and returns exactly the same bits on every architecture.
func Exp(x float64) float64 {
	switch {
	case math.IsNaN(x) || math.IsInf(x, 1):
		return x
	case math.IsInf(x, -1):
		return 0
	case x > expMax:
		return math.Inf(1)
	case x < expMin:
		return 0
	}
	// x = k·ln2 + r with |r| ≤ ln2/2.
	k := math.Round(x / ln2)
	hi := float64(x - float64(k*ln2Hi))
	r := float64(hi - float64(k*ln2Lo))
	// e^r by Horner's rule on its Taylor series; 14 terms leave an error far
	// below one unit in the last place for |r| ≤ 0.35.
	p := 1.0
	for i := 14; i >= 1; i-- {
		p = float64(1 + float64(float64(r*p)/float64(i)))
	}
	return math.Ldexp(p, int(k))
}

// Log returns the natural logarithm of x. It agrees with math.Log to within
// a few units in the last place and returns exactly the same bits on every
// architecture.
func Log(x float64) float64 {
	switch {
	case math.IsNaN(x) || x < 0:
		return math.NaN()
	case x == 0:
		return math.Inf(-1)
	case math.IsInf(x, 1):
		return x
	}
	// x = m·2^e with m in [1/√2, √2).
	frac, e := math.Frexp(x) // frac in [0.5, 1)
	m := float64(frac * 2)
	e--
	if m > sqrt2 {
		m = float64(m / 2)
		e++
	}
	// ln m = 2·atanh(t) = 2(t + t³/3 + t⁵/5 + …) with t = (m−1)/(m+1), |t| < 0.18.
	t := float64(float64(m-1) / float64(m+1))
	t2 := float64(t * t)
	s := 0.0
	for i := 25; i >= 1; i -= 2 {
		s = float64(float64(1/float64(i)) + float64(t2*s))
	}
	lnm := float64(float64(2*t) * s)
	fe := float64(e)
	return float64(float64(fe*ln2Hi) + float64(float64(fe*ln2Lo)+lnm))
}
