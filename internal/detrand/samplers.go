package detrand

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
)

// z99 is the 99th percentile of the standard normal distribution.
const z99 = 2.3263478740408408

// uniform returns a value in [0, 1) from the architecture-independent
// Float64 method.
func uniform(r *rand.Rand) float64 { return r.Float64() }

// Exponential returns a sample from the exponential distribution with the
// given mean.
func Exponential(r *rand.Rand, mean float64) float64 {
	// 1−U is exact for the multiples of 2⁻⁵³ that Float64 returns and lies in
	// (0, 1], so the logarithm is finite.
	return float64(-mean * Log(float64(1-uniform(r))))
}

// Normal returns a sample from the standard normal distribution, using
// Marsaglia's polar method, which needs only a logarithm and a square root.
func Normal(r *rand.Rand) float64 {
	for {
		u := float64(float64(2*uniform(r)) - 1)
		v := float64(float64(2*uniform(r)) - 1)
		s := float64(float64(u*u) + float64(v*v))
		if s == 0 || s >= 1 {
			continue
		}
		f := math.Sqrt(float64(float64(-2*Log(s)) / s))
		return float64(u * f)
	}
}

// LogNormal is a log-normal distribution given by its median and 99th
// percentile.
type LogNormal struct {
	mu, sigma float64
}

// NewLogNormal returns the log-normal distribution with the given median and
// 99th percentile. It requires 0 < median ≤ p99; p99 == median gives a
// constant.
func NewLogNormal(median, p99 float64) (LogNormal, error) {
	if !(median > 0) || !(p99 >= median) || math.IsInf(p99, 0) {
		return LogNormal{}, fmt.Errorf("detrand: log-normal needs 0 < median <= p99 < inf, got median %g, p99 %g", median, p99)
	}
	return LogNormal{mu: Log(median), sigma: float64(Log(float64(p99/median)) / z99)}, nil
}

// Sample draws one value.
func (l LogNormal) Sample(r *rand.Rand) float64 {
	if l.sigma == 0 {
		return Exp(l.mu)
	}
	return Exp(float64(l.mu + float64(l.sigma*Normal(r))))
}

// Zipf draws ranks 0..n−1 with probability proportional to (rank+1)^−s.
type Zipf struct {
	cdf []float64 // cumulative weights; cdf[n−1] is the total
}

// NewZipf returns a Zipf distribution over n ranks with exponent s ≥ 0
// (s = 0 is uniform).
func NewZipf(n int, s float64) (*Zipf, error) {
	if n < 1 || !(s >= 0) || math.IsInf(s, 0) {
		return nil, fmt.Errorf("detrand: Zipf needs n >= 1 and finite s >= 0, got n %d, s %g", n, s)
	}
	cdf := make([]float64, n)
	total := 0.0
	for k := range n {
		w := Exp(float64(-s * Log(float64(k+1))))
		total = float64(total + w)
		cdf[k] = total
	}
	return &Zipf{cdf: cdf}, nil
}

// N returns the number of ranks.
func (z *Zipf) N() int { return len(z.cdf) }

// Sample draws one rank.
func (z *Zipf) Sample(r *rand.Rand) int {
	u := float64(uniform(r) * z.cdf[len(z.cdf)-1])
	// The first rank whose cumulative weight exceeds u. Rounding in the
	// product can make u equal the total; that belongs to the last rank.
	i := sort.Search(len(z.cdf), func(i int) bool { return z.cdf[i] > u })
	return min(i, len(z.cdf)-1)
}
