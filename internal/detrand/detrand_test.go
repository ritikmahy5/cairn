package detrand

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
)

func ulpDiff(a, b float64) uint64 {
	ia, ib := int64(math.Float64bits(a)), int64(math.Float64bits(b))
	if ia > ib {
		return uint64(ia - ib)
	}
	return uint64(ib - ia)
}

func TestExpMatchesStandardLibrary(t *testing.T) {
	var worst uint64
	for i := -7000; i <= 7000; i++ {
		x := float64(i)/10 + 0.0123456789
		got, want := Exp(x), math.Exp(x)
		if want == 0 || math.IsInf(want, 0) {
			if got != want {
				t.Fatalf("Exp(%g) = %g, want %g", x, got, want)
			}
			continue
		}
		worst = max(worst, ulpDiff(got, want))
	}
	if worst > 4 {
		t.Fatalf("Exp differs from math.Exp by up to %d ulp", worst)
	}
	for _, tc := range []struct{ x, want float64 }{
		{0, 1}, {math.Inf(1), math.Inf(1)}, {math.Inf(-1), 0}, {800, math.Inf(1)}, {-800, 0},
	} {
		if got := Exp(tc.x); got != tc.want {
			t.Errorf("Exp(%g) = %g, want %g", tc.x, got, tc.want)
		}
	}
	if !math.IsNaN(Exp(math.NaN())) {
		t.Error("Exp(NaN) is not NaN")
	}
}

func TestLogMatchesStandardLibrary(t *testing.T) {
	var worst uint64
	for i := 1; i <= 20000; i++ {
		for _, x := range []float64{float64(i) * 1e-5, float64(i) * 0.37, float64(i) * 1e12, 1 / float64(i*i)} {
			worst = max(worst, ulpDiff(Log(x), math.Log(x)))
		}
	}
	if worst > 4 {
		t.Fatalf("Log differs from math.Log by up to %d ulp", worst)
	}
	if Log(1) != 0 || !math.IsInf(Log(0), -1) || !math.IsInf(Log(math.Inf(1)), 1) || !math.IsNaN(Log(-1)) {
		t.Error("Log special cases wrong")
	}
	// The smallest subnormal is 2^-1074. Compare with the exact value, not
	// math.Log: on amd64, math.Log returns ln of the smallest normal number
	// (-709.09) for it.
	if got, want := Log(5e-324), -1074*math.Ln2; math.Abs(got-want) > 1e-12 {
		t.Errorf("Log(smallest subnormal) = %g, want %g", got, want)
	}
}

func TestSamplersHaveTheRightShape(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	const n = 200_000

	var sum float64
	for range n {
		sum += Exponential(r, 3)
	}
	if mean := sum / n; math.Abs(mean-3) > 0.05 {
		t.Errorf("exponential mean %g, want 3", mean)
	}

	var s1, s2 float64
	for range n {
		z := Normal(r)
		s1 += z
		s2 += z * z
	}
	if mean, variance := s1/n, s2/n-(s1/n)*(s1/n); math.Abs(mean) > 0.01 || math.Abs(variance-1) > 0.02 {
		t.Errorf("normal mean %g variance %g, want 0 and 1", mean, variance)
	}

	ln, err := NewLogNormal(200, 2000)
	if err != nil {
		t.Fatal(err)
	}
	xs := make([]float64, n)
	for i := range xs {
		xs[i] = ln.Sample(r)
	}
	slices.Sort(xs)
	if med, p99 := xs[n/2], xs[n*99/100]; math.Abs(med/200-1) > 0.02 || math.Abs(p99/2000-1) > 0.05 {
		t.Errorf("log-normal median %g p99 %g, want 200 and 2000", med, p99)
	}
	constant, _ := NewLogNormal(50, 50)
	if v := constant.Sample(r); math.Abs(v-50) > 1e-9 {
		t.Errorf("log-normal with p99 == median gave %g, want 50", v)
	}

	z, err := NewZipf(4, 1)
	if err != nil {
		t.Fatal(err)
	}
	counts := make([]float64, 4)
	for range n {
		counts[z.Sample(r)]++
	}
	// P(k) ∝ 1/(k+1): 12/25, 6/25, 4/25, 3/25.
	for k, want := range []float64{12.0 / 25, 6.0 / 25, 4.0 / 25, 3.0 / 25} {
		if got := counts[k] / n; math.Abs(got-want) > 0.01 {
			t.Errorf("Zipf rank %d frequency %g, want %g", k, got, want)
		}
	}
}

func TestConstructorsRejectBadParameters(t *testing.T) {
	for _, c := range [][2]float64{{0, 1}, {-1, 1}, {2, 1}, {1, math.Inf(1)}, {math.NaN(), 1}} {
		if _, err := NewLogNormal(c[0], c[1]); err == nil {
			t.Errorf("NewLogNormal(%g, %g) accepted", c[0], c[1])
		}
	}
	if _, err := NewZipf(0, 1); err == nil {
		t.Error("NewZipf(0, 1) accepted")
	}
	if _, err := NewZipf(3, -1); err == nil {
		t.Error("NewZipf(3, -1) accepted")
	}
}

// The point of this package: samples are the same bits on every
// architecture. CI runs on amd64 and development on arm64, so both check the
// same pinned hashes.
func TestSamplesArePinnedAcrossArchitectures(t *testing.T) {
	ln, _ := NewLogNormal(200, 2000)
	zipf, _ := NewZipf(1000, 1.1)
	// Recorded with go1.27.3; identical on darwin/arm64 and darwin/amd64.
	for _, pin := range []struct {
		name string
		draw func(r *rand.Rand) float64
		want string
	}{
		{"Exponential", func(r *rand.Rand) float64 { return Exponential(r, 1.5) }, "d7af284cb306d87199eb3471c7315da0"},
		{"Normal", Normal, "4c25d5d11f3d9b22d11cb9162804f58d"},
		{"LogNormal", ln.Sample, "c204ced5d2aaea3babe13a59ee510e1a"},
		{"Zipf", func(r *rand.Rand) float64 { return float64(zipf.Sample(r)) }, "9f5de374ee7c7902df62568ce7acb5a0"},
	} {
		r := rand.New(rand.NewPCG(1, 2))
		h := sha256.New()
		var b [8]byte
		for range 100_000 {
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(pin.draw(r)))
			h.Write(b[:])
		}
		if got := hex.EncodeToString(h.Sum(nil)[:16]); got != pin.want {
			t.Errorf("%s: hash of 10^5 samples is %s, want %s (%s/%s)", pin.name, got, pin.want, runtime.GOOS, runtime.GOARCH)
		}
	}
}
