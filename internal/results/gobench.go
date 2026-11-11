package results

import (
	"bufio"
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

// GoBenchFormat marks a microbenchmark run whose bench.txt is the output of
// `go test -bench -benchmem` (one or more packages, any number of
// repetitions) and whose summary.json lists every result line of it, in
// order, as GoBench values.
const GoBenchFormat = "go test -bench"

// GoBench is one result line of go test -bench -benchmem output.
type GoBench struct {
	Package     string             `json:"package"` // from the last "pkg:" line before it
	Name        string             `json:"name"`    // without the Benchmark prefix and the -procs suffix
	Procs       int                `json:"procs"`
	N           int64              `json:"n"`
	NsPerOp     float64            `json:"ns_per_op"`
	BytesPerOp  int64              `json:"bytes_per_op"`
	AllocsPerOp int64              `json:"allocs_per_op"`
	Metrics     map[string]float64 `json:"metrics"` // units reported with b.ReportMetric, such as ns/mutation
}

// ParseGoBench reads go test -bench -benchmem output and returns its result
// lines in order and the value of every "cpu:" line. Lines it does not know
// (a failing test, a panic, stray output) are an error rather than skipped,
// so a run whose benchmarks did not all finish cannot pass for one that did.
func ParseGoBench(data []byte) ([]GoBench, []string, error) {
	var out []GoBench
	var cpus []string
	pkg := ""
	s := bufio.NewScanner(bytes.NewReader(data))
	n := 0
	for s.Scan() {
		n++
		line := s.Text()
		switch {
		case line == "" || line == "PASS" || strings.HasPrefix(line, "ok ") ||
			strings.HasPrefix(line, "goos: ") || strings.HasPrefix(line, "goarch: "):
		case strings.HasPrefix(line, "pkg: "):
			pkg = strings.TrimPrefix(line, "pkg: ")
		case strings.HasPrefix(line, "cpu: "):
			cpus = append(cpus, strings.TrimPrefix(line, "cpu: "))
		case strings.HasPrefix(line, "Benchmark"):
			b, err := parseGoBenchLine(line)
			if err != nil {
				return nil, nil, fmt.Errorf("line %d: %w", n, err)
			}
			if pkg == "" {
				return nil, nil, fmt.Errorf("line %d: result before any pkg: line", n)
			}
			b.Package = pkg
			out = append(out, b)
		default:
			return nil, nil, fmt.Errorf("line %d: not go test -bench output: %q", n, line)
		}
	}
	if err := s.Err(); err != nil {
		return nil, nil, err
	}
	return out, cpus, nil
}

func parseGoBenchLine(line string) (GoBench, error) {
	f := strings.Fields(line)
	if len(f) < 4 || len(f)%2 != 0 {
		return GoBench{}, fmt.Errorf("malformed result %q", line)
	}
	b := GoBench{Name: strings.TrimPrefix(f[0], "Benchmark"), Procs: 1, Metrics: map[string]float64{}}
	if i := strings.LastIndexByte(b.Name, '-'); i >= 0 {
		if p, err := strconv.Atoi(b.Name[i+1:]); err == nil {
			b.Name, b.Procs = b.Name[:i], p
		}
	}
	var err error
	if b.N, err = strconv.ParseInt(f[1], 10, 64); err != nil {
		return GoBench{}, fmt.Errorf("iterations in %q: %w", line, err)
	}
	seen := map[string]bool{}
	for i := 2; i < len(f); i += 2 {
		v, err := strconv.ParseFloat(f[i], 64)
		if err != nil {
			return GoBench{}, fmt.Errorf("value %q in %q: %w", f[i], line, err)
		}
		unit := f[i+1]
		seen[unit] = true
		switch unit {
		case "ns/op":
			b.NsPerOp = v
		case "B/op":
			b.BytesPerOp = int64(v)
		case "allocs/op":
			b.AllocsPerOp = int64(v)
		default:
			b.Metrics[unit] = v
		}
	}
	for _, unit := range []string{"ns/op", "B/op", "allocs/op"} {
		if !seen[unit] {
			return GoBench{}, fmt.Errorf("no %s in %q (run with -benchmem)", unit, line)
		}
	}
	return b, nil
}
