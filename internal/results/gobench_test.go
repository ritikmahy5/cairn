package results

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const goBenchOutput = `goos: linux
goarch: amd64
pkg: example.com/a
cpu: Some CPU @ 2.00GHz
BenchmarkPut-8              	  1000	      1500 ns/op	      12.5 ns/item	     64 B/op	       2 allocs/op
BenchmarkGet/size=16-8      	  2000	       700.5 ns/op	      16 B/op	       1 allocs/op
PASS
goos: linux
goarch: amd64
pkg: example.com/b
cpu: Some CPU @ 2.00GHz
BenchmarkOne	   300	    400000 ns/op	   24788 B/op	       4 allocs/op
PASS
`

func TestParseGoBench(t *testing.T) {
	got, cpus, err := ParseGoBench([]byte(goBenchOutput))
	if err != nil {
		t.Fatal(err)
	}
	want := []GoBench{
		{Package: "example.com/a", Name: "Put", Procs: 8, N: 1000, NsPerOp: 1500, BytesPerOp: 64, AllocsPerOp: 2,
			Metrics: map[string]float64{"ns/item": 12.5}},
		{Package: "example.com/a", Name: "Get/size=16", Procs: 8, N: 2000, NsPerOp: 700.5, BytesPerOp: 16, AllocsPerOp: 1,
			Metrics: map[string]float64{}},
		{Package: "example.com/b", Name: "One", Procs: 1, N: 300, NsPerOp: 400000, BytesPerOp: 24788, AllocsPerOp: 4,
			Metrics: map[string]float64{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
	if !reflect.DeepEqual(cpus, []string{"Some CPU @ 2.00GHz", "Some CPU @ 2.00GHz"}) {
		t.Fatalf("cpus %q", cpus)
	}
}

func TestParseGoBenchRejectsWhatIsNotAResult(t *testing.T) {
	for name, text := range map[string]string{
		"failed test":    "pkg: example.com/a\n--- FAIL: BenchmarkPut\nFAIL\n",
		"no -benchmem":   "pkg: example.com/a\nBenchmarkPut-8 1000 1500 ns/op\n",
		"no package":     "BenchmarkPut-8 1000 1500 ns/op 64 B/op 2 allocs/op\n",
		"stray output":   "pkg: example.com/a\nhello\n",
		"bad iterations": "pkg: example.com/a\nBenchmarkPut-8 x 1500 ns/op 64 B/op 2 allocs/op\n",
	} {
		if _, _, err := ParseGoBench([]byte(text)); err == nil {
			t.Errorf("%s: parsed without error", name)
		}
	}
}

// writeGoBenchRun builds a microbench run directory of go test output, its
// summary listing every result line, and returns it and its summary.
func writeGoBenchRun(t *testing.T) (string, map[string]any) {
	t.Helper()
	id := "20261020T010203Z-" + commit[:7] + "-1"
	dir := filepath.Join(t.TempDir(), "microbench", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	m := Manifest{SchemaVersion: SchemaVersion, RunID: id, Experiment: "microbench", Mode: "live", Seed: 1,
		GitCommit: commit, GoVersion: "go1.27.3", Host: Host{OS: "linux", Arch: "amd64", CPUModel: "Some CPU @ 2.00GHz",
			Cores: 8, NodeNames: []string{"n1"}}, Workload: WorkloadInfo{Kind: "none"}, CostModelProvenance: "none"}
	benches, _, err := ParseGoBench([]byte(goBenchOutput))
	if err != nil {
		t.Fatal(err)
	}
	sum := map[string]any{"format": GoBenchFormat, "params": map[string]any{}, "benchmarks": benches}
	write := func(name string, v any) {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.json", m)
	write("summary.json", sum)
	if err := os.WriteFile(filepath.Join(dir, "bench.txt"), []byte(goBenchOutput), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.resolved.yaml"), []byte("benchtime: 1s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, sum
}

func TestGoBenchRunPasses(t *testing.T) {
	dir, _ := writeGoBenchRun(t)
	if err := ValidateDir(dir); err != nil {
		t.Fatal(err)
	}
}

func TestTamperedGoBenchRunsFail(t *testing.T) {
	for name, tamper := range map[string]func(t *testing.T, dir string, sum map[string]any){
		"edited time": func(t *testing.T, dir string, sum map[string]any) {
			bs := sum["benchmarks"].([]GoBench)
			bs[0].NsPerOp = 1400
			rewrite(t, dir, sum)
		},
		"dropped result": func(t *testing.T, dir string, sum map[string]any) {
			sum["benchmarks"] = sum["benchmarks"].([]GoBench)[1:]
			rewrite(t, dir, sum)
		},
		"unknown format": func(t *testing.T, dir string, sum map[string]any) {
			sum["format"] = "something else"
			rewrite(t, dir, sum)
		},
		"other CPU": func(t *testing.T, dir string, _ map[string]any) {
			text := strings.Replace(goBenchOutput, "cpu: Some CPU @ 2.00GHz\nBenchmarkOne", "cpu: Other CPU\nBenchmarkOne", 1)
			if err := os.WriteFile(filepath.Join(dir, "bench.txt"), []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"failed benchmark in raw output": func(t *testing.T, dir string, _ map[string]any) {
			if err := os.WriteFile(filepath.Join(dir, "bench.txt"), []byte(goBenchOutput+"--- FAIL: BenchmarkTwo\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	} {
		dir, sum := writeGoBenchRun(t)
		tamper(t, dir, sum)
		if err := ValidateDir(dir); err == nil {
			t.Errorf("%s: passed validation", name)
		}
	}
}

func rewrite(t *testing.T, dir string, sum map[string]any) {
	t.Helper()
	data, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}
