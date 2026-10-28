package results

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
)

const commit = "848f4a3bd1e2c0ffee848f4a3bd1e2c0ffee8484"

// writeRun builds a complete run directory the way the simulator does.
func writeRun(t *testing.T) string {
	t.Helper()
	return writeRunIn(t, "des", nil)
}

// writeRunIn builds a complete run directory of the given mode; before
// it finishes the run, extra adds files (a live run's scrapes).
func writeRunIn(t *testing.T, mode string, extra func(run *Run, cfg *config.Config)) string {
	t.Helper()
	cfg, err := config.Parse([]byte("experiment: smoke\nmode: " + mode + "\nseed: 3\nduration_s: 10\nwarmup_s: 1\nworkload:\n  kind: synthetic\n"))
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 10, 20, 1, 2, 3, 0, time.UTC)
	resolved, _ := cfg.Marshal()
	run, err := Create(t.TempDir(), Manifest{
		RunID: RunID(started, commit, 3) + "-" + ConfigTag(resolved), Experiment: "smoke", Mode: mode, Seed: 3, GitCommit: commit,
		GoVersion: "go1.27.3", Host: LocalHost(), StartedAt: started.Format(time.RFC3339),
		Workload: WorkloadInfo{Kind: "synthetic"}, CostModelProvenance: "synthetic",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.WriteFile("config.resolved.yaml", resolved); err != nil {
		t.Fatal(err)
	}
	recs, _ := run.CreateRecords("requests.jsonl.gz")
	sum := NewSummarizer(16, cfg.Warmup(), cfg.Duration())
	for i := range 20 {
		r := RequestRecord{Req: uint64(i + 1), ArriveNs: int64(i) * 4e8, InputTokens: 100, FullBlocks: 6,
			ClaimedBlocks: i % 5, TrueBlocks: i % 4, OracleBlocks: 5, Policy: "cairn", Router: "router-1", Worker: 1}
		r.DecideNs, r.StartNs, r.FirstTokenNs, r.DoneNs = r.ArriveNs+1000, r.ArriveNs+2000, r.ArriveNs+5e6, r.ArriveNs+9e6
		if err := (Tee{recs, sum}).Write(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := recs.Close(); err != nil {
		t.Fatal(err)
	}
	ts, _ := run.CreateRecords("timeseries.jsonl.gz")
	for _, b := range sum.TimeSeries() {
		_ = ts.WriteValue(b)
	}
	_ = ts.Close()
	_ = run.WriteJSON("invariants.json", []Invariant{{Name: "convergence", Passed: true}})
	if extra != nil {
		extra(run, cfg)
	}
	unit := "virtual"
	if mode == "live" {
		unit = "wall"
	}
	s := sum.Summary(unit)
	s.Extra["policy"] = "cairn"
	if err := run.Finish(started.Add(time.Minute), s); err != nil {
		t.Fatal(err)
	}
	return run.Dir()
}

func TestValidRunDirectoryPasses(t *testing.T) {
	dir := writeRun(t)
	for _, d := range []string{dir, dir + "/"} {
		if err := ValidateDir(d); err != nil {
			t.Fatalf("%s: %v", d, err)
		}
	}
}

func TestTamperedRunDirectoriesFail(t *testing.T) {
	for name, tamper := range map[string]func(dir string){
		"edited summary": func(dir string) {
			var s map[string]any
			data, _ := os.ReadFile(filepath.Join(dir, "summary.json"))
			_ = json.Unmarshal(data, &s)
			s["reuse_ratio"] = 0.99
			data, _ = json.Marshal(s)
			_ = os.WriteFile(filepath.Join(dir, "summary.json"), data, 0o644)
		},
		"missing records": func(dir string) { _ = os.Remove(filepath.Join(dir, "requests.jsonl.gz")) },
		"seed mismatch": func(dir string) {
			data, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
			_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(strings.Replace(string(data), `"seed": 3`, `"seed": 4`, 1)), 0o644)
		},
		"edited time series": func(dir string) {
			run := &Run{dir: dir}
			_ = os.Remove(filepath.Join(dir, "timeseries.jsonl.gz"))
			ts, _ := run.CreateRecords("timeseries.jsonl.gz")
			_ = ts.WriteValue(TimeBucket{Second: 0, Requests: 99})
			_ = ts.Close()
		},
		"summary policy differs": func(dir string) {
			data, _ := os.ReadFile(filepath.Join(dir, "summary.json"))
			_ = os.WriteFile(filepath.Join(dir, "summary.json"), []byte(strings.Replace(string(data), `"policy": "cairn"`, `"policy": "oracle"`, 1)), 0o644)
		},
		"config edited after the run": func(dir string) {
			data, _ := os.ReadFile(filepath.Join(dir, "config.resolved.yaml"))
			_ = os.WriteFile(filepath.Join(dir, "config.resolved.yaml"), []byte(strings.Replace(string(data), "timeout_ms: 50", "timeout_ms: 51", 1)), 0o644)
		},
		"unknown manifest field": func(dir string) {
			data, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
			_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(strings.Replace(string(data), "{", `{"extra": 1,`, 1)), 0o644)
		},
	} {
		dir := writeRun(t)
		tamper(dir)
		if err := ValidateDir(dir); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSummaryMetricsFollowTheContractFormulas(t *testing.T) {
	s := NewSummarizer(16, 0, time.Hour)
	for _, r := range []RequestRecord{
		{ArriveNs: 1, InputTokens: 100, ClaimedBlocks: 4, TrueBlocks: 3, OracleBlocks: 5, FirstTokenNs: 11},
		{ArriveNs: 2, InputTokens: 60, ClaimedBlocks: 0, TrueBlocks: 2, OracleBlocks: 2, FirstTokenNs: 32},
	} {
		_ = s.Write(r)
	}
	sum := s.Summary("virtual")
	check := func(name string, got *float64, want float64) {
		if got == nil || *got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	check("reuse ratio", sum.ReuseRatio, float64(5*16)/160)          // Σ true·block / Σ input
	check("oracle gap", sum.OracleGap, 5.0/7)                        // Σ true / Σ oracle
	check("false positive", sum.FalsePositive, 1.0/4)                // Σ max(0, claimed−true) / Σ claimed
	check("false negative", sum.FalseNegative, float64(1+2)/7)       // Σ max(0, oracle−claimed) / Σ oracle
	check("index false negative", sum.IndexFalseNeg, float64(0+2)/5) // Σ max(0, true−claimed) / Σ true
	if *sum.TTFTNs.P50 != 10 || *sum.TTFTNs.Max != 30 {
		t.Errorf("ttft %+v", sum.TTFTNs)
	}
	empty := NewSummarizer(16, 0, time.Hour).Summary("virtual")
	if empty.ReuseRatio != nil || empty.TTFTNs.P50 != nil {
		t.Error("empty summary reports values")
	}
}

func TestRunIDPartsAreUnambiguous(t *testing.T) {
	for id, want := range map[string][3]string{
		"20261020T010203Z-abcdef0-3":              {"3", "", ""},
		"20261020T010203Z-abcdef0-3-24":           {"3", "-24", ""},
		"20261020T010203Z-abcdef0-3-d94631":       {"3", "", "-d94631"},
		"20261020T010203Z-abcdef0-3-123456":       {"3", "", "-123456"}, // a tag of digits only
		"20261020T010203Z-abcdef0-3-10000-123456": {"3", "-10000", "-123456"},
	} {
		m := runIDPattern.FindStringSubmatch(id)
		if m == nil || [3]string{m[1], m[2], m[3]} != want {
			t.Errorf("%s: parts %q, want %q", id, m, want)
		}
	}
}
