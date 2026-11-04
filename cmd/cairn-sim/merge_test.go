package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/results"
)

const testCommit = "0123456789abcdef0123456789abcdef01234567"

func splitConfig(t *testing.T) (*config.Config, []byte) {
	t.Helper()
	c := config.Default()
	c.Experiment, c.Mode, c.Seed, c.Workload.Kind = "index-scaling", config.ModeLive, 1, "mutations"
	c.DurationS, c.WarmupS = 6, 1
	c.Fleet.Workers = 10
	c.Workload.Mutations = config.Mutations{RatePerWorker: 100, BlocksPerWorker: 100000, ChainBlocks: 10}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	resolved, err := c.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return &c, resolved
}

// writePart writes part i of n the way run -part does: workers [lo, hi),
// one sample a second at 100 mutations/s per worker, drained a second
// after offering ends; part 1 also holds a replica's scrapes.
func writePart(t *testing.T, root string, resolved []byte, i, n, lo, hi int, start time.Time) string {
	t.Helper()
	id := results.RunID(start, testCommit, 1) + "-" + results.ConfigTag(resolved) + partSuffix(i, n)
	run, err := results.Create(root, results.Manifest{RunID: id, Experiment: "index-scaling", Mode: "live", Seed: 1,
		GitCommit: testCommit, GoVersion: "go-test", Host: results.Host{OS: "linux", Arch: "amd64", NodeNames: []string{fmt.Sprintf("node%d", i)}},
		StartedAt: start.UTC().Format(time.RFC3339), Workload: results.WorkloadInfo{Kind: "mutations"}, CostModelProvenance: "synthetic"})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.WriteFile("config.resolved.yaml", resolved); err != nil {
		t.Fatal(err)
	}
	rate := uint64(100 * (hi - lo))
	var series []results.LoadBucket
	for s := 1; s <= 7; s++ {
		off := rate * uint64(min(s, 6))
		b := results.LoadBucket{TNs: int64(time.Duration(s) * time.Second), Offered: off, Acked: off}
		if s <= 6 {
			b.Acked, b.Unacked = off-5, 5
		}
		series = append(series, b)
	}
	if err := writeSeries(run, series); err != nil {
		t.Fatal(err)
	}
	if err := run.WriteJSON("invariants.json", []results.Invariant{{Name: "agents-followed-events", Passed: true}}); err != nil {
		t.Fatal(err)
	}
	rec := partRecord{LoadPart: results.LoadPart{Part: i, Parts: n, StartUnixNs: start.UnixNano(), OfferEndNs: int64(6 * time.Second)},
		Workers: [2]int{lo, hi}, MapEpoch: 1, IndexHosts: []string{"10.0.0.1", "10.0.0.2"}, Transport: live.TransportStats{AgentStreamErrors: 1}, Connections: 1,
		FinishedAt: start.Add(8 * time.Second).UTC().Format(time.RFC3339)}
	if err := run.WriteJSON("part.json", rec); err != nil {
		t.Fatal(err)
	}
	if i == 1 {
		for k := 0; k <= 7; k++ {
			at := start.Add(time.Duration(k) * time.Second)
			body := fmt.Sprintf("# scraped_at %s unix_ns %d\ncairn_replica_mutations_applied_total %d\n", at.UTC().Format(time.RFC3339Nano), at.UnixNano(), 1000*min(k, 6))
			if err := run.WriteFile(fmt.Sprintf("metrics/replica-0-0.%04d.prom", k+1), []byte(body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return run.Dir()
}

func TestMergeJoinsPartsIntoARunThatChecks(t *testing.T) {
	_, resolved := splitConfig(t)
	parts, root := t.TempDir(), t.TempDir()
	start := time.Unix(1_800_000_000, 0)
	p1 := writePart(t, parts, resolved, 1, 2, 0, 5, start)
	p2 := writePart(t, parts, resolved, 2, 2, 5, 10, start.Add(400*time.Millisecond))
	code, out, errs := runCLI("merge", "-results", root, p2, p1)
	if code != 0 {
		t.Fatalf("merge exited %d: %s", code, errs)
	}
	dir := strings.Fields(out)[0]
	if want := strings.TrimSuffix(filepath.Base(p1), partSuffix(1, 2)); filepath.Base(dir) != want {
		t.Fatalf("merged run %s, want %s", dir, want)
	}
	if !strings.Contains(out, "offered 1000/s") || !strings.Contains(out, "drained") {
		t.Fatalf("merge output: %s", out)
	}
	if code, out, errs := runCLI("check", dir); code != 0 {
		t.Fatalf("check exited %d: %s %s", code, out, errs)
	}
	var m results.Manifest
	if err := readStrictJSON(filepath.Join(dir, "manifest.json"), &m); err != nil {
		t.Fatal(err)
	}
	if strings.Join(m.Host.NodeNames, " ") != "node1 node2" || !strings.Contains(m.Notes, "load from 2 processes") {
		t.Fatalf("merged manifest host %v, notes %q", m.Host.NodeNames, m.Notes)
	}
	var s struct {
		Extra struct {
			IndexHosts []string `json:"index_hosts"`
		} `json:"extra"`
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(s.Extra.IndexHosts, " "); got != "10.0.0.1 10.0.0.2" {
		t.Fatalf("merged summary has the index on %q, want both parts' 10.0.0.1 10.0.0.2", got)
	}
}

func TestMergeRefusesPartsOfDifferentRuns(t *testing.T) {
	c, resolved := splitConfig(t)
	start := time.Unix(1_800_000_000, 0)
	c.Seed = 2
	other, err := c.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		parts func(dir string) []string
		want  string
	}{
		{"another configuration", func(d string) []string {
			return []string{writePart(t, d, resolved, 1, 2, 0, 5, start), writePart(t, d, other, 2, 2, 5, 10, start)}
		}, "resolved configuration differs"},
		{"a gap in the fleet", func(d string) []string {
			return []string{writePart(t, d, resolved, 1, 2, 0, 4, start), writePart(t, d, resolved, 2, 2, 5, 10, start)}
		}, "expected the slice from 4"},
		{"another index", func(d string) []string {
			p2 := writePart(t, d, resolved, 2, 2, 5, 10, start)
			path := filepath.Join(p2, "part.json")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(strings.Replace(string(data), `"10.0.0.2"`, `"10.0.0.3"`, 1)), 0o644); err != nil {
				t.Fatal(err)
			}
			return []string{writePart(t, d, resolved, 1, 2, 0, 5, start), p2}
		}, "index on [10.0.0.1 10.0.0.3]"},
		{"a missing part", func(d string) []string { return []string{writePart(t, d, resolved, 1, 2, 0, 5, start)} }, "parts 1 to 2"},
		{"not a part", func(d string) []string {
			dir := writePart(t, d, resolved, 1, 1, 0, 10, start)
			if err := os.Remove(filepath.Join(dir, "part.json")); err != nil {
				t.Fatal(err)
			}
			return []string{dir}
		}, "not a part"},
	} {
		code, _, errs := runCLI(append([]string{"merge", "-results", t.TempDir()}, tc.parts(t.TempDir())...)...)
		if code != 1 || !strings.Contains(errs, tc.want) {
			t.Errorf("%s: exit %d, stderr %q, want it to mention %q", tc.name, code, errs, tc.want)
		}
	}
}

func TestRunRefusesAPartWithoutAStartOrPoint(t *testing.T) {
	for _, args := range [][]string{
		{"run", "-part", "1/2", fixtures + "synthetic_config_full.yaml"},
		{"run", "-part", "3/2", "-start-at", "1", fixtures + "synthetic_config_full.yaml"},
		{"run", "-part", "1/2x", "-start-at", "1", fixtures + "synthetic_config_full.yaml"},
		{"run", "-start-at", "1", fixtures + "synthetic_config_full.yaml"},
		{"run", "-part", "1/2", "-start-at", "1", fixtures + "synthetic_config_full.yaml"}, // a sweep, no -point
		{"run", "-connections", "0", fixtures + "synthetic_config_full.yaml"},
	} {
		if code, _, errs := runCLI(args...); code != 2 {
			t.Errorf("%q: exit %d, stderr %s", args, code, errs)
		}
	}
}
