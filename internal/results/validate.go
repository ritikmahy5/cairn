package results

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/keys"
)

var (
	commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)
	// The configuration tag at the end is absent from ids written before it
	// existed. A sweep point's position has at most five digits (a sweep
	// expands to at most 10,000 runs) and a tag exactly six, so a tag made
	// only of digits is not mistaken for a position.
	runIDPattern = regexp.MustCompile(`^\d{8}T\d{6}Z-[0-9a-f]{7}-(\d+)(-\d{1,5})?(-[0-9a-f]{6})?$`)
)

// ValidateDir checks that dir is a complete run directory: every required
// file is present and well formed, the manifest agrees with the directory
// name and the configuration, and summary.json equals the summary
// recomputed from the request records (so it cannot have been edited).
func ValidateDir(dir string) error {
	dir = filepath.Clean(dir) // "run/" and "run" name the same directory
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if filepath.Base(filepath.Dir(dir)) == "microbench" {
		return validateMicrobench(dir)
	}

	for _, name := range []string{"manifest.json", "config.resolved.yaml", "timeseries.jsonl.gz", "invariants.json", "summary.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			fail("missing %s", name)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	var m Manifest
	if err := decodeStrict(filepath.Join(dir, "manifest.json"), &m); err != nil {
		return err
	}
	runID, experiment := filepath.Base(dir), filepath.Base(filepath.Dir(dir))
	match := runIDPattern.FindStringSubmatch(m.RunID)
	switch {
	case m.SchemaVersion != SchemaVersion:
		fail("manifest: schema_version %d, want %d", m.SchemaVersion, SchemaVersion)
	case m.RunID != runID:
		fail("manifest: run_id %q does not match directory %q", m.RunID, runID)
	case match == nil:
		fail("manifest: run_id %q is not <yyyymmddThhmmssZ>-<commit>-<seed>[-<n>]", m.RunID)
	case match[1] != strconv.FormatUint(m.Seed, 10):
		fail("manifest: run_id seed %s differs from seed %d", match[1], m.Seed)
	}
	if m.Experiment != experiment {
		fail("manifest: experiment %q does not match parent directory %q", m.Experiment, experiment)
	}
	if !commitPattern.MatchString(m.GitCommit) || !strings.Contains(m.RunID, "-"+m.GitCommit[:min(7, len(m.GitCommit))]+"-") {
		fail("manifest: git_commit %q is not a full commit matching the run id", m.GitCommit)
	}
	start, err1 := time.Parse(time.RFC3339, m.StartedAt)
	end, err2 := time.Parse(time.RFC3339, m.FinishedAt)
	if err1 != nil || err2 != nil || end.Before(start) {
		fail("manifest: started_at %q / finished_at %q invalid", m.StartedAt, m.FinishedAt)
	}
	if m.Host.OS == "" || m.Host.Arch == "" || m.GoVersion == "" {
		fail("manifest: host os/arch and go_version are required")
	}
	if m.Mode != "des" && m.Mode != "live" {
		fail("manifest: mode %q", m.Mode)
	}

	resolved, err := os.ReadFile(filepath.Join(dir, "config.resolved.yaml"))
	if err != nil {
		return err
	}
	cfg, err := config.Parse(resolved)
	if err != nil {
		return fmt.Errorf("config.resolved.yaml: %w", err)
	}
	if match != nil && match[3] != "" && match[3][1:] != ConfigTag(resolved) {
		fail("manifest: run_id ends in config tag %s, but config.resolved.yaml has tag %s", match[3][1:], ConfigTag(resolved))
	}
	if cfg.Experiment != m.Experiment || string(cfg.Mode) != m.Mode || cfg.Seed != m.Seed || len(cfg.Sweep) > 0 {
		fail("config.resolved.yaml: experiment, mode or seed differ from the manifest, or it still has a sweep")
	}
	if cfg.Fleet.CostModel.Provenance != m.CostModelProvenance {
		fail("manifest: cost_model_provenance %q differs from the configuration's %q", m.CostModelProvenance, cfg.Fleet.CostModel.Provenance)
	}
	if cfg.Workload.Kind == "mutations" {
		return errors.Join(append(errs, validateLoadGen(dir, m, cfg))...)
	}
	if _, err := os.Stat(filepath.Join(dir, "requests.jsonl.gz")); err != nil {
		return errors.Join(append(errs, errors.New("missing requests.jsonl.gz"))...)
	}

	bs := int(cfg.Namespace.BlockSize)
	recomputed := NewSummarizer(bs, cfg.Warmup(), cfg.Duration())
	seen := map[uint64]bool{}
	if err := eachLine(filepath.Join(dir, "requests.jsonl.gz"), func(line []byte, n int) error {
		var r RequestRecord
		if err := unmarshalStrict(line, &r); err != nil {
			return fmt.Errorf("requests.jsonl.gz line %d: %w", n, err)
		}
		reusable := keys.ReusableBlocks(r.InputTokens, bs)
		switch {
		case r.DecideNs < r.ArriveNs || r.StartNs < r.DecideNs || r.FirstTokenNs < r.StartNs || r.DoneNs < r.FirstTokenNs:
			return fmt.Errorf("requests.jsonl.gz line %d: request %d times out of order", n, r.Req)
		case seen[r.Req]:
			return fmt.Errorf("requests.jsonl.gz line %d: request %d appears twice", n, r.Req)
		case r.FullBlocks != r.InputTokens/bs || r.TrueBlocks < 0 || r.ClaimedBlocks < 0 ||
			r.TrueBlocks > reusable || r.ClaimedBlocks > reusable || r.OracleBlocks > reusable:
			return fmt.Errorf("requests.jsonl.gz line %d: request %d block counts impossible for %d input tokens", n, r.Req, r.InputTokens)
		case r.Worker < 1 || int(r.Worker) > cfg.Fleet.Workers:
			return fmt.Errorf("requests.jsonl.gz line %d: worker %d outside the fleet of %d", n, r.Worker, cfg.Fleet.Workers)
		case r.Policy != cfg.Router.Policy:
			return fmt.Errorf("requests.jsonl.gz line %d: policy %q, configuration says %q", n, r.Policy, cfg.Router.Policy)
		}
		seen[r.Req] = true
		return recomputed.Write(r)
	}); err != nil {
		fail("%v", err)
	}
	var series []TimeBucket
	if err := eachLine(filepath.Join(dir, "timeseries.jsonl.gz"), func(line []byte, n int) error {
		var b TimeBucket
		if err := unmarshalStrict(line, &b); err != nil {
			return fmt.Errorf("timeseries.jsonl.gz line %d: %w", n, err)
		}
		series = append(series, b)
		return nil
	}); err != nil {
		fail("%v", err)
	}
	if a, b := mustJSON(series), mustJSON(recomputed.TimeSeries()); !bytes.Equal(a, b) {
		fail("timeseries.jsonl.gz does not match the time series recomputed from requests.jsonl.gz")
	}
	var invariants []Invariant
	if err := decodeStrict(filepath.Join(dir, "invariants.json"), &invariants); err != nil {
		fail("%v", err)
	}

	var stored Summary
	if err := decodeStrict(filepath.Join(dir, "summary.json"), &stored); err != nil {
		return errors.Join(append(errs, err)...)
	}
	unit := "virtual"
	if m.Mode == "live" {
		unit = "wall"
	}
	want := recomputed.Summary(unit)
	if p, _ := stored.Extra["policy"].(string); p != cfg.Router.Policy {
		fail("summary.json: extra.policy %q, configuration says %q", p, cfg.Router.Policy)
	}
	if labels, ok := stored.Extra["labels"].(map[string]any); ok {
		g, _ := labels["segment_len"].(float64)
		shards, _ := labels["shards"].(float64)
		if int(g) != cfg.Index.SegmentLen || int(shards) != cfg.Index.Shards {
			fail("summary.json: labels %v disagree with the configuration (segment_len %d, shards %d)", labels, cfg.Index.SegmentLen, cfg.Index.Shards)
		}
	}
	want.Extra, stored.Extra = nil, nil
	a, _ := json.Marshal(stored)
	b, _ := json.Marshal(want)
	if !bytes.Equal(a, b) {
		fail("summary.json does not match the summary recomputed from requests.jsonl.gz")
	}
	if m.Mode == "live" {
		if _, err := os.Stat(filepath.Join(dir, "metrics")); err != nil {
			fail("live run without metrics/")
		}
		switch ok, err := hasLookups(dir); {
		case err != nil:
			fail("%v", err)
		case ok:
			if scrapes, err := ReadScrapes(dir); err != nil {
				fail("metrics: %v", err)
			} else if err := validateLookups(dir, scrapes, cfg); err != nil {
				fail("%v", err)
			}
		}
	}
	return errors.Join(errs...)
}

func decodeStrict(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := unmarshalStrict(data, v); err != nil {
		return fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return nil
}

func unmarshalStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func eachLine(path string, f func(line []byte, n int) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	s := bufio.NewScanner(gz)
	s.Buffer(make([]byte, 0, 1<<16), 1<<24)
	n := 0
	for s.Scan() {
		n++
		if err := f(s.Bytes(), n); err != nil {
			return err
		}
	}
	if err := s.Err(); err != nil {
		return fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return gz.Close()
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // only plain data is marshalled here
	}
	return b
}

// validateMicrobench checks the microbenchmark variant of a run directory:
// manifest, parameters, raw output and a summary with benchmark results.
// For a run of go test benchmarks the summary is also recomputed from the
// raw output.
func validateMicrobench(dir string) error {
	var errs []error
	for _, name := range []string{"manifest.json", "config.resolved.yaml", "bench.txt", "summary.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			errs = append(errs, fmt.Errorf("missing %s", name))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	var m Manifest
	if err := decodeStrict(filepath.Join(dir, "manifest.json"), &m); err != nil {
		return err
	}
	if m.SchemaVersion != SchemaVersion || m.RunID != filepath.Base(dir) || m.Experiment != "microbench" ||
		!commitPattern.MatchString(m.GitCommit) || runIDPattern.FindStringSubmatch(m.RunID) == nil {
		errs = append(errs, fmt.Errorf("manifest: schema, run id, experiment or commit inconsistent with the directory"))
	}
	var sum struct {
		Format     string            `json:"format"`
		Benchmarks []json.RawMessage `json:"benchmarks"`
		Memory     []json.RawMessage `json:"memory"`
		Params     json.RawMessage   `json:"params"`
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err == nil {
		err = json.Unmarshal(data, &sum)
	}
	switch {
	case err != nil:
		errs = append(errs, fmt.Errorf("summary.json: %w", err))
	case len(sum.Benchmarks) == 0:
		errs = append(errs, errors.New("summary.json has no benchmark results"))
	case sum.Format == GoBenchFormat:
		errs = append(errs, validateGoBench(dir, m, sum.Benchmarks))
	case sum.Format != "":
		errs = append(errs, fmt.Errorf("summary.json: unknown format %q", sum.Format))
	}
	return errors.Join(errs...)
}

// validateGoBench checks a run of go test benchmarks: its summary must list
// exactly the result lines bench.txt holds, so a number in it cannot have
// been edited, and every "cpu:" line must name the manifest's CPU.
func validateGoBench(dir string, m Manifest, listed []json.RawMessage) error {
	raw, err := os.ReadFile(filepath.Join(dir, "bench.txt"))
	if err != nil {
		return err
	}
	want, cpus, err := ParseGoBench(raw)
	if err != nil {
		return fmt.Errorf("bench.txt: %w", err)
	}
	if len(cpus) == 0 {
		return errors.New("bench.txt: no cpu: line, so the CPU it ran on is unknown")
	}
	for _, c := range cpus {
		if c != m.Host.CPUModel {
			return fmt.Errorf("bench.txt: ran on %q, manifest says %q", c, m.Host.CPUModel)
		}
	}
	if len(listed) != len(want) {
		return fmt.Errorf("summary.json lists %d results, bench.txt has %d", len(listed), len(want))
	}
	for i, r := range listed {
		var got GoBench
		if err := unmarshalStrict(r, &got); err != nil {
			return fmt.Errorf("summary.json result %d: %w", i, err)
		}
		if !reflect.DeepEqual(got, want[i]) {
			return fmt.Errorf("summary.json result %d is %+v, bench.txt line says %+v", i, got, want[i])
		}
	}
	return nil
}
