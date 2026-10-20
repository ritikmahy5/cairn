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
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
)

var (
	commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)
	runIDPattern  = regexp.MustCompile(`^\d{8}T\d{6}Z-[0-9a-f]{7}-(\d+)(-\d+)?$`)
)

// ValidateDir checks that dir is a complete run directory: every required
// file is present and well formed, the manifest agrees with the directory
// name and the configuration, and summary.json equals the summary
// recomputed from the request records (so it cannot have been edited).
func ValidateDir(dir string) error {
	dir = filepath.Clean(dir) // "run/" and "run" name the same directory
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	for _, name := range []string{"manifest.json", "config.resolved.yaml", "requests.jsonl.gz", "timeseries.jsonl.gz", "invariants.json", "summary.json"} {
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
	if cfg.Experiment != m.Experiment || string(cfg.Mode) != m.Mode || cfg.Seed != m.Seed || len(cfg.Sweep) > 0 {
		fail("config.resolved.yaml: experiment, mode or seed differ from the manifest, or it still has a sweep")
	}
	if cfg.Fleet.CostModel.Provenance != m.CostModelProvenance {
		fail("manifest: cost_model_provenance %q differs from the configuration's %q", m.CostModelProvenance, cfg.Fleet.CostModel.Provenance)
	}

	recomputed := NewSummarizer(int(cfg.Namespace.BlockSize), cfg.Warmup(), cfg.Duration())
	if err := eachLine(filepath.Join(dir, "requests.jsonl.gz"), func(line []byte, n int) error {
		var r RequestRecord
		if err := unmarshalStrict(line, &r); err != nil {
			return fmt.Errorf("requests.jsonl.gz line %d: %w", n, err)
		}
		if r.DecideNs < r.ArriveNs || r.StartNs < r.DecideNs || r.FirstTokenNs < r.StartNs || r.DoneNs < r.FirstTokenNs {
			return fmt.Errorf("requests.jsonl.gz line %d: request %d times out of order", n, r.Req)
		}
		return recomputed.Write(r)
	}); err != nil {
		fail("%v", err)
	}
	if err := eachLine(filepath.Join(dir, "timeseries.jsonl.gz"), func(line []byte, n int) error {
		var b TimeBucket
		if err := unmarshalStrict(line, &b); err != nil {
			return fmt.Errorf("timeseries.jsonl.gz line %d: %w", n, err)
		}
		return nil
	}); err != nil {
		fail("%v", err)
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
