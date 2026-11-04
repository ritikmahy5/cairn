package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/results"
)

// partSuffix ends the directory name of part of n of a split run.
func partSuffix(part, n int) string { return fmt.Sprintf(".part%dof%d", part, n) }

// mergeCmd joins the parts of a split load-generator run into one run
// directory, which cairn-sim check validates like any other.
func mergeCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("merge", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("results", "results", "directory that holds results/<experiment>/<run-id>/")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() == 0 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim merge [-results dir] <part-dir>...")
		return 2
	}
	dir, line, err := mergeParts(*root, fs.Args())
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "merge: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s  %s\n", dir, line)
	return 0
}

type partDir struct {
	dir        string
	manifest   results.Manifest
	resolved   []byte
	rec        partRecord
	invariants []results.Invariant
}

func readStrictJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func readPart(dir string) (*partDir, error) {
	p := &partDir{dir: dir}
	if err := readStrictJSON(filepath.Join(dir, "manifest.json"), &p.manifest); err != nil {
		return nil, err
	}
	if err := readStrictJSON(filepath.Join(dir, "part.json"), &p.rec); err != nil {
		return nil, fmt.Errorf("%w (not a part of a split run?)", err)
	}
	if err := readStrictJSON(filepath.Join(dir, "invariants.json"), &p.invariants); err != nil {
		return nil, err
	}
	var err error
	if p.resolved, err = os.ReadFile(filepath.Join(dir, "config.resolved.yaml")); err != nil {
		return nil, err
	}
	if p.rec.Series, err = results.ReadLoadSeries(filepath.Join(dir, "timeseries.jsonl.gz")); err != nil {
		return nil, err
	}
	if !strings.HasSuffix(p.manifest.RunID, partSuffix(p.rec.Part, p.rec.Parts)) {
		return nil, fmt.Errorf("%s: run id %q does not name part %d of %d", dir, p.manifest.RunID, p.rec.Part, p.rec.Parts)
	}
	return p, nil
}

func mergeParts(root string, dirs []string) (string, string, error) {
	var parts []*partDir
	var lps []results.LoadPart
	var first *partDir
	for _, d := range dirs {
		p, err := readPart(d)
		if err != nil {
			return "", "", err
		}
		parts = append(parts, p)
		lps = append(lps, p.rec.LoadPart)
		if p.rec.Part == 1 {
			first = p
		}
	}
	series, start, offerEnd, err := results.MergeLoadSeries(lps)
	if err != nil {
		return "", "", err
	}
	// The parts must be one run: the same configuration, build, shard map,
	// index machines and connections, each feeding its own slice of the fleet.
	for _, p := range parts {
		m, f := p.manifest, first.manifest
		switch {
		case !bytes.Equal(p.resolved, first.resolved):
			return "", "", fmt.Errorf("%s: its resolved configuration differs from part 1's", p.dir)
		case m.GitCommit != f.GitCommit || m.GitDirty != f.GitDirty:
			return "", "", fmt.Errorf("%s: built from %s (modified %v), part 1 from %s (modified %v)", p.dir, m.GitCommit, m.GitDirty, f.GitCommit, f.GitDirty)
		case p.rec.MapEpoch != first.rec.MapEpoch:
			return "", "", fmt.Errorf("%s: shard-map epoch %d, part 1's %d", p.dir, p.rec.MapEpoch, first.rec.MapEpoch)
		case !slices.Equal(p.rec.IndexHosts, first.rec.IndexHosts):
			return "", "", fmt.Errorf("%s: index on %v, part 1's on %v", p.dir, p.rec.IndexHosts, first.rec.IndexHosts)
		case p.rec.Connections != first.rec.Connections:
			return "", "", fmt.Errorf("%s: %d connections per replica, part 1 %d", p.dir, p.rec.Connections, first.rec.Connections)
		}
	}
	cfg, err := config.Parse(first.resolved)
	if err != nil {
		return "", "", fmt.Errorf("%s: config.resolved.yaml: %w", first.dir, err)
	}
	n := len(parts)
	byPart := make([]*partDir, n)
	for _, p := range parts {
		byPart[p.rec.Part-1] = p
	}
	next := 0
	var hosts []string
	var transport live.TransportStats
	var listed []map[string]any
	finished := time.Time{}
	for _, p := range byPart {
		if p.rec.Workers[0] != next || p.rec.Workers[1] <= next {
			return "", "", fmt.Errorf("%s: part %d ran workers [%d, %d), expected the slice from %d", p.dir, p.rec.Part, p.rec.Workers[0], p.rec.Workers[1], next)
		}
		next = p.rec.Workers[1]
		host := strings.Join(p.manifest.Host.NodeNames, ",")
		hosts = append(hosts, host)
		transport.AgentDropped += p.rec.Transport.AgentDropped
		transport.AgentStreamErrors += p.rec.Transport.AgentStreamErrors
		transport.LeaseRenewalErrors += p.rec.Transport.LeaseRenewalErrors
		transport.RouteRetries += p.rec.Transport.RouteRetries
		abs, _ := filepath.Abs(p.dir)
		listed = append(listed, map[string]any{"part": p.rec.Part, "host": host, "workers": p.rec.Workers,
			"samples": len(p.rec.Series), "start_unix_ns": p.rec.StartUnixNs, "dir": abs})
		t, err := time.Parse(time.RFC3339, p.rec.FinishedAt)
		if err != nil {
			return "", "", fmt.Errorf("%s: part.json finished_at: %w", p.dir, err)
		}
		if t.After(finished) {
			finished = t
		}
	}
	if next != cfg.Fleet.Workers {
		return "", "", fmt.Errorf("the parts ran %d of the fleet's %d workers", next, cfg.Fleet.Workers)
	}

	m := first.manifest
	m.RunID = strings.TrimSuffix(m.RunID, partSuffix(1, n))
	m.Host.NodeNames = nil
	for _, p := range byPart {
		m.Host.NodeNames = append(m.Host.NodeNames, p.manifest.Host.NodeNames...)
	}
	note := fmt.Sprintf("load from %d processes (%s)", n, strings.Join(hosts, "; "))
	if m.Notes != "" {
		note = m.Notes + "; " + note
	}
	m.Notes, m.FinishedAt = note, ""
	run, err := results.Create(root, m)
	if err != nil {
		return "", "", err
	}
	if err := run.WriteFile("config.resolved.yaml", first.resolved); err != nil {
		return "", "", err
	}
	// The first part scraped the components for the whole run.
	entries, err := os.ReadDir(filepath.Join(first.dir, "metrics"))
	if err != nil {
		return run.Dir(), "", fmt.Errorf("%s: part 1 has no metrics scrapes: %w", first.dir, err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(first.dir, "metrics", e.Name()))
		if err != nil {
			return run.Dir(), "", err
		}
		if err := run.WriteFile(filepath.Join("metrics", e.Name()), data); err != nil {
			return run.Dir(), "", err
		}
	}
	if err := run.WriteJSON("invariants.json", mergeInvariants(byPart)); err != nil {
		return run.Dir(), "", err
	}
	if err := writeSeries(run, series); err != nil {
		return run.Dir(), "", err
	}
	scrapes, err := results.ReadScrapes(run.Dir())
	if err != nil {
		return run.Dir(), "", err
	}
	summary := loadSummary(cfg, series, scrapes, start, offerEnd, first.rec.MapEpoch, first.rec.IndexHosts, transport, first.rec.Connections)
	summary.Extra["load_parts"] = listed
	if err := run.Finish(finished, summary); err != nil {
		return run.Dir(), "", err
	}
	return finishLoad(run.Dir(), summary, mergeInvariants(byPart))
}

// mergeInvariants holds an invariant of the whole run when it held in
// every part, naming the parts where it did not.
func mergeInvariants(parts []*partDir) []results.Invariant {
	var out []results.Invariant
	at := map[string]int{}
	for _, p := range parts {
		for _, inv := range p.invariants {
			i, ok := at[inv.Name]
			if !ok {
				i = len(out)
				at[inv.Name] = i
				out = append(out, results.Invariant{Name: inv.Name, Passed: true})
			}
			if !inv.Passed {
				out[i].Passed = false
				d := fmt.Sprintf("part %d: %s", p.rec.Part, inv.Detail)
				if out[i].Detail != "" {
					d = out[i].Detail + "; " + d
				}
				out[i].Detail = d
			}
		}
	}
	return out
}
