package main

import (
	"flag"
	"fmt"
	"io"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ritikmahy5/cairn/internal/microbench"
	"github.com/ritikmahy5/cairn/internal/results"
)

// microbenchCmd runs the microbenchmark suite and writes
// results/microbench/<run-id>/.
func microbenchCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("microbench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("results", "results", "directory that holds results/<experiment>/<run-id>/")
	notes := fs.String("notes", "", "free-text note stored in the manifest")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim microbench [-results dir] [-notes text]")
		return 2
	}
	build, err := results.ReadBuild()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "microbench: %v\n", err)
		return 1
	}
	p := microbench.DefaultParams()
	started := time.Now()
	run, err := results.Create(*root, results.Manifest{
		RunID: results.RunID(started, build.Commit, p.Seed), Experiment: "microbench", Mode: "live", Seed: p.Seed,
		GitCommit: build.Commit, GitDirty: build.Dirty, GoVersion: build.GoVersion, Host: results.LocalHost(),
		StartedAt: started.UTC().Format(time.RFC3339), Workload: results.WorkloadInfo{Kind: "none"},
		CostModelProvenance: "none", Notes: *notes,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "microbench: %v\n", err)
		return 1
	}
	if build.Dirty {
		_, _ = fmt.Fprintln(stderr, "microbench: warning: built from a modified tree; this run must not be cited")
	}
	paramsYAML, err := yaml.Marshal(p)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "microbench: %v\n", err)
		return 1
	}
	report, text := microbench.Run(p)
	for name, data := range map[string][]byte{"config.resolved.yaml": paramsYAML, "bench.txt": []byte(text)} {
		if err := run.WriteFile(name, data); err != nil {
			_, _ = fmt.Fprintf(stderr, "microbench: %v\n", err)
			return 1
		}
	}
	if err := run.Finish(time.Now(), report); err != nil {
		_, _ = fmt.Fprintf(stderr, "microbench: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprint(stdout, text)
	_, _ = fmt.Fprintf(stdout, "wrote %s\n", run.Dir())
	return 0
}
