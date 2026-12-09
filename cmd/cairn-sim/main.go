// Command cairn-sim runs Cairn's fleet simulator.
//
// Usage:
//
//	cairn-sim validate <config.yaml>   check a run configuration and exit
//	cairn-sim run <config.yaml>        run a simulation into results/<experiment>/
//	cairn-sim check <run-dir>...       validate run directories
//	cairn-sim points <config.yaml>     list sweep points and the deployment each needs
//	cairn-sim microbench               run the microbenchmarks into results/microbench/
//
// Exit status: 0 on success, 1 if the configuration is invalid, 2 on a usage
// error.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/ritikmahy5/cairn/internal/config"
)

const usage = `usage: cairn-sim <command> [arguments]

commands:
  validate <config.yaml>   check a run configuration and report every problem
  run <config.yaml>        run every point of the configuration into results/<experiment>/<run-id>/
  check <run-dir>...       validate run directories against the results format
  merge <part-dir>...      join the parts of a load-generator run split with run -part into one run
  points <config.yaml>     list sweep points: point, shards, replicas, routers, policy, workload
  workload <config.yaml>   describe one point's workload as JSON: requests, lengths, offered load
  microbench               run the microbenchmark suite into results/microbench/<run-id>/
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes one command and returns the exit status. Errors writing to
// stdout or stderr are ignored: there is nowhere left to report them.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "validate":
		if len(args) != 2 {
			_, _ = fmt.Fprint(stderr, "usage: cairn-sim validate <config.yaml>\n")
			return 2
		}
		return validate(args[1], stdout, stderr)
	case "run":
		return runCmd(args[1:], stdout, stderr)
	case "check":
		return checkCmd(args[1:], stdout, stderr)
	case "merge":
		return mergeCmd(args[1:], stdout, stderr)
	case "points":
		return pointsCmd(args[1:], stdout, stderr)
	case "workload":
		return workloadCmd(args[1:], stdout, stderr)
	case "microbench":
		return microbenchCmd(args[1:], stdout, stderr)
	case "help", "-h", "-help", "--help":
		_, _ = fmt.Fprint(stdout, usage)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "cairn-sim: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
}

func validate(path string, stdout, stderr io.Writer) int {
	cfg, err := config.Load(path)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration\n", path)
		for _, e := range split(err) {
			_, _ = fmt.Fprintf(stderr, "  %v\n", e)
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s: ok (experiment %s, mode %s, seed %d, %d sweep axes)\n",
		path, cfg.Experiment, cfg.Mode, cfg.Seed, len(cfg.Sweep))
	return 0
}

// split returns the individual errors of a joined error, one per line of
// output.
func split(err error) []error {
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		return joined.Unwrap()
	}
	return []error{err}
}
