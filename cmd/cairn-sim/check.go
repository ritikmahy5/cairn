package main

import (
	"fmt"
	"io"

	"github.com/ritikmahy5/cairn/internal/results"
)

// checkCmd validates run directories against the results format.
func checkCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim check <run-dir>...")
		return 2
	}
	bad := 0
	for _, dir := range args {
		if err := results.ValidateDir(dir); err != nil {
			bad++
			_, _ = fmt.Fprintf(stderr, "%s: invalid run directory\n", dir)
			for _, e := range split(err) {
				_, _ = fmt.Fprintf(stderr, "  %v\n", e)
			}
			continue
		}
		_, _ = fmt.Fprintf(stdout, "%s: ok\n", dir)
	}
	if bad > 0 {
		return 1
	}
	return 0
}
