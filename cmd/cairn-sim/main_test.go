package main

import (
	"bytes"
	"strings"
	"testing"
)

const fixtures = "../../testdata/"

func runCLI(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestValidateAcceptsValidConfig(t *testing.T) {
	code, stdout, stderr := runCLI("validate", fixtures+"synthetic_config_full.yaml")
	if code != 0 || !strings.Contains(stdout, ": ok (experiment config-full, mode des, seed 1234, 2 sweep axes)") {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
}

func TestValidateRejectsUnknownFieldAndNamesIt(t *testing.T) {
	code, stdout, stderr := runCLI("validate", fixtures+"synthetic_config_unknown_field.yaml")
	if code != 1 || !strings.Contains(stderr, "fleet.wrokers (line 6): unknown field") || stdout != "" {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
}

func TestValidateReportsMissingFile(t *testing.T) {
	code, _, stderr := runCLI("validate", fixtures+"does_not_exist.yaml")
	if code != 1 || !strings.Contains(stderr, "does_not_exist.yaml") {
		t.Fatalf("exit %d, stderr: %s", code, stderr)
	}
}

func TestUsageErrors(t *testing.T) {
	for _, args := range [][]string{{}, {"validate"}, {"validate", "a", "b"}, {"frobnicate"}} {
		if code, _, stderr := runCLI(args...); code != 2 || !strings.Contains(stderr, "usage") {
			t.Errorf("%q: exit %d, stderr: %s", args, code, stderr)
		}
	}
	if code, stdout, _ := runCLI("help"); code != 0 || !strings.Contains(stdout, "validate") {
		t.Errorf("help: exit %d, stdout: %s", code, stdout)
	}
}

// Test binaries carry no version-control stamp, so microbench must refuse
// to write results rather than record an unknown commit.
func TestMicrobenchRefusesUnstampedBinary(t *testing.T) {
	code, _, stderr := runCLI("microbench", "-results", t.TempDir())
	if code != 1 || !strings.Contains(stderr, "version-control stamp") {
		t.Fatalf("exit %d, stderr: %s", code, stderr)
	}
}
