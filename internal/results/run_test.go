package results

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestRunIDFormat(t *testing.T) {
	started := time.Date(2026, 10, 19, 21, 5, 9, 0, time.FixedZone("EDT", -4*3600))
	if got, want := RunID(started, "848f4a3bd1e2", 42), "20261020T010509Z-848f4a3-42"; got != want {
		t.Fatalf("RunID = %q, want %q", got, want)
	}
}

func TestRunDirectoryIsCreatedOnceAndFinishedWithSummary(t *testing.T) {
	root := t.TempDir()
	m := Manifest{RunID: "20261020T010509Z-848f4a3-42", Experiment: "smoke", Mode: "des", Seed: 42}
	run, err := Create(root, m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Create(root, m); err == nil {
		t.Fatal("a second Create with the same run id succeeded")
	}
	if err := run.WriteFile("summary.json", []byte("{}")); err == nil {
		t.Fatal("WriteFile wrote summary.json directly")
	}
	if _, err := os.Stat(filepath.Join(run.Dir(), "summary.json")); !os.IsNotExist(err) {
		t.Fatal("summary.json exists before Finish")
	}
	if err := run.Finish(time.Unix(100, 0), map[string]int{"requests": 3}); err != nil {
		t.Fatal(err)
	}
	var got Manifest
	data, _ := os.ReadFile(filepath.Join(run.Dir(), "manifest.json"))
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != SchemaVersion || got.FinishedAt != "1970-01-01T00:01:40Z" || got.Experiment != "smoke" {
		t.Fatalf("manifest %+v", got)
	}
	if _, err := os.Stat(filepath.Join(run.Dir(), "summary.json")); err != nil {
		t.Fatal(err)
	}
}

func TestCreateRejectsBadNames(t *testing.T) {
	for _, m := range []Manifest{{RunID: "x", Experiment: "../escape"}, {RunID: "", Experiment: "ok"}} {
		if _, err := Create(t.TempDir(), m); err == nil {
			t.Errorf("Create(%+v) succeeded", m)
		}
	}
}

func TestLocalHostDescribesThisMachine(t *testing.T) {
	h := LocalHost()
	if h.OS != runtime.GOOS || h.Arch != runtime.GOARCH || h.Cores < 1 {
		t.Fatalf("host %+v", h)
	}
}

// A binary built outside a checkout carries the commit its build stamped.
// Test binaries have no version-control information of their own, so the
// stamp is what ReadBuild finds.
func TestReadBuildUsesTheStampedCommit(t *testing.T) {
	defer func(c, m string) { stampCommit, stampModified = c, m }(stampCommit, stampModified)
	stampCommit, stampModified = "0123456789abcdef0123456789abcdef01234567", "false"
	b, err := ReadBuild()
	if err != nil || b.Commit != stampCommit || b.Dirty {
		t.Fatalf("ReadBuild() = %+v, %v", b, err)
	}
	for _, bad := range [][2]string{{"", "false"}, {"abc", "false"}, {stampCommit, ""}} {
		stampCommit, stampModified = bad[0], bad[1]
		if _, err := ReadBuild(); err == nil {
			t.Errorf("stamp %q/%q accepted", bad[0], bad[1])
		}
	}
}
