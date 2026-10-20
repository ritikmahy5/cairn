// Package results writes experiment run directories.
//
// Every run gets its own directory, results/<experiment>/<run-id>/, holding a
// manifest that records where the numbers came from (commit, dirty flag,
// toolchain, host, seed), the resolved configuration, raw records and a
// summary computed by code. A directory is never rewritten: the summary is
// written last, and a run whose summary exists is complete. A run built from
// a modified source tree is marked dirty and must not be cited.
package results

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"time"
)

// SchemaVersion is the version of the run-directory format.
const SchemaVersion = 1

// Manifest records the provenance of one run.
type Manifest struct {
	SchemaVersion       int          `json:"schema_version"`
	RunID               string       `json:"run_id"`
	Experiment          string       `json:"experiment"`
	Mode                string       `json:"mode"`
	Seed                uint64       `json:"seed"`
	GitCommit           string       `json:"git_commit"`
	GitDirty            bool         `json:"git_dirty"`
	GoVersion           string       `json:"go_version"`
	Host                Host         `json:"host"`
	StartedAt           string       `json:"started_at"`
	FinishedAt          string       `json:"finished_at"`
	Workload            WorkloadInfo `json:"workload"`
	CostModelProvenance string       `json:"cost_model_provenance"`
	Notes               string       `json:"notes"`
}

// WorkloadInfo identifies the workload a run replayed.
type WorkloadInfo struct {
	Kind   string `json:"kind"`
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// Build is the provenance of the running binary.
type Build struct {
	Commit    string
	Dirty     bool
	GoVersion string
}

// ReadBuild returns the commit and dirty flag the Go toolchain stamped into
// the running binary. It fails if the binary carries no VCS stamp (for
// example when built outside the repository or with -buildvcs=false): an
// unstamped binary cannot say which code produced a result.
func ReadBuild() (Build, error) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Build{}, errors.New("results: binary has no build information")
	}
	b := Build{GoVersion: info.GoVersion}
	var modified string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			b.Commit = s.Value
		case "vcs.modified":
			modified = s.Value
		}
	}
	if b.Commit == "" && stampCommit != "" {
		// Built outside a checkout (a container image built from an
		// exported commit), which the build stamped instead.
		b.Commit, modified = stampCommit, stampModified
	}
	if !commitPattern.MatchString(b.Commit) || (modified != "true" && modified != "false") {
		return Build{}, errors.New("results: binary has no version-control stamp; build it inside the repository with `make build`")
	}
	b.Dirty = modified == "true"
	return b, nil
}

// Set with -ldflags -X by builds that have no repository to stamp from.
var (
	stampCommit   string
	stampModified string
)

// RunID returns "<UTC yyyymmddThhmmssZ>-<short commit>-<seed>". Points of
// one sweep add "-<n>", their 1-based position, because they can share a
// seed and a start second.
func RunID(started time.Time, commit string, seed uint64) string {
	short := commit
	if len(short) > 7 {
		short = short[:7]
	}
	return fmt.Sprintf("%s-%s-%d", started.UTC().Format("20060102T150405Z"), short, seed)
}

// ConfigTag returns the run-id component that names a run's resolved
// configuration: the first 6 hex digits of its SHA-256. Runs of different
// configurations started in the same second with the same seed (parallel
// runs of one experiment) then still get different ids.
func ConfigTag(resolved []byte) string {
	sum := sha256.Sum256(resolved)
	return hex.EncodeToString(sum[:3])
}

var experimentName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// Run is a run directory being written.
type Run struct {
	dir      string
	manifest Manifest
}

// Create makes results/<experiment>/<run-id>/ under root. It fails if the
// directory already exists, so a run never overwrites another.
func Create(root string, m Manifest) (*Run, error) {
	if !experimentName.MatchString(m.Experiment) || m.RunID == "" {
		return nil, fmt.Errorf("results: invalid experiment %q or empty run id", m.Experiment)
	}
	m.SchemaVersion = SchemaVersion
	parent := filepath.Join(root, m.Experiment)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, fmt.Errorf("results: %w", err)
	}
	dir := filepath.Join(parent, m.RunID)
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, fmt.Errorf("results: create run directory: %w", err)
	}
	r := &Run{dir: dir, manifest: m}
	if err := r.WriteJSON("manifest.json", m); err != nil {
		return nil, err
	}
	return r, nil
}

// Dir returns the run directory.
func (r *Run) Dir() string { return r.dir }

// Manifest returns the manifest as written so far.
func (r *Run) Manifest() Manifest { return r.manifest }

// WriteFile writes one file of the run directory; name may include
// subdirectories, which are created.
func (r *Run) WriteFile(name string, data []byte) error {
	if name == "summary.json" {
		return errors.New("results: summary.json is written only by Finish")
	}
	path := filepath.Join(r.dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("results: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("results: %w", err)
	}
	return nil
}

// WriteJSON writes v as indented JSON.
func (r *Run) WriteJSON(name string, v any) error {
	data, err := marshal(v)
	if err != nil {
		return fmt.Errorf("results: encode %s: %w", name, err)
	}
	return r.WriteFile(name, data)
}

// Finish records the finish time in the manifest and writes summary.json,
// which marks the run complete.
func (r *Run) Finish(finished time.Time, summary any) error {
	r.manifest.FinishedAt = finished.UTC().Format(time.RFC3339)
	if err := r.WriteJSON("manifest.json", r.manifest); err != nil {
		return err
	}
	data, err := marshal(summary)
	if err != nil {
		return fmt.Errorf("results: encode summary.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(r.dir, "summary.json"), data, 0o644); err != nil {
		return fmt.Errorf("results: %w", err)
	}
	return nil
}

func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// FileSHA256 returns the hex SHA-256 of a file, for recording which input a
// run read.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("results: %w", err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("results: read %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Tee is a Sink that writes every record to all of its sinks.
type Tee []Sink

// Write implements Sink.
func (t Tee) Write(r RequestRecord) error {
	for _, s := range t {
		if err := s.Write(r); err != nil {
			return err
		}
	}
	return nil
}
