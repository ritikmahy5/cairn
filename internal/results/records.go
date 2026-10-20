package results

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// RequestRecord is the per-request record of a run. Times are nanoseconds:
// virtual time in simulation runs, monotonic time in live runs (the
// manifest's mode says which).
type RequestRecord struct {
	Req              uint64 `json:"req"`
	ArriveNs         int64  `json:"arrive_ns"`
	DecideNs         int64  `json:"decide_ns"`
	StartNs          int64  `json:"start_ns"`
	FirstTokenNs     int64  `json:"first_token_ns"`
	DoneNs           int64  `json:"done_ns"`
	Policy           string `json:"policy"`
	Router           string `json:"router"`
	Worker           uint32 `json:"worker"`
	InputTokens      int    `json:"input_tokens"`
	FullBlocks       int    `json:"full_blocks"`
	ClaimedBlocks    int    `json:"claimed_blocks"`
	TrueBlocks       int    `json:"true_blocks"`
	OracleBlocks     int    `json:"oracle_blocks"`
	SegmentsQueried  int    `json:"segments_queried"`
	SegmentsFailed   int    `json:"segments_failed"`
	Hedged           int    `json:"hedged"`
	LookupNs         int64  `json:"lookup_ns"`
	DeadWorkerChosen bool   `json:"dead_worker_chosen"`
}

// Sink receives request records as a run completes them.
type Sink interface {
	Write(RequestRecord) error
}

// RecordWriter writes records as gzipped JSON Lines.
type RecordWriter struct {
	f   *os.File
	gz  *gzip.Writer
	buf *bufio.Writer
	enc *json.Encoder
}

// CreateRecords creates name (for example requests.jsonl.gz) in the run
// directory.
func (r *Run) CreateRecords(name string) (*RecordWriter, error) {
	f, err := os.OpenFile(filepath.Join(r.dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("results: %w", err)
	}
	gz := gzip.NewWriter(f)
	buf := bufio.NewWriterSize(gz, 1<<16)
	return &RecordWriter{f: f, gz: gz, buf: buf, enc: json.NewEncoder(buf)}, nil
}

// Write implements Sink.
func (w *RecordWriter) Write(rec RequestRecord) error { return w.enc.Encode(rec) }

// WriteValue writes any JSON value as one line, for other JSON Lines files
// such as the time series.
func (w *RecordWriter) WriteValue(v any) error { return w.enc.Encode(v) }

// Close flushes and closes the file.
func (w *RecordWriter) Close() error {
	if err := w.buf.Flush(); err != nil {
		_ = w.f.Close()
		return fmt.Errorf("results: %w", err)
	}
	if err := w.gz.Close(); err != nil {
		_ = w.f.Close()
		return fmt.Errorf("results: %w", err)
	}
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("results: %w", err)
	}
	return nil
}

// Invariant is the outcome of one invariant check.
type Invariant struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}
