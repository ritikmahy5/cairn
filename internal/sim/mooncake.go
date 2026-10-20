package sim

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// MooncakeBlockTokens is the number of tokens each hash_id stands for in
// the published Mooncake traces.
const MooncakeBlockTokens = 512

type mooncakeRecord struct {
	Timestamp    *int64   `json:"timestamp"` // milliseconds since the trace start
	InputLength  *int     `json:"input_length"`
	OutputLength *int     `json:"output_length"`
	HashIDs      []uint64 `json:"hash_ids"`
}

// MooncakeStats summarizes a replayed trace.
type MooncakeStats struct {
	Records int
	// PrefixViolations counts hash ids seen at a different position, or
	// after a different predecessor, than their first occurrence. The
	// expansion assumes ids are chained (an id fixes its whole prefix); a
	// non-zero count means the trace breaks that assumption.
	PrefixViolations int
}

type idPlace struct {
	pos  int
	pred uint64 // predecessor id, or the id itself at position 0
}

// Mooncake replays a Mooncake trace (JSON Lines of timestamp, input_length,
// output_length and hash_ids). Each hash_id stands for 512 tokens of fixed
// synthetic content, so two requests share tokens exactly where they share
// ids; the last id of a record contributes only as many of its tokens as
// the record's length leaves. Output tokens are unique to each request.
type Mooncake struct {
	scanner   *bufio.Scanner
	timeScale float64
	duration  time.Duration
	blockSize int
	ns        keys.NamespaceID
	line      int
	lastTS    int64
	places    map[uint64]idPlace
	stats     MooncakeStats
	err       error
}

// NewMooncake reads a trace from r. timeScale multiplies the trace's
// timestamps; records after duration are not replayed.
func NewMooncake(r io.Reader, timeScale float64, duration time.Duration, blockSize int, ns keys.NamespaceID) *Mooncake {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 1<<20), 64<<20)
	return &Mooncake{scanner: s, timeScale: timeScale, duration: duration, blockSize: blockSize, ns: ns,
		places: map[uint64]idPlace{}, lastTS: -1}
}

// Stats returns what has been read so far.
func (m *Mooncake) Stats() MooncakeStats { return m.stats }

// Err returns the first error that stopped the replay.
func (m *Mooncake) Err() error { return m.err }

func (m *Mooncake) fail(format string, args ...any) (*Request, bool) {
	m.err = fmt.Errorf("mooncake trace line %d: %s", m.line, fmt.Sprintf(format, args...))
	return nil, false
}

// Next returns the next request of the trace.
func (m *Mooncake) Next() (*Request, bool) {
	if m.err != nil || !m.scanner.Scan() {
		if m.err == nil {
			m.err = m.scanner.Err()
		}
		return nil, false
	}
	m.line++
	var rec mooncakeRecord
	dec := json.NewDecoder(bytes.NewReader(m.scanner.Bytes()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return m.fail("%v", err)
	}
	switch {
	case rec.Timestamp == nil || rec.InputLength == nil || rec.OutputLength == nil || rec.HashIDs == nil:
		return m.fail("missing field: every record needs timestamp, input_length, output_length and hash_ids")
	case *rec.InputLength < 1 || *rec.OutputLength < 0:
		return m.fail("input_length %d, output_length %d out of range", *rec.InputLength, *rec.OutputLength)
	case len(rec.HashIDs) != (*rec.InputLength+MooncakeBlockTokens-1)/MooncakeBlockTokens:
		return m.fail("%d hash_ids for %d input tokens, want one per %d tokens", len(rec.HashIDs), *rec.InputLength, MooncakeBlockTokens)
	case *rec.Timestamp < m.lastTS:
		return m.fail("timestamp %d goes back from %d", *rec.Timestamp, m.lastTS)
	}
	m.lastTS = *rec.Timestamp
	at := sm.Time(float64(*rec.Timestamp) * float64(time.Millisecond) * m.timeScale)
	if at > sm.Time(m.duration) {
		return nil, false
	}
	m.stats.Records++
	m.checkPrefix(rec.HashIDs)

	prompt := make([]uint32, 0, *rec.InputLength)
	for i, h := range rec.HashIDs {
		n := MooncakeBlockTokens
		if i == len(rec.HashIDs)-1 {
			n = *rec.InputLength - MooncakeBlockTokens*i
		}
		prompt = appendTokens(prompt, n, "cairn/mooncake/tokens/v1", h)
	}
	output := appendTokens(make([]uint32, 0, *rec.OutputLength), *rec.OutputLength, "cairn/mooncake/output/v1", uint64(m.line))
	return &Request{
		ID: uint64(m.line), Arrival: at, Prompt: prompt, Output: output,
		Keys: keys.DeriveChain(m.ns, uint32(m.blockSize), prompt),
	}, true
}

// checkPrefix records each id's position and predecessor and counts
// disagreements with earlier records.
func (m *Mooncake) checkPrefix(ids []uint64) {
	for i, h := range ids {
		pred := h
		if i > 0 {
			pred = ids[i-1]
		}
		p, seen := m.places[h]
		if !seen {
			m.places[h] = idPlace{pos: i, pred: pred}
			continue
		}
		if p.pos != i || p.pred != pred {
			m.stats.PrefixViolations++
		}
	}
}
