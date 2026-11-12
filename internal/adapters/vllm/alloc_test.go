package vllm

import (
	"bytes"
	"runtime"
	"strings"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// claimsHugeFrame is a recording message whose first frame's bin32 header
// claims 0xF0000000 bytes, followed by one byte of data.
var claimsHugeFrame = []byte{0x93, 0xc6, 0xf0, 0x00, 0x00, 0x00, 0x00}

// claimsHugeHash returns a valid batch payload in which one block hash's
// bin header is rewritten to claim 0xF0000000 bytes; the payload then ends.
func claimsHugeHash(t testing.TB) []byte {
	t.Helper()
	e := storedMap()
	e["block_hashes"] = []any{[]byte("ABCDEFGH")}
	b, err := msgpack.Marshal([]any{1.0, []any{e}})
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(b, append([]byte{0xc4, 0x08}, "ABCDEFGH"...))
	if i < 0 {
		t.Fatal("no bin8 hash in the encoded batch")
	}
	return append(b[:i:i], 0xc6, 0xf0, 0x00, 0x00, 0x00, 'A')
}

// allocated returns the bytes f allocates.
func allocated(f func()) uint64 {
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	f()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// A length a header claims is not trusted: a few bytes claiming gigabytes
// fail without allocating for them.
func TestClaimedLengthsDoNotDriveAllocation(t *testing.T) {
	const limit = 1 << 20
	var err error
	if n := allocated(func() { _, err = ReadRecording(bytes.NewReader(claimsHugeFrame)) }); err == nil || n > limit {
		t.Errorf("recording frame claiming 0xF0000000 bytes: error %v, allocated %d bytes", err, n)
	}
	payload := claimsHugeHash(t)
	if n := allocated(func() { _, _, err = Decode(payload) }); err == nil || !strings.Contains(err.Error(), "bytes left") || n > limit {
		t.Errorf("hash claiming 0xF0000000 bytes: error %v, allocated %d bytes", err, n)
	}
}

func TestRecordingFrameLimits(t *testing.T) {
	over := []byte{0x93, 0xc6, 0, 0, 0, 0}
	n := MaxRecordedFrame + 1
	over[2], over[3], over[4], over[5] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	if _, err := ReadRecording(bytes.NewReader(over)); err == nil || !strings.Contains(err.Error(), "longer than") {
		t.Errorf("frame over the limit: error %v", err)
	}
	// A frame longer than one read piece still comes back whole.
	big := bytes.Repeat([]byte("0123456789abcdef"), 200<<10/16)
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	seq := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	payload, err := msgpack.Marshal([]any{1.0, []any{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode([]any{big, seq, payload}); err != nil {
		t.Fatal(err)
	}
	msgs, err := ReadRecording(&buf)
	if err != nil || len(msgs) != 1 || !bytes.Equal(msgs[0].Topic, big) || !bytes.Equal(msgs[0].Payload, payload) {
		t.Fatalf("200 KB frame: %d messages, error %v", len(msgs), err)
	}
}
