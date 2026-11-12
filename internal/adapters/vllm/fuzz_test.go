package vllm

import (
	"bytes"
	"os"
	"slices"
	"testing"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Whatever bytes arrive as a payload, decoding either fails or yields a
// batch that the translator and the agent take without panicking, and
// decoding the same bytes twice gives the same result.
func FuzzDecode(f *testing.F) {
	data, err := os.ReadFile(syntheticFixture)
	if err != nil {
		f.Fatal(err)
	}
	msgs, err := ReadRecording(bytesReader(data))
	if err != nil {
		f.Fatal(err)
	}
	for _, m := range msgs {
		f.Add(m.Payload)
	}
	f.Add(claimsHugeHash(f))
	f.Fuzz(func(t *testing.T, payload []byte) {
		b, unknown, err := Decode(payload)
		b2, unknown2, err2 := Decode(payload)
		if (err == nil) != (err2 == nil) || !slices.Equal(unknown, unknown2) {
			t.Fatalf("decoding is not deterministic: %v / %v", err, err2)
		}
		if err != nil {
			return
		}
		if len(b.Events) != len(b2.Events) {
			t.Fatalf("decoding is not deterministic: %d / %d events", len(b.Events), len(b2.Events))
		}
		a := newAgent()
		for _, ev := range NewTranslator(testNS.BlockSize).Translate(b) {
			a.OnEngineEvent(sm.Time(1), ev)
		}
	})
}

// Whatever bytes a recording holds, reading it fails or yields messages.
func FuzzReadRecording(f *testing.F) {
	data, err := os.ReadFile(syntheticFixture)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add(data[:len(data)/2])
	f.Add(claimsHugeFrame)
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = ReadRecording(bytesReader(data))
	})
}

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
