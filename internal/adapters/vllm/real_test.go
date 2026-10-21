package vllm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/shardmap"
)

// Recordings of a real vLLM (scripts/record_vllm_events.py) are kept as
// testdata/real_vllm_<date>_<model>.msgpack with a JSON sidecar. Every batch
// must decode; fields the decoder does not know are reported once each, and
// the agent must be able to follow the whole stream. CAIRN_VLLM_RECORDINGS
// replaces the pattern, to check a recording before adding it to testdata.
func TestRealRecordingsDecode(t *testing.T) {
	pattern := "../../../testdata/real_vllm_*.msgpack"
	if p := os.Getenv("CAIRN_VLLM_RECORDINGS"); p != "" {
		pattern = p
	}
	paths, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Skip("no recording of a real vLLM in testdata yet (scripts/record_vllm_events.py writes one)")
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			var meta struct {
				VLLMVersion string `json:"vllm_version"`
				Replayed    int    `json:"replayed"`
				Published   int    `json:"published"`
			}
			data, err := os.ReadFile(path + ".json")
			if err != nil {
				t.Fatalf("sidecar: %v", err)
			}
			if err := json.Unmarshal(data, &meta); err != nil {
				t.Fatalf("sidecar: %v", err)
			}
			msgs := loadFixture(t, path)
			if len(msgs) != meta.Replayed+meta.Published {
				t.Fatalf("%d messages, sidecar says %d replayed + %d live", len(msgs), meta.Replayed, meta.Published)
			}
			unknown := map[string]bool{}
			bs := blockSizeOf(t, msgs)
			ns := testNS
			ns.BlockSize = bs
			a := agent.New(agent.Config{Worker: 1, WorkerEpoch: 1, Namespace: ns, SegmentLen: 4, Map: shardmap.Single(1, "replica"),
				MaxBatch: 64, BatchDelay: time.Millisecond, ReplayBuffer: 16, RetransmitAfter: time.Second})
			tr := NewTranslator(bs)
			// Feed the recording as the subscriber would have seen it: the
			// first live message asks for the history, which is the
			// recording's replayed part, then the rest of the live part.
			stream := NewStream()
			handle := func(ds []Delivery) {
				for _, d := range ds {
					evs, unk, err := tr.Feed(d)
					if err != nil {
						t.Fatalf("batch %d: %v", d.Seq, err)
					}
					for _, u := range unk {
						if !unknown[u] {
							unknown[u] = true
							t.Logf("vLLM %s sends %s, which the decoder does not know", meta.VLLMVersion, u)
						}
					}
					for _, ev := range evs {
						a.OnEngineEvent(0, ev)
					}
				}
			}
			live := msgs[meta.Replayed:]
			if len(live) > 0 {
				out, _, _ := stream.Published(live[0])
				handle(out)
				for _, m := range msgs[:meta.Replayed] {
					handle(stream.Replayed(m))
				}
				out, _, _ = stream.ReplayDone()
				handle(out)
				for _, m := range live[1:] {
					out, _, _ := stream.Published(m)
					handle(out)
				}
			}
			if st := stream.Stats(); st.Restarts != 0 {
				t.Errorf("stream saw %d engine restarts in one recording: %+v", st.Restarts, st)
			}
			t.Logf("vLLM %s: %d messages; translator %+v; agent %+v", meta.VLLMVersion, len(msgs), tr.Stats(), a.Stats())
			if s := a.Stats(); s.InvalidEvents != 0 || s.UnknownParent != 0 || s.UnknownBlock != 0 || s.EventGaps != 0 {
				t.Fatalf("agent could not follow the recording: %+v", s)
			}
		})
	}
}

// blockSizeOf returns the block size of the recording's first full store.
func blockSizeOf(t *testing.T, msgs []Message) uint32 {
	t.Helper()
	for _, m := range msgs {
		b, _, err := Decode(m.Payload)
		if err != nil {
			continue
		}
		for _, e := range b.Events {
			if e.Type == BlockStored && len(e.BlockHashes) > 0 && len(e.TokenIDs) == len(e.BlockHashes)*int(e.BlockSize) {
				return e.BlockSize
			}
		}
	}
	t.Fatal("recording has no full block store")
	return 0
}
