//go:build docker

package live

import (
	"context"
	"os"
	"testing"
	"time"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// These tests need a real Redis; make integration-docker starts one and
// sets CAIRN_TEST_REDIS.
func testStore(t *testing.T) *SharedStore {
	t.Helper()
	addr := os.Getenv("CAIRN_TEST_REDIS")
	if addr == "" {
		t.Fatal("CAIRN_TEST_REDIS is not set; run these tests with make integration-docker")
	}
	s := NewSharedStore(addr)
	t.Cleanup(func() { _ = s.Close() })
	if err := s.rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("Redis at %s: %v", addr, err)
	}
	return s
}

func put(k keys.BlockKey, depth uint32, v uint64) sm.Mutation {
	return sm.Mutation{Key: k, Namespace: testNS.ID(), Depth: depth, OpVersion: v, Op: sm.OpPut}
}

func TestDockerSharedStoreAppliesStreamsInOrder(t *testing.T) {
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ks := keys.DeriveChain(testNS.ID(), bs, tokens(0, 4*bs))
	stream, err := s.Ingest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(w sm.WorkerID, first uint64, ms ...sm.Mutation) *cairnv1.Ack {
		t.Helper()
		b := &sm.MutationBatch{Stream: sm.StreamID{Worker: w, WorkerEpoch: 3, MapEpoch: 1}, FirstSeq: first, Mutations: ms}
		if err := stream.Send(&cairnv1.IngestRequest{Batch: batchToWire(b)}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		return resp.Ack
	}
	// Worker 1 holds all four blocks, worker 2 the first two.
	if a := send(1, 1, put(ks[0], 0, 1), put(ks[1], 1, 2), put(ks[2], 2, 3), put(ks[3], 3, 4)); a.Watermark != 4 {
		t.Fatalf("ack %+v", a)
	}
	if a := send(2, 1, put(ks[0], 0, 1), put(ks[1], 1, 2)); a.Watermark != 2 {
		t.Fatalf("ack %+v", a)
	}
	// A gap asks for a replay; a duplicate is acknowledged again, not reapplied.
	if a := send(2, 5, put(ks[3], 3, 5)); !a.NeedsReplay || a.ReplayFrom != 3 || a.Watermark != 2 {
		t.Fatalf("gap ack %+v", a)
	}
	del := sm.Mutation{Key: ks[1], Namespace: testNS.ID(), Depth: 1, OpVersion: 9, Op: sm.OpDel}
	if a := send(1, 5, del); a.Watermark != 5 {
		t.Fatalf("delete ack %+v", a)
	}
	if a := send(1, 1, put(ks[0], 0, 1)); a.Watermark != 5 || a.NeedsReplay {
		t.Fatalf("duplicate ack %+v", a)
	}

	req := &cairnv1.LongestPrefixRequest{NamespaceId: uint64(testNS.ID()), MapEpoch: 1}
	for _, k := range ks {
		req.Keys = append(req.Keys, k[:])
	}
	resp, err := s.LongestPrefix(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	got := map[uint32]uint32{}
	for _, m := range resp.Matches {
		if m.WorkerEpoch != 3 {
			t.Fatalf("match %+v has the wrong incarnation", m)
		}
		got[m.WorkerId] = m.Matched
	}
	// Worker 1 lost block 1, so only block 0 leads; worker 2 holds 0 and 1.
	if len(got) != 2 || got[1] != 1 || got[2] != 2 {
		t.Fatalf("matches %v, want worker 1: 1, worker 2: 2", got)
	}
}

// A block written by an earlier run of a worker does not extend the match
// of its current run.
func TestDockerSharedStoreMatchesOnlyTheSameIncarnation(t *testing.T) {
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ks := keys.DeriveChain(testNS.ID(), bs, tokens(0, 3*bs))
	for _, w := range []struct {
		epoch uint32
		ms    []sm.Mutation
	}{{2, []sm.Mutation{put(ks[1], 1, 1), put(ks[2], 2, 2)}}, {3, []sm.Mutation{put(ks[0], 0, 1)}}} {
		b := &sm.MutationBatch{Stream: sm.StreamID{Worker: 5, WorkerEpoch: w.epoch, MapEpoch: 1}, FirstSeq: 1, Mutations: w.ms}
		if _, err := s.apply(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	// Key 0 is held by run 3, keys 1 and 2 were overwritten by nothing:
	// they still name run 2, so worker 5 matches one block.
	req := &cairnv1.LongestPrefixRequest{NamespaceId: uint64(testNS.ID()), MapEpoch: 1}
	for _, k := range ks {
		req.Keys = append(req.Keys, k[:])
	}
	resp, err := s.LongestPrefix(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Matches) != 1 || resp.Matches[0].Matched != 1 || resp.Matches[0].WorkerEpoch != 3 {
		t.Fatalf("matches %+v, want worker 5 matching 1 block of run 3", resp.Matches)
	}
}
