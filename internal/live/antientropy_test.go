package live

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func TestAntiEntropyMessagesRoundTrip(t *testing.T) {
	ks := keys.DeriveChain(testNS.ID(), bs, tokens(0, 2*bs))
	id := sm.StreamID{Worker: 4, WorkerEpoch: 2, Shard: 1, MapEpoch: 3}
	var d digest.Digest
	d.Add(ks[0], 1)
	o := &sm.DigestOffer{Stream: id, OpVersion: 9, HighSeq: 5, Buckets: &d}
	req, err := ingestToWire(o)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ingestFromWire(req)
	if g, ok := got.(*sm.DigestOffer); err != nil || !ok || g.Stream != id || g.HighSeq != 5 || *g.Buckets != d {
		t.Fatalf("offer round trip: %+v, %v", got, err)
	}
	s := &sm.Snapshot{Stream: id, OpVersion: 9, HighSeq: 5, Buckets: []uint32{3},
		Mutations: []sm.Mutation{{Key: ks[1], Namespace: testNS.ID(), Depth: 1, OpVersion: 9, Op: sm.OpPut}}}
	req, _ = ingestToWire(s)
	got, err = ingestFromWire(req)
	if g, ok := got.(*sm.Snapshot); err != nil || !ok || g.Stream != id || len(g.Mutations) != 1 || g.Mutations[0] != s.Mutations[0] {
		t.Fatalf("snapshot round trip: %+v, %v", got, err)
	}
	r := &sm.SnapshotRequest{Stream: id, HighSeq: 5, Buckets: []uint32{3, 200}}
	back, err := snapshotRequestFromWire(snapshotRequestToWire(r))
	if err != nil || back.Stream != id || back.HighSeq != 5 || len(back.Buckets) != 2 {
		t.Fatalf("request round trip: %+v, %v", back, err)
	}
	if _, err := ingestFromWire(&cairnv1.IngestRequest{}); err == nil {
		t.Fatal("an empty ingest request was accepted")
	}
	if _, err := snapshotRequestFromWire(&cairnv1.SnapshotRequest{Buckets: []uint32{256}}); err == nil {
		t.Fatal("bucket 256 accepted")
	}
	if _, err := offerFromWire(&cairnv1.DigestOffer{Buckets: make([]uint64, 3)}); err == nil {
		t.Fatal("a digest of 3 buckets accepted")
	}
}

// A replica that restarts comes back empty and knows nothing of the
// workers; the agents' periodic digest offers rebuild it over the same
// streams that carry mutations.
func TestReplicaRestartRebuildsFromAgents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := NewClock()
	type replica struct {
		rep  *index.Replica
		srv  *IndexServer
		conn *grpc.ClientConn
		stop func()
	}
	start := func() replica {
		rep := index.NewReplica(index.Config{Shard: 0, MapEpoch: 1, ReorderWindow: 64, ReplayRetry: 50 * time.Millisecond, TombstoneGrace: time.Second})
		srv := NewIndexServer(rep, clock)
		sctx, stop := context.WithCancel(ctx)
		go srv.Run(sctx)
		var gs *grpc.Server
		conn := serve(t, func(s *grpc.Server) { gs = s; cairnv1.RegisterIndexServiceServer(s, srv) })
		return replica{rep, srv, conn, func() { gs.Stop(); stop() }}
	}
	first := start()
	var current atomic.Pointer[grpc.ClientConn]
	current.Store(first.conn)
	clients := func(sm.NodeID) (cairnv1.IndexServiceClient, error) {
		return cairnv1.NewIndexServiceClient(current.Load()), nil
	}
	a := agent.New(agent.Config{Worker: 1, WorkerEpoch: 1, Namespace: testNS, SegmentLen: 2, Map: shardmap.Single(1, "replica-0-0"),
		MaxBatch: 64, BatchDelay: time.Millisecond, ReplayBuffer: 1024, RetransmitAfter: 100 * time.Millisecond,
		AntiEntropyEvery: 100 * time.Millisecond})
	host := NewAgentHost(a, clock, clients, nil, nil, "", slog.New(slog.DiscardHandler))
	go host.Run(ctx)
	if err := host.OnEngineEvent(ctx, agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: []uint64{1, 2, 3, 4},
		TokenIDs: tokens(0, 4*bs), BlockSize: bs}); err != nil {
		t.Fatal(err)
	}
	// liveKeys reads the replica on its own loop, never concurrently with it.
	liveKeys := func(r replica) int {
		n, err := Query(ctx, r.srv.Loop(), func() int { return len(r.rep.LiveKeys(1)) })
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	waitKeys := func(r replica, want int) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if liveKeys(r) == want {
				return
			}
		}
		t.Fatalf("replica never held %d live keys", want)
	}
	waitKeys(first, 4)

	// The replica restarts empty behind the same name.
	first.stop()
	second := start()
	defer second.stop()
	current.Store(second.conn)
	waitKeys(second, 4)
	check, err := Query(ctx, second.srv.Loop(), second.rep.CheckDigests)
	if err != nil {
		t.Fatal(err)
	}
	if check != nil {
		t.Fatal(check)
	}
}
