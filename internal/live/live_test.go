package live

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const bs = 4

var testNS = keys.Namespace{ModelID: "live-test", BlockSize: bs}

// serve starts a gRPC server on an in-memory listener and returns a
// client connection to it.
func serve(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type cluster struct {
	clock   *Clock
	replica *index.Replica
	index   *IndexServer
	router  *RouterServer
	agent   *AgentHost
	rconn   *grpc.ClientConn
	iconn   *grpc.ClientConn
}

// startCluster runs one replica, one router and the agent of worker 1 of
// two, all in-process and connected over in-memory gRPC.
func startCluster(t *testing.T) *cluster {
	t.Helper()
	return startClusterBatching(t, false)
}

// startClusterBatching is startCluster with the router's lookups batched
// by shard, or not.
func startClusterBatching(t *testing.T, batch bool) *cluster {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &cluster{clock: NewClock()}
	m := shardmap.Single(1, "replica-0-0")
	c.replica = index.NewReplica(index.Config{Shard: 0, MapEpoch: 1, ReorderWindow: 64,
		ReplayRetry: 50 * time.Millisecond, TombstoneGrace: time.Second})
	c.index = NewIndexServer(c.replica, c.clock)
	go c.index.Run(ctx)
	c.iconn = serve(t, func(s *grpc.Server) { cairnv1.RegisterIndexServiceServer(s, c.index) })
	indexClients := func(n sm.NodeID) (cairnv1.IndexServiceClient, error) {
		if n != "replica-0-0" {
			return nil, errors.New("no such replica")
		}
		return cairnv1.NewIndexServiceClient(c.iconn), nil
	}

	rt := route.New(route.Config{Namespace: testNS, Workers: []sm.WorkerID{1, 2}, Source: route.SourceIndex,
		Policy: route.Score{Alpha: 1, Beta: 1, Epsilon: 1}, SegmentLen: 2, Parallelism: 2,
		Timeout: 500 * time.Millisecond, Map: m, HedgeQuantile: 0.95, BatchByShard: batch})
	c.router = NewRouterServer(rt, testNS.ID(), c.clock, indexClients, 500*time.Millisecond)
	go func() { _ = c.router.Run(ctx, nil) }()
	c.rconn = serve(t, func(s *grpc.Server) { cairnv1.RegisterRouterServiceServer(s, c.router) })

	a := agent.New(agent.Config{Worker: 1, WorkerEpoch: 1, Namespace: testNS, SegmentLen: 2, Map: m,
		Routers: []sm.NodeID{"router-1"}, MaxBatch: 64, BatchDelay: time.Millisecond, ReplayBuffer: 1024,
		RetransmitAfter: 200 * time.Millisecond})
	routerClients := func(sm.NodeID) (cairnv1.RouterServiceClient, error) {
		return cairnv1.NewRouterServiceClient(c.rconn), nil
	}
	c.agent = NewAgentHost(a, c.clock, indexClients, routerClients, nil, "", slog.New(slog.DiscardHandler))
	go c.agent.Run(ctx)
	return c
}

func tokens(start, n int) []uint32 {
	t := make([]uint32, n)
	for i := range t {
		t[i] = uint32(start + i)
	}
	return t
}

// store reports that worker 1 cached the blocks of prompt.
func (c *cluster) store(t *testing.T, prompt []uint32) {
	t.Helper()
	n := len(prompt) / bs
	hashes := make([]uint64, n)
	for i := range hashes {
		hashes[i] = uint64(1000 + i)
	}
	ev := agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: hashes, TokenIDs: prompt[:n*bs], BlockSize: bs}
	if err := c.agent.OnEngineEvent(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
}

func (c *cluster) waitIndexed(t *testing.T, keysWanted int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		n, err := Query(context.Background(), c.index.Loop(), func() int { k, _ := c.replica.Size(); return k })
		if err != nil {
			t.Fatal(err)
		}
		if n == keysWanted {
			return
		}
	}
	t.Fatalf("replica did not reach %d keys", keysWanted)
}

func TestRequestRoutesToTheWorkerHoldingItsPrefix(t *testing.T) {
	c := startCluster(t)
	prompt := tokens(0, 6*bs+1)
	c.store(t, prompt)
	c.waitIndexed(t, 6)

	resp, err := cairnv1.NewRouterServiceClient(c.rconn).Route(context.Background(),
		&cairnv1.RouteRequest{NamespaceId: uint64(testNS.ID()), Tokens: prompt})
	if err != nil {
		t.Fatal(err)
	}
	if resp.WorkerId != 1 || resp.ClaimedBlocks != 6 || resp.SegmentsQueried != 3 || resp.SegmentsFailed != 0 {
		t.Fatalf("decision %+v, want worker 1 claiming 6 blocks over 3 segments", resp)
	}
	// The replica acknowledged everything, so the agent holds nothing back.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		q, err := Query(context.Background(), c.agent.Loop(), c.agent.agent.Quiescent)
		if err != nil {
			t.Fatal(err)
		}
		if q {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("agent never saw its batches acknowledged")
		}
	}
}

func TestRouteRefusesAnotherNamespace(t *testing.T) {
	c := startCluster(t)
	_, err := cairnv1.NewRouterServiceClient(c.rconn).Route(context.Background(),
		&cairnv1.RouteRequest{NamespaceId: uint64(testNS.ID()) + 1, Tokens: tokens(0, 8)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("route in another namespace: %v", err)
	}
}

func TestLookupUnderAnotherShardMapNamesTheServersEpoch(t *testing.T) {
	c := startCluster(t)
	k := keys.DeriveChain(testNS.ID(), bs, tokens(0, bs))[0]
	_, err := cairnv1.NewIndexServiceClient(c.iconn).LongestPrefix(context.Background(),
		&cairnv1.LongestPrefixRequest{NamespaceId: uint64(testNS.ID()), Keys: [][]byte{k[:]}, MapEpoch: 2})
	if epoch, ok := servedEpoch(err); !ok || epoch != 1 {
		t.Fatalf("lookup at epoch 2 against a replica at 1: %v", err)
	}
}

func TestMalformedBatchEndsTheStream(t *testing.T) {
	c := startCluster(t)
	stream, err := cairnv1.NewIndexServiceClient(c.iconn).Ingest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bad := &cairnv1.MutationBatch{WorkerId: 1, WorkerEpoch: 1, MapEpoch: 1, FirstSeq: 1,
		Mutations: []*cairnv1.Mutation{{Key: []byte{1, 2, 3}, Op: cairnv1.Mutation_OP_PUT}}}
	if err := stream.Send(&cairnv1.IngestRequest{Batch: bad}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("short key: %v", err)
	}
}

func TestWireConversionsRoundTrip(t *testing.T) {
	ks := keys.DeriveChain(testNS.ID(), bs, tokens(0, 3*bs))
	b := &sm.MutationBatch{Stream: sm.StreamID{Worker: 3, WorkerEpoch: 2, Shard: 1, MapEpoch: 4}, FirstSeq: 9,
		Mutations: []sm.Mutation{{Key: ks[0], Namespace: testNS.ID(), Depth: 0, OpVersion: 5, Op: sm.OpPut, Tier: 1},
			{Key: ks[2], Namespace: testNS.ID(), Depth: 2, OpVersion: 6, Op: sm.OpDel}}}
	got, err := batchFromWire(batchToWire(b))
	if err != nil || got.Stream != b.Stream || got.FirstSeq != 9 || len(got.Mutations) != 2 ||
		got.Mutations[0] != b.Mutations[0] || got.Mutations[1] != b.Mutations[1] {
		t.Fatalf("batch round trip: %+v, %v", got, err)
	}
	a := &sm.Ack{Stream: b.Stream, Watermark: 10, NeedsReplay: true, ReplayFrom: 7}
	if got, err := ackFromWire(ackToWire(a)); err != nil || *got != *a {
		t.Fatalf("ack round trip: %+v, %v", got, err)
	}
	clock := NewClock()
	l := &sm.LoadSample{Worker: 3, WorkerEpoch: 2, At: clock.Now(), QueuedTokens: 77, Running: 2, Queued: 1, KVUsedBlocks: 40}
	if got, err := loadFromWire(loadToWire(l, clock), clock); err != nil || *got != *l {
		t.Fatalf("load round trip: %+v, %v", got, err)
	}
	for name, w := range map[string]*cairnv1.MutationBatch{
		"seq 0":       {FirstSeq: 0},
		"no op":       {FirstSeq: 1, Mutations: []*cairnv1.Mutation{{Key: ks[0][:]}}},
		"long key":    {FirstSeq: 1, Mutations: []*cairnv1.Mutation{{Key: make([]byte, 17), Op: cairnv1.Mutation_OP_PUT}}},
		"big tier":    {FirstSeq: 1, Mutations: []*cairnv1.Mutation{{Key: ks[0][:], Op: cairnv1.Mutation_OP_PUT, Tier: 256}}},
		"nil element": {FirstSeq: 1, Mutations: []*cairnv1.Mutation{nil}},
	} {
		if _, err := batchFromWire(w); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := lookupResponseFromWire(&cairnv1.LongestPrefixResponse{Matches: []*cairnv1.LongestPrefixResponse_WorkerMatch{{Matched: 3}}}, 1, 2); err == nil {
		t.Error("a match longer than the request was accepted")
	}
}
