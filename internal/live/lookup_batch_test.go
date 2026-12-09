package live

import (
	"context"
	"testing"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func TestBatchedRequestRoutesToTheWorkerHoldingItsPrefix(t *testing.T) {
	c := startClusterBatching(t, true)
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
	// One shard: the three segments went in one call.
	st, err := Query(context.Background(), c.router.Loop(), c.router.router.Stats)
	if err != nil {
		t.Fatal(err)
	}
	if st.LookupsSent != 1 || st.SegmentsSent != 3 || c.router.LookupErrors.Load() != 0 {
		t.Fatalf("router sent %d calls carrying %d segments, %d errors; want 1, 3, 0", st.LookupsSent, st.SegmentsSent, c.router.LookupErrors.Load())
	}
	rs, err := Query(context.Background(), c.index.Loop(), c.replica.Stats)
	if err != nil {
		t.Fatal(err)
	}
	if rs.Lookups != 1 || rs.LookupSegments != 3 {
		t.Fatalf("replica answered %d calls, %d segments; want 1 and 3", rs.Lookups, rs.LookupSegments)
	}
}

func TestBatchLookupUnderAnotherShardMapNamesTheServersEpoch(t *testing.T) {
	c := startCluster(t)
	k := keys.DeriveChain(testNS.ID(), bs, tokens(0, bs))[0]
	_, err := cairnv1.NewIndexServiceClient(c.iconn).LongestPrefixBatch(context.Background(),
		&cairnv1.LongestPrefixBatchRequest{NamespaceId: uint64(testNS.ID()), MapEpoch: 2,
			Segments: []*cairnv1.LongestPrefixBatchRequest_Segment{{Keys: [][]byte{k[:]}}}})
	if epoch, ok := servedEpoch(err); !ok || epoch != 1 {
		t.Fatalf("batch lookup at epoch 2 against a replica at 1: %v", err)
	}
}

func TestBatchWireConversionsRoundTripAndCheckTheAnswer(t *testing.T) {
	ks := keys.DeriveChain(testNS.ID(), bs, tokens(0, 5*bs))
	b := &sm.LookupBatchRequest{ID: 7, Namespace: testNS.ID(), MapEpoch: 3,
		Segments: []sm.LookupSegment{{Keys: ks[0:2], FirstDepth: 0}, {Keys: ks[4:5], FirstDepth: 4}}}
	back, err := lookupBatchFromWire(lookupBatchToWire(b), 7)
	if err != nil {
		t.Fatal(err)
	}
	if back.ID != 7 || back.Namespace != b.Namespace || back.MapEpoch != 3 || len(back.Segments) != 2 ||
		back.Segments[1].FirstDepth != 4 || back.Segments[1].Keys[0] != ks[4] || back.Segments[0].Keys[1] != ks[1] {
		t.Fatalf("round trip %+v", back)
	}
	r := &sm.LookupBatchResponse{ID: 7, ServedMapEpoch: 3,
		Matches: [][]sm.WorkerMatch{{{Worker: 1, WorkerEpoch: 2, Matched: 2}}, nil}}
	got, err := lookupBatchResponseFromWire(lookupBatchResponseToWire(r), b)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Matches) != 2 || len(got.Matches[0]) != 1 || got.Matches[0][0] != r.Matches[0][0] || len(got.Matches[1]) != 0 {
		t.Fatalf("response round trip %+v", got)
	}
	// An answer must cover every segment asked about, each within its keys.
	short := lookupBatchResponseToWire(&sm.LookupBatchResponse{ServedMapEpoch: 3, Matches: r.Matches[:1]})
	if _, err := lookupBatchResponseFromWire(short, b); err == nil {
		t.Fatal("an answer to one segment of two was accepted")
	}
	over := lookupBatchResponseToWire(&sm.LookupBatchResponse{ServedMapEpoch: 3,
		Matches: [][]sm.WorkerMatch{nil, {{Worker: 1, Matched: 2}}}})
	if _, err := lookupBatchResponseFromWire(over, b); err == nil {
		t.Fatal("a match of 2 keys in a segment of 1 was accepted")
	}
}
