package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func TestShardMapForNamesAndAddressesEveryReplica(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Router.Policy = "cairn" // the fixture's full_replica keeps its index in the routers
	smap, err := shardMapFor(cfg, 3, "replica-{shard}-{replica}.cairn:7000")
	if err != nil {
		t.Fatal(err)
	}
	// Three replicas per shard, but five for hot shard 2.
	if smap.Map.Epoch() != 3 || len(smap.Map.Shards()) != 4 || smap.Map.VNodes() != 32 || len(smap.Addrs) != 14 {
		t.Fatalf("epoch %d, %d shards, %d vnodes, %d addresses", smap.Map.Epoch(), len(smap.Map.Shards()), smap.Map.VNodes(), len(smap.Addrs))
	}
	if r := smap.Map.Shards()[2].Replicas[4]; r != "replica-2-4" || smap.Addrs[r] != "replica-2-4.cairn:7000" {
		t.Fatalf("shard 2 replica 4 is %q at %q", r, smap.Addrs[r])
	}
	if n := len(smap.Map.Shards()[3].Replicas); n != 3 {
		t.Fatalf("shard 3 has %d replicas, want 3", n)
	}
	if _, err := shardMapFor(cfg, 1, "replica-{shard}:7000"); err == nil {
		t.Fatal("a template without {replica} would give two replicas one address")
	}
}

func TestUsageErrorsExitTwo(t *testing.T) {
	for _, args := range [][]string{nil, {"bogus"}, {"shardmap"}, {"shardmap", "publish"}, {"status", "extra"},
		{"route"}, {"route", "-config", "x.yaml"}, {"route", "-tokens", "1,2"}} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), args, strings.NewReader(""), &out, &errb); code != 2 {
			t.Errorf("cairnctl %s exited %d, want 2", strings.Join(args, " "), code)
		}
	}
}

func TestExplicitAddressesFollowShardThenReplicaOrder(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml") // 4 shards x 3 replicas, shard 2 has 5
	if err != nil {
		t.Fatal(err)
	}
	cfg.Router.Policy = "cairn"
	var addrs []string
	for i := range 14 {
		addrs = append(addrs, fmt.Sprintf("node%02d:7000", i))
	}
	smap, err := shardMapAt(cfg, 1, addrs)
	if err != nil {
		t.Fatal(err)
	}
	// Shards 0 and 1 take addresses 0-5, shard 2 takes 6-10, shard 3 11-13.
	for node, want := range map[sm.NodeID]string{"replica-2-1": "node07:7000", "replica-2-4": "node10:7000", "replica-3-0": "node11:7000"} {
		if a := smap.Addrs[node]; a != want {
			t.Errorf("%s at %q, want %s", node, a, want)
		}
	}
	if _, err := shardMapAt(cfg, 1, addrs[:13]); err == nil {
		t.Fatal("13 addresses for 14 replicas accepted")
	}
}

// A full-replica deployment's index is its routers: one shard whose
// replicas are router-1 to router-R, at the addresses given in order.
func TestFullReplicaMapIsTheRouters(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml") // policy full_replica, 3 routers
	if err != nil {
		t.Fatal(err)
	}
	smap, err := shardMapAt(cfg, 2, []string{"h1:7100", "h2:7100", "h3:7100"})
	if err != nil {
		t.Fatal(err)
	}
	shards := smap.Map.Shards()
	if len(shards) != 1 || len(shards[0].Replicas) != 3 || shards[0].Replicas[2] != "router-3" || smap.Addrs["router-3"] != "h3:7100" {
		t.Fatalf("shards %+v, addresses %v", shards, smap.Addrs)
	}
	if _, err := shardMapFor(cfg, 2, "replica-{shard}-{replica}:7000"); err == nil {
		t.Fatal("a replica address template accepted for a full-replica deployment")
	}
	if _, err := shardMapAt(cfg, 2, []string{"h1:7100"}); err == nil {
		t.Fatal("one address for three routers accepted")
	}
}

func TestParseTokensReadsEveryForm(t *testing.T) {
	for text, want := range map[string]string{
		"1,2,3":                          "[1 2 3]",
		" 7 8\n9 ":                       "[7 8 9]",
		"[4, 5]":                         "[4 5]",
		`{"count": 2, "tokens": [6, 7]}`: "[6 7]",
		"4294967295":                     "[4294967295]",
	} {
		got, err := parseTokens(text)
		if err != nil || fmt.Sprint(got) != want {
			t.Errorf("parseTokens(%q) = %v, %v; want %s", text, got, err, want)
		}
	}
	for _, text := range []string{"", " ", "1,x", "-1", "4294967296", "[-1]", `{"count": 2}`, "[]", `{"tokens": []}`} {
		if got, err := parseTokens(text); err == nil {
			t.Errorf("parseTokens(%q) = %v, want an error", text, got)
		}
	}
}

// fakeRouter answers Route with a fixed decision and keeps the request.
// fakeRouter answers every route with worker 3; got is the last request.
// The replay calls it from many goroutines, as it would a real client.
type fakeRouter struct {
	cairnv1.RouterServiceClient
	mu  sync.Mutex
	got *cairnv1.RouteRequest
}

func (f *fakeRouter) Route(_ context.Context, in *cairnv1.RouteRequest, _ ...grpc.CallOption) (*cairnv1.RouteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = in
	return &cairnv1.RouteResponse{WorkerId: 3, ClaimedBlocks: 2, NewPrefillTokens: 5, SegmentsQueried: 1, LookupNs: 1500}, nil
}

func TestRouteAsksInTheConfiguredNamespace(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeRouter{}
	toks := make([]uint32, 37)
	out, err := routeOnce(context.Background(), f, cfg, toks, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ns := setup.Namespace(cfg)
	if f.got.GetNamespaceId() != uint64(ns.ID()) || len(f.got.GetTokens()) != 37 {
		t.Fatalf("asked namespace %d with %d tokens, want %d with 37", f.got.GetNamespaceId(), len(f.got.GetTokens()), ns.ID())
	}
	var d routeDecision
	if err := json.Unmarshal(out, &d); err != nil {
		t.Fatalf("output %q: %v", out, err)
	}
	want := routeDecision{NamespaceID: uint64(ns.ID()), BlockSize: ns.BlockSize, Tokens: 37, WorkerID: 3, ClaimedBlocks: 2,
		NewPrefillTokens: 5, SegmentsQueried: 1, LookupNs: 1500}
	if d != want || !strings.HasSuffix(string(out), "}\n") {
		t.Fatalf("decision %+v (%q), want %+v", d, out, want)
	}
}
