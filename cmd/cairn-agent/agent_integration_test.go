//go:build integration

package main

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/etcdtest"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// The deployed agent end to end: a stand-in vLLM publisher
// (scripts/vllm_fake_publisher.py, on libzmq through pyzmq) replays the
// synthetic recording; the agent follows the shard map in a real etcd and
// sends the resulting mutations over gRPC to an index replica served from
// this process, which must then hold the recording's blocks for the worker.
func TestIntegrationAgentIndexesAVLLMStream(t *testing.T) {
	e := etcdtest.Start(t)
	log := slog.New(slog.DiscardHandler)
	m, err := membership.Connect([]string{e.ClientURL()}, membership.EtcdConfig{Prefix: "/cairn", WorkerTTL: 2 * time.Second,
		CallTimeout: 2 * time.Second}, log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	defer func() { _ = m.Close() }()

	cfg := config.Default()
	cfg.Experiment, cfg.Mode, cfg.Workload.Kind = "agent-test", config.ModeLive, "synthetic"
	cfg.Index.Shards, cfg.Index.Replicas, cfg.Index.SegmentLen = 1, 1, 4
	cfg.Router.Replicas = 1
	cfg.Membership.LeaseTTLMs, cfg.Membership.RenewMs = 2000, 500
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	data, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(t.TempDir(), "agent.yaml")
	if err := os.WriteFile(cfgPath, data, 0o644); err != nil {
		t.Fatal(err)
	}

	// One replica, and one router announced (load reports to it may fail;
	// they are not what is tested).
	smap, err := shardmap.Uniform(1, 1, 1, cfg.Index.VnodesPerNode, setup.ReplicaNode)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node := setup.ReplicaNode(0, 0)
	addrs := map[sm.NodeID]string{node: lis.Addr().String()}
	if err := m.PublishShardMap(ctx, membership.ShardMap{Map: smap, Addrs: addrs}); err != nil {
		t.Fatal(err)
	}
	srv := live.NewIndexServer(index.NewReplica(setup.Replica(&cfg, 0, 1)), live.NewClock())
	gs := grpc.NewServer()
	cairnv1.RegisterIndexServiceServer(gs, srv)
	go srv.Run(ctx)
	go func() {
		_ = live.ServeAnnounced(ctx, gs, lis, m, membership.Announcement{Kind: "replica", Node: node, Addr: addrs[node], MapEpoch: 1}, 2*time.Second)
	}()
	go func() {
		_ = m.Announce(ctx, membership.Announcement{Kind: "router", Node: "router-1", Addr: "127.0.0.1:1", MapEpoch: 1}, 2*time.Second)
	}()

	pub, replay := publisher(ctx, t)
	go func() {
		_ = serve(ctx, log, options{config: cfgPath, worker: 7, events: pub, replay: replay, prefix: "/cairn",
			endpoints: []string{e.ClientURL()}, mapWait: 10 * time.Second, replayTimeout: 2 * time.Second})
	}()

	// The recording's first sequence: two blocks of tokens 1000..1031 in
	// the agent's own namespace (the configuration's).
	toks := make([]uint32, 32)
	for i := range toks {
		toks[i] = uint32(1000 + i)
	}
	ns := setup.Namespace(&cfg)
	chain := keys.DeriveChain(ns.ID(), ns.BlockSize, toks)
	conn, err := grpc.NewClient(addrs[node], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cli := cairnv1.NewIndexServiceClient(conn)
	req := &cairnv1.LongestPrefixRequest{NamespaceId: uint64(ns.ID()), MapEpoch: 1, Keys: [][]byte{chain[0][:], chain[1][:]}}
	for {
		resp, err := cli.LongestPrefix(ctx, req)
		if err == nil && len(resp.Matches) == 1 && resp.Matches[0].WorkerId == 7 && resp.Matches[0].Matched == 2 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the replica never held worker 7's blocks: last answer %v, %v", resp, err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// publisher starts the stand-in vLLM publisher on the synthetic recording,
// leaving out its final cache clear, and returns its endpoints.
func publisher(ctx context.Context, t *testing.T) (pub, replay string) {
	t.Helper()
	py := ""
	for _, c := range []string{os.Getenv("CAIRN_PYTHON"), "../../.venv/bin/python", "python3"} {
		if c != "" && exec.Command(c, "-c", "import zmq").Run() == nil {
			py = c
			break
		}
	}
	if py == "" {
		t.Fatal("no Python with pyzmq (tried CAIRN_PYTHON, .venv, python3): pip install -r scripts/requirements.txt")
	}
	pub, replay = "tcp://"+etcdtest.FreeAddr(t), "tcp://"+etcdtest.FreeAddr(t)
	script, _ := filepath.Abs("../../scripts/vllm_fake_publisher.py")
	fixture, _ := filepath.Abs("../../testdata/synthetic_vllm_v0.32.0_events.msgpack")
	cmd := exec.CommandContext(ctx, py, script, "--pub", pub, "--replay", replay, "--recording", fixture,
		"--skip-last", "1", "--warmup", "3", "--linger", "30")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("fake publisher did not start: %q %v", line, err)
	}
	go func() { _, _ = io.Copy(io.Discard, out) }()
	return pub, replay
}
