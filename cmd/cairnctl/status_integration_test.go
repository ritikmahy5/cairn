//go:build integration

package main

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/ritikmahy5/cairn/internal/etcdtest"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// component serves only the health service and announces itself, which is
// all that status looks at.
func component(t *testing.T, m *membership.Etcd, a membership.Announcement, lis net.Listener) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	gs := grpc.NewServer()
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	done := make(chan error, 1)
	go func() { done <- live.ServeAnnounced(ctx, gs, lis, m, a, 2*time.Second) }()
	stop := func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("%s %s: %v", a.Kind, a.Node, err)
		}
	}
	t.Cleanup(func() {
		select {
		case <-ctx.Done():
		default:
			stop()
		}
	})
	return stop
}

func TestIntegrationStatusReportsAMissingReplica(t *testing.T) {
	e := etcdtest.Start(t)
	m, err := membership.Connect([]string{e.ClientURL()}, membership.EtcdConfig{Prefix: "/cairn", WorkerTTL: 2 * time.Second,
		CallTimeout: 2 * time.Second}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx := context.Background()

	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	l0, l1, lr := listen(), listen(), listen()
	smap, err := shardmap.New(4, []shardmap.Shard{{ID: 0, Replicas: []sm.NodeID{"replica-0-0", "replica-0-1"}}}, 8)
	if err != nil {
		t.Fatal(err)
	}
	addrs := map[sm.NodeID]string{"replica-0-0": l0.Addr().String(), "replica-0-1": l1.Addr().String()}
	if err := m.PublishShardMap(ctx, membership.ShardMap{Map: smap, Addrs: addrs}); err != nil {
		t.Fatal(err)
	}
	component(t, m, membership.Announcement{Kind: "replica", Node: "replica-0-0", Addr: addrs["replica-0-0"], MapEpoch: 4}, l0)
	stop1 := component(t, m, membership.Announcement{Kind: "replica", Node: "replica-0-1", Addr: addrs["replica-0-1"], MapEpoch: 4}, l1)
	component(t, m, membership.Announcement{Kind: "router", Node: "router-1", Addr: lr.Addr().String(), MapEpoch: 4}, lr)
	if _, err := m.Workers(ctx); err != nil {
		t.Fatal(err)
	}

	waitStatus := func(want bool) string {
		t.Helper()
		var out bytes.Buffer
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			out.Reset()
			healthy, err := report(ctx, m, 1, time.Second, &out)
			if err != nil {
				t.Fatal(err)
			}
			if healthy == want {
				return out.String()
			}
		}
		t.Fatalf("status never became healthy=%v:\n%s", want, out.String())
		return ""
	}
	out := waitStatus(true)
	t.Logf("healthy cluster:\n%s", out)
	if !strings.Contains(out, "status: healthy") || strings.Count(out, "SERVING") != 3 {
		t.Fatalf("healthy report:\n%s", out)
	}

	stop1()
	out = waitStatus(false)
	t.Logf("after stopping replica-0-1:\n%s", out)
	for _, want := range []string{"status: UNHEALTHY", "replica-0-1", "unreachable"} {
		if !strings.Contains(out, want) {
			t.Fatalf("report lacks %q:\n%s", want, out)
		}
	}
	var o, eb bytes.Buffer
	if code := run(ctx, []string{"status", "-etcd", e.ClientURL()}, nil, &o, &eb); code != 1 {
		t.Fatalf("cairnctl status exited %d with a replica down, want 1; stderr: %s", code, eb.String())
	}

	// Two routers required, one serving.
	if healthy, _ := report(ctx, m, 2, time.Second, &bytes.Buffer{}); healthy {
		t.Fatal("healthy with one router serving and two required")
	}
}

func TestIntegrationRepublishingTheSameShardMapIsANoOp(t *testing.T) {
	e := etcdtest.Start(t)
	ctx := context.Background()
	// The full fixture, with a sharded index (its own policy keeps the
	// index in the routers, which an address template cannot name).
	fixture, err := os.ReadFile("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(t.TempDir(), "sharded.yaml")
	sharded := bytes.Replace(fixture, []byte("policy: full_replica"), []byte("policy: cairn"), 1)
	sharded = bytes.Replace(sharded, []byte("  full_replica_threads: 4\n"), nil, 1)
	if err := os.WriteFile(cfgPath, sharded, 0o644); err != nil {
		t.Fatal(err)
	}
	publish := func(addr string) (int, string) {
		var out, errb bytes.Buffer
		code := run(ctx, []string{"shardmap", "publish", "-etcd", e.ClientURL(), "-config", cfgPath, "-point", "1",
			"-addr", addr}, nil, &out, &errb)
		return code, out.String() + errb.String()
	}
	if code, out := publish("replica-{shard}-{replica}:7000"); code != 0 {
		t.Fatalf("first publish exited %d: %s", code, out)
	}
	if code, out := publish("replica-{shard}-{replica}:7000"); code != 0 || !strings.Contains(out, "already published") {
		t.Fatalf("publishing the same map again exited %d: %s", code, out)
	}
	if code, out := publish("other-{shard}-{replica}:7000"); code != 1 || !strings.Contains(out, "not newer") {
		t.Fatalf("publishing a different map at the same epoch exited %d: %s", code, out)
	}
}
