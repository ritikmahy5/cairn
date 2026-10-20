package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/ritikmahy5/cairn/internal/config"
)

func TestShardMapForNamesAndAddressesEveryReplica(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	smap, err := shardMapFor(cfg, 3, "replica-{shard}-{replica}.cairn:7000")
	if err != nil {
		t.Fatal(err)
	}
	if smap.Map.Epoch() != 3 || len(smap.Map.Shards()) != 4 || smap.Map.VNodes() != 32 || len(smap.Addrs) != 12 {
		t.Fatalf("epoch %d, %d shards, %d vnodes, %d addresses", smap.Map.Epoch(), len(smap.Map.Shards()), smap.Map.VNodes(), len(smap.Addrs))
	}
	if r := smap.Map.Shards()[2].Replicas[1]; r != "replica-2-1" || smap.Addrs[r] != "replica-2-1.cairn:7000" {
		t.Fatalf("shard 2 replica 1 is %q at %q", r, smap.Addrs[r])
	}
	if _, err := shardMapFor(cfg, 1, "replica-{shard}:7000"); err == nil {
		t.Fatal("a template without {replica} would give two replicas one address")
	}
}

func TestUsageErrorsExitTwo(t *testing.T) {
	for _, args := range [][]string{nil, {"bogus"}, {"shardmap"}, {"shardmap", "publish"}, {"status", "extra"}} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), args, &out, &errb); code != 2 {
			t.Errorf("cairnctl %s exited %d, want 2", strings.Join(args, " "), code)
		}
	}
}

func TestPublishNeedsAPointOfASweep(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sweepPoint(cfg, 0); err == nil {
		t.Fatal("a sweep without -point was accepted")
	}
	p, err := sweepPoint(cfg, 2)
	if err != nil || p.Index.SegmentLen != 1 || p.Seed != 2 {
		t.Fatalf("point 2: segment_len %d, seed %d, %v", p.Index.SegmentLen, p.Seed, err)
	}
	if _, err := sweepPoint(cfg, 26); err == nil {
		t.Fatal("point beyond the sweep accepted")
	}
}
