package membership

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func testMap(t *testing.T, epoch uint64) ShardMap {
	t.Helper()
	m, err := shardmap.Uniform(epoch, 3, 2, 16, func(s, r int) sm.NodeID { return sm.NodeID(fmt.Sprintf("s%dr%d", s, r)) })
	if err != nil {
		t.Fatal(err)
	}
	addrs := map[sm.NodeID]string{}
	for _, sh := range m.Shards() {
		for i, n := range sh.Replicas {
			addrs[n] = fmt.Sprintf("replica-%d-%d:7000", sh.ID, i)
		}
	}
	return ShardMap{Map: m, Addrs: addrs}
}

func TestShardMapRecordRoundTripKeepsOwnership(t *testing.T) {
	in := testMap(t, 7)
	b, err := EncodeShardMap(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeShardMap(b)
	if err != nil {
		t.Fatal(err)
	}
	if out.Map.Epoch() != 7 || out.Map.VNodes() != 16 || len(out.Addrs) != 6 || out.Addrs["s2r1"] != "replica-2-1:7000" {
		t.Fatalf("decoded epoch %d, vnodes %d, addrs %v", out.Map.Epoch(), out.Map.VNodes(), out.Addrs)
	}
	ns := keys.Namespace{ModelID: "m", BlockSize: 4}.ID()
	for i := range 200 {
		k := keys.DeriveChain(ns, 4, []uint32{uint32(i), 1, 2, 3})[0]
		if a, b := in.Map.Owner(k).ID, out.Map.Owner(k).ID; a != b {
			t.Fatalf("key %d owned by shard %d before encoding and %d after", i, a, b)
		}
	}
}

func TestShardMapRecordRejectsWhatItCannotRead(t *testing.T) {
	good, err := EncodeShardMap(testMap(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	for name, rec := range map[string]string{
		"other schema":      strings.Replace(string(good), "cairn.shardmap/v1", "cairn.shardmap/v2", 1),
		"no vnodes":         strings.Replace(string(good), `"vnodes":16`, `"vnodes":0`, 1),
		"replica sans addr": strings.Replace(string(good), `"addr":"replica-0-0:7000"`, `"addr":""`, 1),
		"node two addrs":    strings.Replace(string(good), `"node":"s1r0"`, `"node":"s0r0"`, 1),
		"not json":          "{",
	} {
		if _, err := DecodeShardMap([]byte(rec)); err == nil {
			t.Errorf("%s: decoded without error", name)
		}
	}
	missing := testMap(t, 1)
	delete(missing.Addrs, "s1r1")
	if _, err := EncodeShardMap(missing); err == nil || !strings.Contains(err.Error(), "s1r1") {
		t.Fatalf("encoding a replica without an address: %v", err)
	}
}

func TestWorkerKeysRoundTrip(t *testing.T) {
	k := workerKey("/cairn", 4096)
	if k != "/cairn/workers/4096" {
		t.Fatalf("key %q", k)
	}
	if w, err := parseWorkerKey("/cairn", k); err != nil || w != 4096 {
		t.Fatalf("parsed %d, %v", w, err)
	}
	for _, bad := range []string{"/cairn/workers/x", "/cairn/workers/", "/other/workers/1", "/cairn/workers/4294967296"} {
		if _, err := parseWorkerKey("/cairn", bad); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}
}

func TestLeaseTTLMustBeWholeSeconds(t *testing.T) {
	for _, bad := range []time.Duration{0, 500 * time.Millisecond, 1500 * time.Millisecond} {
		cfg := EtcdConfig{Prefix: "/cairn", WorkerTTL: bad, CallTimeout: time.Second}
		if _, err := NewEtcd(nil, cfg, nil); err == nil {
			t.Errorf("worker TTL %s accepted", bad)
		}
	}
	for _, bad := range []string{"", "cairn", "/cairn/"} {
		if _, err := NewEtcd(nil, EtcdConfig{Prefix: bad, WorkerTTL: 3 * time.Second, CallTimeout: time.Second}, nil); err == nil {
			t.Errorf("prefix %q accepted", bad)
		}
	}
}
