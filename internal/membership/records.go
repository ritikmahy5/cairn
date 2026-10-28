package membership

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Membership is where agents keep their workers' leases and routers learn
// which workers are alive.
type Membership interface {
	// Renew renews worker r.Worker's lease for incarnation r.Incarnation,
	// creating it if the worker is new, restarted, or its lease expired.
	// Renewals for one worker must not overlap.
	Renew(ctx context.Context, r sm.LeaseRenew) error
	// WatchWorkers calls fn with every live worker and then with every
	// change, until ctx ends. fn runs on the watching goroutine.
	WatchWorkers(ctx context.Context, fn func(sm.MembershipUpdate)) error
	// Probe reports whether the store answers now, so that silence about
	// workers can be told apart from an unreachable store.
	Probe(ctx context.Context) error
}

// ShardMapSource supplies the current shard map and every later one.
type ShardMapSource interface {
	// WatchShardMap calls fn with the current map and then with each map
	// of a higher epoch, until ctx ends.
	WatchShardMap(ctx context.Context, fn func(ShardMap)) error
}

// ShardMap is a shard map together with the network address of every
// replica node in it.
type ShardMap struct {
	Map   *shardmap.Map
	Addrs map[sm.NodeID]string
}

// Announcement says that a component is up and serving. It lives exactly
// as long as the component keeps its lease alive.
type Announcement struct {
	Kind     string    `json:"kind"` // "replica", "router", "sim", ...
	Node     sm.NodeID `json:"node"`
	Addr     string    `json:"addr"`
	MapEpoch uint64    `json:"map_epoch,omitempty"` // the shard map it serves, if any
	// MetricsAddr is where it serves Prometheus metrics at /metrics, if it does.
	MetricsAddr string `json:"metrics_addr,omitempty"`
	// ConfigTag identifies the configuration it runs (the tag of the
	// resolved configuration, as in run ids), so a run can refuse
	// components configured for another run or another sweep point.
	ConfigTag string `json:"config_tag,omitempty"`
}

// Key layout under a prefix (by default /cairn):
//
//	<prefix>/workers/<worker id>     worker liveness, bound to the worker's lease
//	<prefix>/shardmap                the current shard map
//	<prefix>/ready/<kind>/<node>     announcements, bound to the component's lease
const (
	workersDir = "/workers/"
	shardMapAt = "/shardmap"
	readyDir   = "/ready/"
)

type workerRecord struct {
	Incarnation uint32 `json:"incarnation"`
}

func workerKey(prefix string, w sm.WorkerID) string {
	return prefix + workersDir + strconv.FormatUint(uint64(w), 10)
}

func parseWorkerKey(prefix, key string) (sm.WorkerID, error) {
	s, ok := strings.CutPrefix(key, prefix+workersDir)
	if !ok {
		return 0, fmt.Errorf("membership: key %q is not under %q", key, prefix+workersDir)
	}
	w, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("membership: key %q does not end in a worker id: %w", key, err)
	}
	return sm.WorkerID(w), nil
}

func decodeWorker(key string, value []byte) (workerRecord, error) {
	var r workerRecord
	if err := json.Unmarshal(value, &r); err != nil {
		return r, fmt.Errorf("membership: worker record %s: %w", key, err)
	}
	return r, nil
}

// shardMapSchema names the encoding of the shard map record. A reader
// refuses any other schema rather than guess at its meaning.
const shardMapSchema = "cairn.shardmap/v1"

type shardMapRecord struct {
	Schema string        `json:"schema"`
	Epoch  uint64        `json:"epoch"`
	VNodes int           `json:"vnodes"`
	Shards []shardRecord `json:"shards"`
}

type shardRecord struct {
	ID       uint32          `json:"id"`
	Replicas []replicaRecord `json:"replicas"`
}

type replicaRecord struct {
	Node sm.NodeID `json:"node"`
	Addr string    `json:"addr"`
}

// EncodeShardMap returns the record stored for s. Every replica must have
// an address.
func EncodeShardMap(s ShardMap) ([]byte, error) {
	rec := shardMapRecord{Schema: shardMapSchema, Epoch: s.Map.Epoch(), VNodes: s.Map.VNodes()}
	for _, sh := range s.Map.Shards() {
		sr := shardRecord{ID: sh.ID}
		for _, n := range sh.Replicas {
			addr, ok := s.Addrs[n]
			if !ok || addr == "" {
				return nil, fmt.Errorf("membership: shard map epoch %d: replica %q of shard %d has no address", rec.Epoch, n, sh.ID)
			}
			sr.Replicas = append(sr.Replicas, replicaRecord{Node: n, Addr: addr})
		}
		rec.Shards = append(rec.Shards, sr)
	}
	return json.Marshal(rec)
}

// DecodeShardMap parses a stored shard map record.
func DecodeShardMap(b []byte) (ShardMap, error) {
	var rec shardMapRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return ShardMap{}, fmt.Errorf("membership: shard map record: %w", err)
	}
	if rec.Schema != shardMapSchema {
		return ShardMap{}, fmt.Errorf("membership: shard map record has schema %q, this build reads only %q", rec.Schema, shardMapSchema)
	}
	addrs := map[sm.NodeID]string{}
	shards := make([]shardmap.Shard, 0, len(rec.Shards))
	for _, sr := range rec.Shards {
		sh := shardmap.Shard{ID: sr.ID}
		for _, r := range sr.Replicas {
			if r.Node == "" || r.Addr == "" {
				return ShardMap{}, fmt.Errorf("membership: shard map epoch %d: shard %d has a replica without a node name or address", rec.Epoch, sr.ID)
			}
			if a, dup := addrs[r.Node]; dup && a != r.Addr {
				return ShardMap{}, fmt.Errorf("membership: shard map epoch %d: node %q has two addresses, %q and %q", rec.Epoch, r.Node, a, r.Addr)
			}
			addrs[r.Node] = r.Addr
			sh.Replicas = append(sh.Replicas, r.Node)
		}
		shards = append(shards, sh)
	}
	m, err := shardmap.New(rec.Epoch, shards, rec.VNodes)
	if err != nil {
		return ShardMap{}, fmt.Errorf("membership: shard map epoch %d: %w", rec.Epoch, err)
	}
	return ShardMap{Map: m, Addrs: addrs}, nil
}

func readyKey(prefix string, a Announcement) string {
	return prefix + readyDir + a.Kind + "/" + string(a.Node)
}

func validAnnouncement(a Announcement) error {
	switch {
	case a.Kind == "" || strings.Contains(a.Kind, "/"):
		return fmt.Errorf("membership: announcement kind %q must be non-empty and contain no '/'", a.Kind)
	case a.Node == "" || strings.Contains(string(a.Node), "/"):
		return fmt.Errorf("membership: announcement node %q must be non-empty and contain no '/'", a.Node)
	}
	return nil
}

func sortAnnouncements(as []Announcement) {
	slices.SortFunc(as, func(a, b Announcement) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(string(a.Node), string(b.Node))
	})
}
