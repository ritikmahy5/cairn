package des

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// The ping-pong toy checks that the scheduler and the random streams make a
// run a pure function of its seed. Node "a" keeps two ping chains in flight
// to node "b"; each message gets a random network latency and each pong a
// random processing delay, so the interleaving of the two chains depends on
// the seed.

type toyMsg struct {
	kind  string // "ping" or "pong"
	chain int
	round int
}

type toyOut struct {
	to  sm.NodeID
	msg toyMsg
}

// toyNode is written like Cairn's real state machines: it reacts to a
// message and returns what to send, without touching time or randomness.
type toyNode struct {
	peer   sm.NodeID
	rounds int
	pongs  int
}

func (n *toyNode) start(chains int) []toyOut {
	out := make([]toyOut, chains)
	for c := range out {
		out[c] = toyOut{n.peer, toyMsg{"ping", c, 1}}
	}
	return out
}

func (n *toyNode) handle(from sm.NodeID, m toyMsg) []toyOut {
	switch m.kind {
	case "ping":
		return []toyOut{{from, toyMsg{"pong", m.chain, m.round}}}
	case "pong":
		n.pongs++
		if m.round < n.rounds {
			return []toyOut{{from, toyMsg{"ping", m.chain, m.round + 1}}}
		}
	}
	return nil
}

type pingPongResult struct {
	hash   [32]byte
	events uint64
	end    sm.Time
	pongs  int
}

func runPingPong(seed uint64, chains, rounds int) pingPongResult {
	s := NewScheduler()
	streams := detrand.NewStreams(seed)
	network := streams.Stream(detrand.StreamNetwork)
	cost := streams.Stream(detrand.StreamCost)
	nodes := map[sm.NodeID]*toyNode{
		"a": {peer: "b", rounds: rounds},
		"b": {peer: "a"},
	}

	var send func(from sm.NodeID, out toyOut)
	send = func(from sm.NodeID, out toyOut) {
		delay := 50*time.Microsecond + time.Duration(network.Int64N(int64(450*time.Microsecond)))
		if out.msg.kind == "pong" {
			delay += time.Duration(cost.Int64N(int64(100 * time.Microsecond)))
		}
		label := fmt.Sprintf("deliver %s->%s %s chain=%d round=%d", from, out.to, out.msg.kind, out.msg.chain, out.msg.round)
		s.After(delay, label, func(sm.Time) {
			for _, next := range nodes[out.to].handle(from, out.msg) {
				send(out.to, next)
			}
		})
	}
	s.At(0, "start a", func(sm.Time) {
		for _, out := range nodes["a"].start(chains) {
			send("a", out)
		}
	})
	for s.Step() {
	}
	return pingPongResult{hash: s.LogHash(), events: s.Executed(), end: s.Now(), pongs: nodes["a"].pongs}
}

func TestPingPongIsDeterministic(t *testing.T) {
	const seed = 1234
	first := runPingPong(seed, 2, 50)
	second := runPingPong(seed, 2, 50)
	if first.pongs != 100 || first.events != 201 {
		t.Fatalf("seed %d: %d pongs in %d events, want 100 pongs in 201 events", seed, first.pongs, first.events)
	}
	if first != second {
		t.Fatalf("seed %d: two runs differ: %x after %d events at %v vs %x after %d events at %v",
			seed, first.hash, first.events, first.end, second.hash, second.events, second.end)
	}
	if next := runPingPong(seed+1, 2, 50); next.hash == first.hash {
		t.Fatalf("seeds %d and %d produced the same event log %x", seed, seed+1, first.hash)
	}
}

func TestSimPingPongDeterminism(t *testing.T) {
	for _, seed := range simSeeds(t) {
		a, b := runPingPong(seed, 2, 50), runPingPong(seed, 2, 50)
		if a != b {
			t.Fatalf("seed %d: runs differ (%x vs %x); reproduce with CAIRN_SIM_SEED=%d go test -run '^TestSimPingPongDeterminism$' ./internal/des",
				seed, a.hash, b.hash, seed)
		}
		if next := runPingPong(seed+1, 2, 50); next.hash == a.hash {
			t.Fatalf("seed %d: same event log as seed %d; reproduce with CAIRN_SIM_SEED=%d go test -run '^TestSimPingPongDeterminism$' ./internal/des",
				seed, seed+1, seed)
		}
	}
}

// simSeeds returns the seeds a simulation test runs. CAIRN_SIM_SEED=<n>
// selects exactly one seed, to reproduce a failure; otherwise
// CAIRN_SIM_SEEDS=<n> runs seeds 1..n (20 if unset).
func simSeeds(t *testing.T) []uint64 {
	t.Helper()
	if v := os.Getenv("CAIRN_SIM_SEED"); v != "" {
		seed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("CAIRN_SIM_SEED=%q is not a seed: %v", v, err)
		}
		return []uint64{seed}
	}
	n := uint64(20)
	if v := os.Getenv("CAIRN_SIM_SEEDS"); v != "" {
		var err error
		if n, err = strconv.ParseUint(v, 10, 64); err != nil || n == 0 {
			t.Fatalf("CAIRN_SIM_SEEDS=%q must be a positive integer", v)
		}
	}
	seeds := make([]uint64, n)
	for i := range seeds {
		seeds[i] = uint64(i) + 1
	}
	// Seeds that once failed run every time, whatever the count.
	for _, s := range regressionSeeds(t) {
		if s > n {
			seeds = append(seeds, s)
		}
	}
	return seeds
}

// regressionSeeds reads testdata/sim_regression_seeds.txt: one seed per
// line, each with a comment naming the failure it reproduced.
func regressionSeeds(t *testing.T) []uint64 {
	t.Helper()
	data, err := os.ReadFile("testdata/sim_regression_seeds.txt")
	if err != nil {
		t.Fatalf("regression seeds: %v", err)
	}
	var out []uint64
	for n, line := range strings.Split(string(data), "\n") {
		line, _, _ = strings.Cut(line, "#")
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		s, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			t.Fatalf("testdata/sim_regression_seeds.txt line %d: %q is not a seed", n+1, line)
		}
		out = append(out, s)
	}
	return out
}
