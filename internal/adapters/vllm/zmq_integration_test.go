//go:build integration

package vllm

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// These tests run the subscriber against scripts/vllm_fake_publisher.py,
// which publishes the synthetic recording through pyzmq (that is, through
// libzmq, as vLLM does), to check that the pure-Go ZeroMQ client interoperates
// with it, including replays. They need a Python with pyzmq: CAIRN_PYTHON, or
// the repository's .venv, or python3 (pip install -r scripts/requirements.txt).

func python(t *testing.T) string {
	t.Helper()
	candidates := []string{os.Getenv("CAIRN_PYTHON"), "../../../.venv/bin/python", "python3"}
	for _, py := range candidates {
		if py == "" {
			continue
		}
		if err := exec.Command(py, "-c", "import zmq").Run(); err == nil {
			return py
		}
	}
	t.Fatalf("no Python with pyzmq (tried CAIRN_PYTHON, .venv, python3): pip install -r scripts/requirements.txt")
	return ""
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

// publish starts the fake publisher and returns its endpoints once it is
// listening.
func publish(ctx context.Context, t *testing.T, args ...string) (pub, replay string) {
	t.Helper()
	pub = fmt.Sprintf("tcp://127.0.0.1:%d", freePort(t))
	replay = fmt.Sprintf("tcp://127.0.0.1:%d", freePort(t))
	script, _ := filepath.Abs("../../../scripts/vllm_fake_publisher.py")
	fixture, _ := filepath.Abs(syntheticFixture)
	cmd := exec.CommandContext(ctx, python(t), append([]string{script, "--pub", pub, "--replay", replay, "--recording", fixture}, args...)...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("fake publisher did not start: %q %v", line, err)
	}
	go func() { _, _ = io.Copy(io.Discard, out) }()
	return pub, replay
}

// follower subscribes and feeds an agent until want returns true.
type follower struct {
	mu    sync.Mutex
	agent *agent.Agent
	tr    *Translator
	seen  int
}

func follow(t *testing.T, cfg SubscriberConfig, want func(f *follower) bool) *follower {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := &follower{agent: newAgent(), tr: NewTranslator(testNS.BlockSize)}
	done := errors.New("done")
	err := Subscribe(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(d Delivery) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.seen++
		evs, unknown, err := f.tr.Feed(d)
		if err != nil || len(unknown) > 0 {
			return fmt.Errorf("batch %d: %w, unknown %v", d.Seq, err, unknown)
		}
		for _, ev := range evs {
			f.agent.OnEngineEvent(sm.Time(f.seen), ev)
		}
		if want(f) {
			return done
		}
		return nil
	})
	if !errors.Is(err, done) {
		t.Fatalf("subscriber: %v after %d messages (translator %+v, agent %+v)", err, f.seen, f.tr.Stats(), f.agent.Stats())
	}
	return f
}

func fixtureResident() map[keys.BlockKey]uint8 {
	tenant := testNS
	tenant.LoRAID, tenant.TenantSalt = "sql-adapter", []byte("tenant-acme")
	want := map[keys.BlockKey]uint8{}
	for _, k := range append(append(chain(testNS, 1000, 2), chain(tenant, 3000, 2)...), chain(testNS, 9000, 1)...) {
		want[k] = 0
	}
	return want
}

// Batches the subscription missed are replayed, so the agent ends up with
// exactly the resident set of the whole recording.
func TestIntegrationWithheldBatchesAreReplayed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub, replay := publish(ctx, t, "--skip-last", "1", "--drop", "3,7,8")
	f := follow(t, SubscriberConfig{Endpoint: pub, ReplayEndpoint: replay, ReplayTimeout: 5 * time.Second},
		func(f *follower) bool { return f.seen == 14 })
	if got := f.agent.Resident(); !maps.Equal(got, fixtureResident()) {
		t.Fatalf("resident set has %d keys, want %d", len(got), len(fixtureResident()))
	}
	if s := f.agent.Stats(); s.EventGaps != 0 || s.UnknownParent != 0 {
		t.Fatalf("agent %+v: replayed batches should leave no gap", s)
	}
}

// Without a replay socket a missed batch is lost: the agent starts a new
// incarnation instead of trusting an incomplete view.
func TestIntegrationWithoutReplayALossStartsANewIncarnation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub, _ := publish(ctx, t, "--skip-last", "1", "--drop", "5")
	f := follow(t, SubscriberConfig{Endpoint: pub, ReplayTimeout: time.Second},
		func(f *follower) bool { return f.seen == 13 })
	if s := f.agent.Stats(); s.EventGaps == 0 || f.agent.WorkerEpoch() < 2 {
		t.Fatalf("agent %+v epoch %d: a lost batch should start a new incarnation", s, f.agent.WorkerEpoch())
	}
}

// An engine that restarts numbers its batches from 0 again; the agent
// starts a new incarnation and knows only what the new engine stored.
func TestIntegrationEngineRestartStartsANewIncarnation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub, replay := publish(ctx, t, "--skip-last", "1", "--restart")
	f := follow(t, SubscriberConfig{Endpoint: pub, ReplayEndpoint: replay, ReplayTimeout: 5 * time.Second},
		func(f *follower) bool { return f.seen == 15 })
	want := map[keys.BlockKey]uint8{}
	for _, k := range chain(testNS, 1000, 2) {
		want[k] = 0
	}
	if got := f.agent.Resident(); !maps.Equal(got, want) || f.agent.WorkerEpoch() != 2 {
		t.Fatalf("after the restart: %d keys at epoch %d, want the first batch's 2 at epoch 2", len(got), f.agent.WorkerEpoch())
	}
}
