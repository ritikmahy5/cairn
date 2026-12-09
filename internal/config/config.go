// Package config defines the run configuration shared by Cairn's binaries:
// its schema, its defaults and its validation.
//
// A configuration is one YAML document. Loading is strict: unknown fields,
// duplicate keys and values of the wrong type are errors that name the
// offending field by its dotted path (for example "fleet.workers") and line.
// Fields that are not set take the defaults from Default; experiment, mode,
// seed and workload.kind must always be given.
package config

import (
	"slices"
	"time"

	"gopkg.in/yaml.v3"
)

// Mode says how a run executes.
type Mode string

const (
	// ModeDES runs every component in one process on virtual time with a
	// simulated network; a seed reproduces the run exactly.
	ModeDES Mode = "des"
	// ModeLive runs components as separate processes over real gRPC with real
	// clocks.
	ModeLive Mode = "live"
)

// Config is a complete run configuration.
type Config struct {
	// Experiment names the experiment; results go to results/<experiment>/.
	Experiment string `yaml:"experiment"`
	Mode       Mode   `yaml:"mode"`
	// Seed seeds every random stream of the run.
	Seed uint64 `yaml:"seed"`
	// DurationS is the length of the run in seconds.
	DurationS float64 `yaml:"duration_s"`
	// WarmupS is the initial part of the run excluded from metrics.
	WarmupS float64 `yaml:"warmup_s"`

	Fleet     Fleet     `yaml:"fleet"`
	Namespace Namespace `yaml:"namespace"`
	Workload  Workload  `yaml:"workload"`
	Index     Index     `yaml:"index"`
	Router    Router    `yaml:"router"`
	// Membership configures worker liveness leases.
	Membership Membership `yaml:"membership"`
	// Network is the simulated network; only valid in DES mode.
	Network Network `yaml:"network"`
	// Faults lists faults injected into a simulation run (mode des).
	Faults []Fault `yaml:"faults"`
	// Sweep, if set, expands the configuration into one run per point of the
	// Cartesian product of the listed values.
	Sweep Sweep `yaml:"sweep"`
}

// Duration returns DurationS as a time.Duration.
func (c *Config) Duration() time.Duration { return seconds(c.DurationS) }

// Warmup returns WarmupS as a time.Duration.
func (c *Config) Warmup() time.Duration { return seconds(c.WarmupS) }

// Fleet describes the simulated serving workers.
type Fleet struct {
	Workers int `yaml:"workers"`
	// CapacityBlocks is each worker's KV-cache capacity in blocks.
	CapacityBlocks int `yaml:"capacity_blocks"`
	// MaxConcurrency is the number of requests a worker serves at once.
	MaxConcurrency int       `yaml:"max_concurrency"`
	CostModel      CostModel `yaml:"cost_model"`
}

// CostModel is the simulated service-time model. For kind "linear_attn",
// prefill takes a + b·n_new + c·n_new·n_ctx + d·n_ctx and each output token
// takes t_decode.
type CostModel struct {
	Kind       string  `yaml:"kind"`
	AMs        float64 `yaml:"a_ms"`
	BUsPerTok  float64 `yaml:"b_us_per_tok"`
	CNsPerTok2 float64 `yaml:"c_ns_per_tok2"`
	// DUsPerCtxTok is the cost of each context token, cached or new; left
	// out of a resolved configuration when zero.
	DUsPerCtxTok float64 `yaml:"d_us_per_ctx_tok,omitempty"`
	TDecodeMs    float64 `yaml:"t_decode_ms"`
	// Provenance is "synthetic" for made-up coefficients, or
	// "calibrated:<run-id>" for coefficients fitted from a recorded run.
	Provenance string `yaml:"provenance"`
}

// Namespace identifies the model whose KV cache is indexed. Blocks only
// match within one namespace.
type Namespace struct {
	ModelID       string `yaml:"model_id"`
	ModelRevision string `yaml:"model_revision"`
	KVLayout      string `yaml:"kv_layout"`
	BlockSize     uint32 `yaml:"block_size"`
	LoRAID        string `yaml:"lora_id"`
	// TenantSalt separates one tenant's keys from everyone else's; its UTF-8
	// bytes enter the namespace ID. Empty means a shared namespace.
	TenantSalt string `yaml:"tenant_salt"`
}

// Workload says where requests come from.
type Workload struct {
	// Kind is "mooncake" (replay a recorded trace), "synthetic",
	// "conversations", or "mutations" (the index load generator; live mode
	// only).
	Kind string `yaml:"kind"`
	// Path is the trace file for kind "mooncake".
	Path string `yaml:"path"`
	// TimeScale multiplies inter-arrival times; below 1 replays faster.
	TimeScale float64 `yaml:"time_scale"`
	// Synthetic configures the generator for kind "synthetic".
	Synthetic Synthetic `yaml:"synthetic"`
	// Conversations configures the generator for kind "conversations".
	Conversations ConversationWorkload `yaml:"conversations"`
	// Mutations configures the load generator for kind "mutations".
	Mutations Mutations `yaml:"mutations"`
}

// ConversationWorkload configures kind "conversations": many long
// conversations, each opening with a short shared system prompt and then a
// long context of its own, so that most reusable tokens belong to a single
// conversation. Turns are closed loop (each sent a think time after the
// previous answer), and everything about a conversation is drawn when it
// starts, so every routing policy sees the same conversations for a seed.
type ConversationWorkload struct {
	// RatePerS is the number of conversations started per second (Poisson).
	RatePerS      float64    `yaml:"rate_per_s"`
	SystemPrompts PromptPool `yaml:"system_prompts"`
	// Each conversation's private context is between ContextTokensMin and
	// ContextTokensMax tokens long.
	ContextTokensMin int     `yaml:"context_tokens_min"`
	ContextTokensMax int     `yaml:"context_tokens_max"`
	MeanTurns        float64 `yaml:"mean_turns"`
	UserTokensMin    int     `yaml:"user_tokens_min"`
	UserTokensMax    int     `yaml:"user_tokens_max"`
	OutputTokensMin  int     `yaml:"output_tokens_min"`
	OutputTokensMax  int     `yaml:"output_tokens_max"`
	ThinkTimeS       float64 `yaml:"think_time_s"`
	// MaxContextTokens ends a conversation before a turn whose prompt plus
	// output would exceed it. It must leave room for the longest first turn
	// and fit in one worker's cache.
	MaxContextTokens int `yaml:"max_context_tokens"`
	// HistoryWithoutOutput leaves each answer out of the next prompt, for a
	// real engine whose answers cannot be fixed in advance.
	HistoryWithoutOutput bool `yaml:"history_without_output,omitempty"`
	// TokenMin and TokenMax, if set, keep token IDs within a model's
	// vocabulary; left out, IDs use the full 32-bit range.
	TokenMin uint32 `yaml:"token_min,omitempty"`
	TokenMax uint32 `yaml:"token_max,omitempty"`
}

// Mutations configures the index load generator: every worker's agent is
// fed cache events at a fixed rate, with no requests and no routing, to
// measure how much the index can ingest. Each event stores a new chain of
// ChainBlocks blocks; once a worker holds BlocksPerWorker blocks, each
// store also evicts its oldest chain, so the mutation rate stays the same
// before and after the cache fills.
type Mutations struct {
	// RatePerWorker is the mutations per second each agent receives.
	RatePerWorker float64 `yaml:"rate_per_worker"`
	// BlocksPerWorker is each worker's resident set once full.
	BlocksPerWorker int `yaml:"blocks_per_worker"`
	// ChainBlocks is the number of blocks in each stored chain.
	ChainBlocks int `yaml:"chain_blocks"`
}

// Synthetic configures the synthetic workload: conversations arrive by an
// arrival process; each opens with a system prompt drawn from a Zipf-skewed
// pool, sometimes a shared document, and then a series of turns whose
// prompts contain the whole conversation so far.
type Synthetic struct {
	Arrival       Arrival       `yaml:"arrival"`
	SystemPrompts PromptPool    `yaml:"system_prompts"`
	Documents     DocumentPool  `yaml:"documents"`
	Conversations Conversations `yaml:"conversations"`
}

// Arrival is the process by which new conversations start.
type Arrival struct {
	// Process is "poisson", or "mmpp" for a two-state Markov-modulated
	// Poisson process that alternates between RatePerS and HighRatePerS.
	Process  string  `yaml:"process"`
	RatePerS float64 `yaml:"rate_per_s"`
	// HighRatePerS, MeanLowS and MeanHighS apply to "mmpp": the rate in the
	// high state and the mean time spent in each state.
	HighRatePerS float64 `yaml:"high_rate_per_s"`
	MeanLowS     float64 `yaml:"mean_low_s"`
	MeanHighS    float64 `yaml:"mean_high_s"`
}

// PromptPool is a set of system prompts with Zipf popularity.
type PromptPool struct {
	Count  int     `yaml:"count"`
	ZipfS  float64 `yaml:"zipf_s"`
	Tokens int     `yaml:"tokens"`
}

// DocumentPool is a set of shared documents (as in retrieval-augmented
// prompts) with Zipf popularity; a conversation includes one with the given
// probability.
type DocumentPool struct {
	Count       int     `yaml:"count"`
	ZipfS       float64 `yaml:"zipf_s"`
	Tokens      int     `yaml:"tokens"`
	Probability float64 `yaml:"probability"`
}

// Conversations shapes each conversation.
type Conversations struct {
	// MeanTurns is the mean of the geometric number of turns (at least 1).
	MeanTurns       float64 `yaml:"mean_turns"`
	UserTokensMin   int     `yaml:"user_tokens_min"`
	UserTokensMax   int     `yaml:"user_tokens_max"`
	OutputTokensMin int     `yaml:"output_tokens_min"`
	OutputTokensMax int     `yaml:"output_tokens_max"`
	// ThinkTimeS is the mean exponential time between a turn's response
	// completing and the next turn's arrival.
	ThinkTimeS float64 `yaml:"think_time_s"`
}

// Index configures the index tier.
type Index struct {
	Shards   int `yaml:"shards"`
	Replicas int `yaml:"replicas"`
	// HotShards lists shards that get HotReplicas replicas instead of
	// Replicas, so that lookups of popular segments spread over more
	// copies; every copy also receives all of its shard's mutations.
	// Both are left out of a resolved configuration when unused.
	HotShards   []int `yaml:"hot_shards,omitempty"`
	HotReplicas int   `yaml:"hot_replicas,omitempty"`
	// SegmentLen is the number of consecutive blocks of a chain stored
	// together on one shard.
	SegmentLen    int   `yaml:"segment_len"`
	VnodesPerNode int   `yaml:"vnodes_per_node"`
	Batch         Batch `yaml:"batch"`
	// ReplayBufferBatches is how many batches per stream an agent keeps for
	// replay.
	ReplayBufferBatches int `yaml:"replay_buffer_batches"`
	// AntiEntropyIntervalS is how often agents offer digests to every
	// replica; 0 turns anti-entropy off, leaving replay as the only repair.
	AntiEntropyIntervalS float64 `yaml:"anti_entropy_interval_s"`
	// RetransmitMs is the shortest an agent waits for an acknowledgement
	// before probing a replica, and RetransmitMaxMs the longest (left out:
	// 1,000 ms, or RetransmitMs if longer); in between, the wait follows the
	// measured acknowledgement delay and doubles while probes go unanswered.
	RetransmitMs    float64 `yaml:"retransmit_ms"`
	RetransmitMaxMs float64 `yaml:"retransmit_max_ms,omitempty"`
	// ReorderWindow is how many early batches per stream a replica holds
	// while it waits for a gap to be filled.
	ReorderWindow int `yaml:"reorder_window"`
	// ReplayRetryMs is the minimum time between a replica's replay requests
	// for the same gap.
	ReplayRetryMs float64 `yaml:"replay_retry_ms"`
	// TombstoneGraceS is how long a delete's tombstone is kept.
	TombstoneGraceS float64 `yaml:"tombstone_grace_s"`
	// ReshardGraceS is how long after a new shard map is published the
	// old one is still served and written to, so routers and agents can
	// move over; then its replicas drop it.
	ReshardGraceS float64 `yaml:"reshard_grace_s"`
}

// ReplicasOf returns the number of replicas of shard s.
func (x Index) ReplicasOf(s int) int {
	if slices.Contains(x.HotShards, s) {
		return x.HotReplicas
	}
	return x.Replicas
}

// Batch says when an agent flushes buffered mutations: when MaxMutations are
// buffered or MaxDelayMs after the first one, whichever comes first.
type Batch struct {
	MaxMutations int     `yaml:"max_mutations"`
	MaxDelayMs   float64 `yaml:"max_delay_ms"`
}

// Router configures request routing.
type Router struct {
	Replicas int `yaml:"replicas"`
	// Policy is the routing policy; see Policies.
	Policy string `yaml:"policy"`
	Score  Score  `yaml:"score"`
	Lookup Lookup `yaml:"lookup"`
	// LoadSampleMs is how often each agent sends its worker's load to the
	// routers.
	LoadSampleMs float64 `yaml:"load_sample_ms"`
	// Cells is the number of cells for policy "cells": workers are split
	// into this many groups, each served by its own full-replica routers.
	Cells int `yaml:"cells"`
	// FullReplicaThreads is how many goroutines apply mutations to each
	// live full-replica router's copy of the index (its partitions, by
	// worker); left out, one. Simulation runs keep one copy per router.
	FullReplicaThreads int `yaml:"full_replica_threads,omitempty"`
}

// Score weighs the routing cost α·new_prefill_tokens + β·queued_tokens.
// Workers whose load exceeds (1+ε)·mean are not eligible.
type Score struct {
	Alpha   float64 `yaml:"alpha"`
	Beta    float64 `yaml:"beta"`
	Epsilon float64 `yaml:"epsilon"`
}

// Lookup configures index lookups.
type Lookup struct {
	// Parallelism is the number of segment lookups in flight per request.
	Parallelism int `yaml:"parallelism"`
	// HedgeAfterQuantile sends a second request to another replica once the
	// first has taken longer than this quantile of recent latencies.
	HedgeAfterQuantile float64 `yaml:"hedge_after_quantile"`
	// TimeoutMs is how long a router waits for a segment lookup before
	// treating the segment as unmatched.
	TimeoutMs float64 `yaml:"timeout_ms"`
	// ReplicaChoice is which replica of a shard a lookup goes to:
	// "fastest" (lowest recent mean latency; also when left out) or
	// "two_choices" (the less busy of two drawn at random).
	ReplicaChoice string `yaml:"replica_choice,omitempty"`
	// CacheTTLMs, if positive, turns on the router's segment cache: each
	// segment's index answer is reused for that long, for at most
	// CacheEntries segments. Both are left out of a resolved configuration
	// when the cache is off.
	CacheTTLMs   float64 `yaml:"cache_ttl_ms,omitempty"`
	CacheEntries int     `yaml:"cache_entries,omitempty"`
	// BatchByShard, if true, sends all of a request's segments the cache
	// cannot answer at once, in one call per owning shard, instead of one
	// call per segment with at most Parallelism in flight. Decisions are
	// the same; the number of calls, and the segments asked about, differ.
	// Left out of a resolved configuration when false.
	BatchByShard bool `yaml:"batch_by_shard,omitempty"`
}

// Membership configures the leases that tell routers which workers are
// alive: each agent renews every RenewMs; a lease not renewed within
// LeaseTTLMs expires; and no router may choose a worker more than GraceMs
// after its lease expired (the time the news takes to reach the routers).
type Membership struct {
	LeaseTTLMs float64 `yaml:"lease_ttl_ms"`
	RenewMs    float64 `yaml:"renew_ms"`
	GraceMs    float64 `yaml:"grace_ms"`
	// MaxFreezeMs is how long a router keeps its last view of which
	// workers are alive while the membership store is unreachable, before
	// it stops trusting cache knowledge and routes by load alone; 0 keeps
	// the view for ever.
	MaxFreezeMs float64 `yaml:"max_freeze_ms"`
}

// Network is the simulated network model used in DES mode.
type Network struct {
	Latency Latency `yaml:"latency"`
	// Loss, Duplicate and Reorder are per-message probabilities.
	Loss      float64 `yaml:"loss"`
	Duplicate float64 `yaml:"duplicate"`
	Reorder   float64 `yaml:"reorder"`
}

// Latency is a one-way message latency distribution. For "lognormal" it is
// given by its median and 99th percentile; for "constant" every message takes
// MedianUs and P99Us must equal it.
type Latency struct {
	Dist     string  `yaml:"dist"`
	MedianUs float64 `yaml:"median_us"`
	P99Us    float64 `yaml:"p99_us"`
}

// Policies returns the valid router.policy values.
func Policies() []string {
	return []string{"random", "least_loaded", "approximate", "full_replica", "shared_store", "cells", "cairn", "oracle"}
}

// Default returns the configuration that unset fields fall back to. The
// cost-model coefficients are synthetic placeholders, not measurements.
func Default() Config {
	return Config{
		DurationS: 600,
		WarmupS:   120,
		Fleet: Fleet{
			Workers:        1024,
			CapacityBlocks: 30000,
			MaxConcurrency: 16,
			CostModel: CostModel{
				Kind: "linear_attn", AMs: 5.0, BUsPerTok: 60.0, CNsPerTok2: 0.5, TDecodeMs: 20.0,
				Provenance: "synthetic",
			},
		},
		Namespace: Namespace{ModelID: "sim-8b", ModelRevision: "v0", KVLayout: "bf16", BlockSize: 16},
		Workload: Workload{TimeScale: 1.0, Synthetic: Synthetic{
			Arrival:       Arrival{Process: "poisson", RatePerS: 20, HighRatePerS: 60, MeanLowS: 30, MeanHighS: 10},
			SystemPrompts: PromptPool{Count: 50, ZipfS: 1.0, Tokens: 1024},
			Documents:     DocumentPool{Count: 500, ZipfS: 0.8, Tokens: 2048, Probability: 0.3},
			Conversations: Conversations{
				MeanTurns: 3, UserTokensMin: 64, UserTokensMax: 512, OutputTokensMin: 64, OutputTokensMax: 512,
				ThinkTimeS: 10,
			},
		}, Conversations: ConversationWorkload{
			RatePerS: 2, SystemPrompts: PromptPool{Count: 4, ZipfS: 1.0, Tokens: 256},
			ContextTokensMin: 2048, ContextTokensMax: 8192, MeanTurns: 8,
			UserTokensMin: 32, UserTokensMax: 256, OutputTokensMin: 64, OutputTokensMax: 512,
			ThinkTimeS: 5, MaxContextTokens: 16384,
		}, Mutations: Mutations{RatePerWorker: 500, BlocksPerWorker: 30000, ChainBlocks: 64}},
		Index: Index{
			Shards: 8, Replicas: 2, SegmentLen: 16, VnodesPerNode: 64,
			Batch:               Batch{MaxMutations: 256, MaxDelayMs: 5},
			ReplayBufferBatches: 1024, AntiEntropyIntervalS: 30,
			RetransmitMs: 50, ReorderWindow: 64, ReplayRetryMs: 20, TombstoneGraceS: 10, ReshardGraceS: 30,
		},
		Router: Router{
			Replicas:     2,
			Policy:       "cairn",
			Score:        Score{Alpha: 1.0, Beta: 1.0, Epsilon: 0.25},
			Lookup:       Lookup{Parallelism: 4, HedgeAfterQuantile: 0.95, TimeoutMs: 50},
			LoadSampleMs: 100,
			Cells:        4,
		},
		Membership: Membership{LeaseTTLMs: 3000, RenewMs: 1000, GraceMs: 500, MaxFreezeMs: 30000},
		Network:    Network{Latency: Latency{Dist: "lognormal", MedianUs: 200, P99Us: 2000}},
	}
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// Marshal returns the configuration as YAML that Parse accepts and that
// reproduces it exactly. Sections that do not apply to the run (the
// simulated network in live mode, the synthetic generator for a trace) are
// left out: Parse refuses them, and they hold only defaults.
func (c *Config) Marshal() ([]byte, error) {
	var doc yaml.Node
	if err := doc.Encode(c); err != nil {
		return nil, err
	}
	if c.Mode != ModeDES {
		dropKey(&doc, "network")
	}
	if w := mappingValue(&doc, "workload"); w != nil {
		if c.Workload.Kind != "synthetic" {
			dropKey(w, "synthetic")
		}
		if c.Workload.Kind != "conversations" {
			dropKey(w, "conversations")
		}
		if c.Workload.Kind != "mutations" {
			dropKey(w, "mutations")
		}
	}
	return yaml.Marshal(&doc)
}

// mappingValue returns the value under key in mapping node m, or nil.
func mappingValue(m *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// dropKey removes key and its value from mapping node m.
func dropKey(m *yaml.Node, key string) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content = append(m.Content[:i], m.Content[i+2:]...)
			return
		}
	}
}

// FaultKinds lists the kinds of injectable fault.
func FaultKinds() []string {
	return []string{
		"link_loss",         // messages from one group of nodes to another dropped with a probability
		"partition",         // every message between two groups dropped, both ways
		"link_delay",        // messages from one group to another delayed by delay_ms
		"worker_crash",      // workers stop for good
		"worker_restart",    // workers stop, and come back empty at until_s
		"cache_clear",       // workers drop their cached blocks
		"agent_restart",     // agents stop while their workers keep serving, and restart at until_s
		"engine_event_loss", // workers' cache events lost on the way to their agents
		"replica_restart",   // an index replica stops, and comes back empty at until_s
		"registry_down",     // the lease registry is unreachable
		"reshard",           // a new shard map with shards shards is published
	}
}

// Fault is one injected fault. Which fields apply depends on the kind.
type Fault struct {
	Kind string `yaml:"kind"`
	// AtS is when the fault starts; UntilS, for faults that end, when it
	// heals (or the stopped component restarts).
	AtS    float64 `yaml:"at_s"`
	UntilS float64 `yaml:"until_s,omitempty"`
	// Workers names the affected workers; if empty, Count workers are
	// chosen from the run's fault stream (0 means every worker).
	Workers []int `yaml:"workers,omitempty"`
	Count   int   `yaml:"count,omitempty"`
	// Node is the affected replica for replica_restart, e.g. replica-0-1.
	Node string `yaml:"node,omitempty"`
	// From and To select the links of link_loss, partition and link_delay:
	// a group (agents, replicas, routers, registry, workers) or a node name,
	// optionally ending in * to match a prefix (replica-0-*).
	From string `yaml:"from,omitempty"`
	To   string `yaml:"to,omitempty"`
	// Probability is the chance a message is dropped (link_loss) or an
	// engine event is lost (engine_event_loss).
	Probability float64 `yaml:"probability,omitempty"`
	DelayMs     float64 `yaml:"delay_ms,omitempty"`
	// Shards is the new shard count for reshard; DelayMs, for reshard, is
	// how late routers learn of the new map (a stale map at the routers).
	Shards int `yaml:"shards,omitempty"`
}
