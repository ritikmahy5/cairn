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
	// Network is the simulated network; only valid in DES mode.
	Network Network `yaml:"network"`
	// Faults lists fault injections. Fault injection is not implemented yet,
	// so the list must be empty.
	Faults []yaml.Node `yaml:"faults"`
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
// prefill takes a + b·n_new + c·n_new·n_ctx and each output token takes
// t_decode.
type CostModel struct {
	Kind       string  `yaml:"kind"`
	AMs        float64 `yaml:"a_ms"`
	BUsPerTok  float64 `yaml:"b_us_per_tok"`
	CNsPerTok2 float64 `yaml:"c_ns_per_tok2"`
	TDecodeMs  float64 `yaml:"t_decode_ms"`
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
	// Kind is "mooncake" (replay a recorded trace) or "synthetic".
	Kind string `yaml:"kind"`
	// Path is the trace file for kind "mooncake".
	Path string `yaml:"path"`
	// TimeScale multiplies inter-arrival times; below 1 replays faster.
	TimeScale float64 `yaml:"time_scale"`
}

// Index configures the index tier.
type Index struct {
	Shards   int `yaml:"shards"`
	Replicas int `yaml:"replicas"`
	// SegmentLen is the number of consecutive blocks of a chain stored
	// together on one shard.
	SegmentLen    int   `yaml:"segment_len"`
	VnodesPerNode int   `yaml:"vnodes_per_node"`
	Batch         Batch `yaml:"batch"`
	// ReplayBufferBatches is how many batches per stream an agent keeps for
	// replay.
	ReplayBufferBatches  int     `yaml:"replay_buffer_batches"`
	AntiEntropyIntervalS float64 `yaml:"anti_entropy_interval_s"`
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
		Workload:  Workload{TimeScale: 1.0},
		Index: Index{
			Shards: 8, Replicas: 2, SegmentLen: 16, VnodesPerNode: 64,
			Batch:               Batch{MaxMutations: 256, MaxDelayMs: 5},
			ReplayBufferBatches: 1024, AntiEntropyIntervalS: 30,
		},
		Router: Router{
			Replicas: 2,
			Policy:   "cairn",
			Score:    Score{Alpha: 1.0, Beta: 1.0, Epsilon: 0.25},
			Lookup:   Lookup{Parallelism: 4, HedgeAfterQuantile: 0.95},
		},
		Network: Network{Latency: Latency{Dist: "lognormal", MedianUs: 200, P99Us: 2000}},
	}
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
