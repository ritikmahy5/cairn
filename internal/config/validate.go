package config

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
)

var experimentName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// Validate checks every field and returns all problems found, each a
// *FieldError naming the field. Checks that depend on which keys a document
// spelled out (required fields, network settings in live mode) are made by
// Load and Parse.
//
// With a sweep, every run it expands to is validated, so a combination such
// as warmup_s=500 with duration_s=200 is caught even though each value is
// valid on its own.
func (c *Config) Validate() error {
	if errs := c.validateSweepAxes(); len(errs) > 0 {
		// The points cannot be built; report the unswept fields as they stand.
		return errors.Join(append(errs, c.validateFields()...)...)
	}
	return errors.Join(c.validatePoints()...)
}

// validateFields checks every field except the sweep.
func (c *Config) validateFields() []error {
	v := &validator{}

	if !experimentName.MatchString(c.Experiment) {
		v.add("experiment", "must be lowercase letters, digits and dashes, starting with a letter or digit; got %q", c.Experiment)
	}
	if c.Mode != ModeDES && c.Mode != ModeLive {
		v.add("mode", `must be "des" or "live"; got %q`, c.Mode)
	}
	v.positive("duration_s", c.DurationS)
	v.fitsNanos("duration_s", c.DurationS, 1e9)
	v.nonNegative("warmup_s", c.WarmupS)
	v.fitsNanos("warmup_s", c.WarmupS, 1e9)
	if c.WarmupS >= c.DurationS {
		v.add("warmup_s", "must be less than duration_s (%g); got %g", c.DurationS, c.WarmupS)
	}

	v.atLeast("fleet.workers", c.Fleet.Workers, 1)
	v.atLeast("fleet.capacity_blocks", c.Fleet.CapacityBlocks, 1)
	v.atLeast("fleet.max_concurrency", c.Fleet.MaxConcurrency, 1)
	cm := c.Fleet.CostModel
	v.oneOf("fleet.cost_model.kind", cm.Kind, "linear_attn")
	v.nonNegative("fleet.cost_model.a_ms", cm.AMs)
	v.fitsNanos("fleet.cost_model.a_ms", cm.AMs, 1e6)
	v.nonNegative("fleet.cost_model.b_us_per_tok", cm.BUsPerTok)
	v.nonNegative("fleet.cost_model.c_ns_per_tok2", cm.CNsPerTok2)
	v.nonNegative("fleet.cost_model.d_us_per_ctx_tok", cm.DUsPerCtxTok)
	v.nonNegative("fleet.cost_model.t_decode_ms", cm.TDecodeMs)
	v.fitsNanos("fleet.cost_model.t_decode_ms", cm.TDecodeMs, 1e6)
	if run, calibrated := strings.CutPrefix(cm.Provenance, "calibrated:"); cm.Provenance != "synthetic" && (!calibrated || run == "") {
		v.add("fleet.cost_model.provenance", `must be "synthetic" or "calibrated:<run-id>"; got %q`, cm.Provenance)
	}

	if c.Namespace.ModelID == "" {
		v.add("namespace.model_id", "must not be empty")
	}
	if c.Namespace.BlockSize < 1 {
		v.add("namespace.block_size", "must be at least 1")
	}

	v.oneOf("workload.kind", c.Workload.Kind, "mooncake", "synthetic", "conversations", "mutations")
	switch c.Workload.Kind {
	case "mooncake":
		if c.Workload.Path == "" {
			v.add("workload.path", `is required when workload.kind is "mooncake"`)
		}
	case "synthetic", "conversations", "mutations":
		if c.Workload.Path != "" {
			v.add("workload.path", `must be empty when workload.kind is %q; got %q`, c.Workload.Kind, c.Workload.Path)
		}
	}
	if c.Workload.Kind == "mutations" {
		mu := c.Workload.Mutations
		if c.Mode != ModeLive {
			v.add("workload.kind", `"mutations" drives deployed replicas; it requires mode "live"`)
		}
		v.positive("workload.mutations.rate_per_worker", mu.RatePerWorker)
		v.atLeast("workload.mutations.chain_blocks", mu.ChainBlocks, 1)
		v.atLeast("workload.mutations.blocks_per_worker", mu.BlocksPerWorker, mu.ChainBlocks)
	}
	v.positive("workload.time_scale", c.Workload.TimeScale)
	if c.Workload.Kind == "synthetic" {
		v.synthetic(&c.Workload.Synthetic)
	}
	if c.Workload.Kind == "conversations" {
		v.conversations(&c.Workload.Conversations, c.Fleet.CapacityBlocks*int(c.Namespace.BlockSize))
	}

	ix := c.Index
	v.atLeast("index.shards", ix.Shards, 1)
	v.atLeast("index.replicas", ix.Replicas, 1)
	if len(ix.HotShards) > 0 || ix.HotReplicas != 0 {
		v.atLeast("index.hot_replicas", ix.HotReplicas, 1)
		if len(ix.HotShards) == 0 {
			v.add("index.hot_shards", "must list at least one shard when index.hot_replicas is set")
		}
	}
	for i, s := range ix.HotShards {
		field := fmt.Sprintf("index.hot_shards[%d]", i)
		if s < 0 || s >= ix.Shards {
			v.add(field, "shard %d is not one of the %d shards", s, ix.Shards)
		}
		if slices.Contains(ix.HotShards[:i], s) {
			v.add(field, "shard %d is listed twice", s)
		}
	}
	v.atLeast("index.segment_len", ix.SegmentLen, 1)
	v.atLeast("index.vnodes_per_node", ix.VnodesPerNode, 1)
	v.atLeast("index.batch.max_mutations", ix.Batch.MaxMutations, 1)
	v.nonNegative("index.batch.max_delay_ms", ix.Batch.MaxDelayMs)
	v.fitsNanos("index.batch.max_delay_ms", ix.Batch.MaxDelayMs, 1e6)
	v.atLeast("index.replay_buffer_batches", ix.ReplayBufferBatches, 1)
	v.nonNegative("index.anti_entropy_interval_s", ix.AntiEntropyIntervalS) // 0 turns anti-entropy off
	v.fitsNanos("index.anti_entropy_interval_s", ix.AntiEntropyIntervalS, 1e9)
	v.positive("index.retransmit_ms", ix.RetransmitMs)
	v.fitsNanos("index.retransmit_ms", ix.RetransmitMs, 1e6)
	v.nonNegative("index.retransmit_max_ms", ix.RetransmitMaxMs) // 0: the default
	v.fitsNanos("index.retransmit_max_ms", ix.RetransmitMaxMs, 1e6)
	if ix.RetransmitMaxMs != 0 && ix.RetransmitMaxMs < ix.RetransmitMs {
		v.add("index.retransmit_max_ms", "must be at least index.retransmit_ms (%v), got %v", ix.RetransmitMs, ix.RetransmitMaxMs)
	}
	v.atLeast("index.reorder_window", ix.ReorderWindow, 1)
	v.positive("index.replay_retry_ms", ix.ReplayRetryMs)
	v.fitsNanos("index.replay_retry_ms", ix.ReplayRetryMs, 1e6)
	v.positive("index.tombstone_grace_s", ix.TombstoneGraceS)
	v.positive("index.reshard_grace_s", ix.ReshardGraceS)
	v.fitsNanos("index.reshard_grace_s", ix.ReshardGraceS, 1e9)
	v.fitsNanos("index.tombstone_grace_s", ix.TombstoneGraceS, 1e9)

	r := c.Router
	v.atLeast("router.replicas", r.Replicas, 1)
	v.oneOf("router.policy", r.Policy, Policies()...)
	if r.Policy == "oracle" && c.Mode != ModeDES {
		v.add("router.policy", `"oracle" reads every worker's true cache, which only the simulator can do; it requires mode "des"`)
	}
	if r.Policy == "shared_store" && c.Mode != ModeLive {
		v.add("router.policy", `"shared_store" needs a real external store; it requires mode "live"`)
	}
	v.nonNegative("router.score.alpha", r.Score.Alpha)
	v.nonNegative("router.score.beta", r.Score.Beta)
	v.nonNegative("router.score.epsilon", r.Score.Epsilon)
	v.atLeast("router.lookup.parallelism", r.Lookup.Parallelism, 1)
	if q := r.Lookup.HedgeAfterQuantile; !(q > 0 && q <= 1) {
		v.add("router.lookup.hedge_after_quantile", "must be in (0, 1]; got %g", q)
	}
	switch r.Lookup.ReplicaChoice {
	case "", "fastest", "two_choices":
	default:
		v.add("router.lookup.replica_choice", `must be "fastest" or "two_choices"; got %q`, r.Lookup.ReplicaChoice)
	}
	v.nonNegative("router.lookup.cache_ttl_ms", r.Lookup.CacheTTLMs) // 0: no cache
	v.fitsNanos("router.lookup.cache_ttl_ms", r.Lookup.CacheTTLMs, 1e6)
	switch {
	case r.Lookup.CacheTTLMs > 0:
		v.atLeast("router.lookup.cache_entries", r.Lookup.CacheEntries, 1)
	case r.Lookup.CacheEntries != 0:
		v.add("router.lookup.cache_entries", "has no effect without router.lookup.cache_ttl_ms; got %d", r.Lookup.CacheEntries)
	}
	v.positive("router.lookup.timeout_ms", r.Lookup.TimeoutMs)
	v.fitsNanos("router.lookup.timeout_ms", r.Lookup.TimeoutMs, 1e6)
	if r.Lookup.BatchByShard && r.Policy != "cairn" && r.Policy != "shared_store" {
		v.add("router.lookup.batch_by_shard", `batches index lookups, which only policies "cairn" and "shared_store" make; got policy %q`, r.Policy)
	}
	v.positive("router.load_sample_ms", r.LoadSampleMs)
	if r.FullReplicaThreads < 0 || r.FullReplicaThreads > 0 && r.Policy != "full_replica" {
		v.add("router.full_replica_threads", `applies only to router.policy "full_replica" and must not be negative; got %d`, r.FullReplicaThreads)
	}
	if r.Policy == "cells" {
		v.atLeast("router.cells", r.Cells, 1)
		if r.Cells > c.Fleet.Workers {
			v.add("router.cells", "must not exceed fleet.workers (%d), or some cells have no workers; got %d", c.Fleet.Workers, r.Cells)
		}
	}
	v.fitsNanos("router.load_sample_ms", r.LoadSampleMs, 1e6)

	mb := c.Membership
	v.positive("membership.lease_ttl_ms", mb.LeaseTTLMs)
	if c.Mode == ModeLive && math.Mod(mb.LeaseTTLMs, 1000) != 0 {
		v.add("membership.lease_ttl_ms", "must be a whole number of seconds in live mode, where leases are etcd leases; got %g", mb.LeaseTTLMs)
	}
	v.fitsNanos("membership.lease_ttl_ms", mb.LeaseTTLMs, 1e6)
	v.positive("membership.renew_ms", mb.RenewMs)
	if mb.RenewMs >= mb.LeaseTTLMs {
		v.add("membership.renew_ms", "must be less than lease_ttl_ms (%g) or leases expire between renewals; got %g", mb.LeaseTTLMs, mb.RenewMs)
	}
	v.nonNegative("membership.grace_ms", mb.GraceMs)
	v.nonNegative("membership.max_freeze_ms", mb.MaxFreezeMs)
	v.fitsNanos("membership.max_freeze_ms", mb.MaxFreezeMs, 1e6)
	v.fitsNanos("membership.grace_ms", mb.GraceMs, 1e6)

	if c.Mode == ModeDES {
		lat := c.Network.Latency
		switch lat.Dist {
		case "lognormal":
			v.positive("network.latency.median_us", lat.MedianUs)
			v.fitsNanos("network.latency.median_us", lat.MedianUs, 1e3)
			if v.finite("network.latency.p99_us", lat.P99Us) && lat.P99Us < lat.MedianUs {
				v.add("network.latency.p99_us", "must be at least median_us (%g); got %g", lat.MedianUs, lat.P99Us)
			}
			v.fitsNanos("network.latency.p99_us", lat.P99Us, 1e3)
		case "constant":
			v.nonNegative("network.latency.median_us", lat.MedianUs)
			v.fitsNanos("network.latency.median_us", lat.MedianUs, 1e3)
			if v.finite("network.latency.p99_us", lat.P99Us) && lat.P99Us != lat.MedianUs {
				v.add("network.latency.p99_us", "must equal median_us (%g) for a constant distribution; got %g", lat.MedianUs, lat.P99Us)
			}
		default:
			v.oneOf("network.latency.dist", lat.Dist, "lognormal", "constant")
		}
		v.probability("network.loss", c.Network.Loss)
		v.probability("network.duplicate", c.Network.Duplicate)
		v.probability("network.reorder", c.Network.Reorder)
	}

	for i := range c.Faults {
		v.fault(c, fmt.Sprintf("faults[%d].", i), &c.Faults[i])
	}
	return v.errs
}

// synthetic checks the synthetic workload generator's settings.
// conversations checks kind "conversations"; cacheTokens is one worker's
// cache in tokens, which every request must fit in.
func (v *validator) conversations(w *ConversationWorkload, cacheTokens int) {
	const p = "workload.conversations."
	v.positive(p+"rate_per_s", w.RatePerS)
	v.atLeast(p+"system_prompts.count", w.SystemPrompts.Count, 1)
	v.nonNegative(p+"system_prompts.zipf_s", w.SystemPrompts.ZipfS)
	v.atLeast(p+"system_prompts.tokens", w.SystemPrompts.Tokens, 0)
	v.atLeast(p+"context_tokens_min", w.ContextTokensMin, 0)
	if w.ContextTokensMax < w.ContextTokensMin {
		v.add(p+"context_tokens_max", "must be at least context_tokens_min (%d); got %d", w.ContextTokensMin, w.ContextTokensMax)
	}
	if !(w.MeanTurns >= 1) || math.IsInf(w.MeanTurns, 0) {
		v.add(p+"mean_turns", "must be a finite number of at least 1; got %g", w.MeanTurns)
	}
	v.atLeast(p+"user_tokens_min", w.UserTokensMin, 1)
	if w.UserTokensMax < w.UserTokensMin {
		v.add(p+"user_tokens_max", "must be at least user_tokens_min (%d); got %d", w.UserTokensMin, w.UserTokensMax)
	}
	v.atLeast(p+"output_tokens_min", w.OutputTokensMin, 0)
	if w.OutputTokensMax < w.OutputTokensMin {
		v.add(p+"output_tokens_max", "must be at least output_tokens_min (%d); got %d", w.OutputTokensMin, w.OutputTokensMax)
	}
	v.nonNegative(p+"think_time_s", w.ThinkTimeS)
	v.fitsNanos(p+"think_time_s", w.ThinkTimeS, 1e9)
	first := w.SystemPrompts.Tokens + w.ContextTokensMax + w.UserTokensMax + w.OutputTokensMax
	switch {
	case w.MaxContextTokens < first:
		v.add(p+"max_context_tokens", "must leave room for the longest first turn (system prompt + context_tokens_max + "+
			"user_tokens_max + output_tokens_max = %d); got %d", first, w.MaxContextTokens)
	case w.MaxContextTokens > cacheTokens:
		v.add(p+"max_context_tokens", "must fit in one worker's cache (fleet.capacity_blocks × namespace.block_size = %d tokens); got %d",
			cacheTokens, w.MaxContextTokens)
	}
	if w.TokenMax < w.TokenMin {
		v.add(p+"token_max", "must be at least token_min (%d); got %d", w.TokenMin, w.TokenMax)
	}
}

func (v *validator) synthetic(s *Synthetic) {
	const p = "workload.synthetic."
	a := s.Arrival
	v.oneOf(p+"arrival.process", a.Process, "poisson", "mmpp")
	v.positive(p+"arrival.rate_per_s", a.RatePerS)
	if a.Process == "mmpp" {
		v.positive(p+"arrival.high_rate_per_s", a.HighRatePerS)
		v.positive(p+"arrival.mean_low_s", a.MeanLowS)
		v.fitsNanos(p+"arrival.mean_low_s", a.MeanLowS, 1e9)
		v.positive(p+"arrival.mean_high_s", a.MeanHighS)
		v.fitsNanos(p+"arrival.mean_high_s", a.MeanHighS, 1e9)
	}
	v.atLeast(p+"system_prompts.count", s.SystemPrompts.Count, 1)
	v.nonNegative(p+"system_prompts.zipf_s", s.SystemPrompts.ZipfS)
	v.atLeast(p+"system_prompts.tokens", s.SystemPrompts.Tokens, 1)
	v.atLeast(p+"documents.count", s.Documents.Count, 1)
	v.nonNegative(p+"documents.zipf_s", s.Documents.ZipfS)
	v.atLeast(p+"documents.tokens", s.Documents.Tokens, 1)
	if pr := s.Documents.Probability; !(pr >= 0 && pr <= 1) {
		v.add(p+"documents.probability", "must be in [0, 1]; got %g", pr)
	}
	cv := s.Conversations
	if !(cv.MeanTurns >= 1) || math.IsInf(cv.MeanTurns, 0) {
		v.add(p+"conversations.mean_turns", "must be a finite number of at least 1; got %g", cv.MeanTurns)
	}
	v.atLeast(p+"conversations.user_tokens_min", cv.UserTokensMin, 1)
	if cv.UserTokensMax < cv.UserTokensMin {
		v.add(p+"conversations.user_tokens_max", "must be at least user_tokens_min (%d); got %d", cv.UserTokensMin, cv.UserTokensMax)
	}
	v.atLeast(p+"conversations.output_tokens_min", cv.OutputTokensMin, 0)
	if cv.OutputTokensMax < cv.OutputTokensMin {
		v.add(p+"conversations.output_tokens_max", "must be at least output_tokens_min (%d); got %d", cv.OutputTokensMin, cv.OutputTokensMax)
	}
	v.nonNegative(p+"conversations.think_time_s", cv.ThinkTimeS)
	v.fitsNanos(p+"conversations.think_time_s", cv.ThinkTimeS, 1e9)
}

type validator struct{ errs []error }

func (v *validator) add(field, format string, args ...any) {
	v.errs = append(v.errs, &FieldError{Field: field, Msg: fmt.Sprintf(format, args...)})
}

func (v *validator) atLeast(field string, got, least int) {
	if got < least {
		v.add(field, "must be at least %d; got %d", least, got)
	}
}

func (v *validator) finite(field string, got float64) bool {
	if math.IsNaN(got) || math.IsInf(got, 0) {
		v.add(field, "must be a finite number; got %g", got)
		return false
	}
	return true
}

func (v *validator) positive(field string, got float64) {
	if v.finite(field, got) && got <= 0 {
		v.add(field, "must be greater than 0; got %g", got)
	}
}

func (v *validator) nonNegative(field string, got float64) {
	if v.finite(field, got) && got < 0 {
		v.add(field, "must not be negative; got %g", got)
	}
}

// fitsNanos reports values that overflow a 64-bit nanosecond count once
// multiplied by nsPerUnit (1e9 for seconds, 1e6 for milliseconds, ...).
// Non-finite values are left to the finite check.
func (v *validator) fitsNanos(field string, got, nsPerUnit float64) {
	if !math.IsInf(got, 0) && got*nsPerUnit >= math.MaxInt64 {
		v.add(field, "is too large: %g does not fit in a 64-bit count of nanoseconds", got)
	}
}

func (v *validator) probability(field string, got float64) {
	if v.finite(field, got) && !(got >= 0 && got < 1) {
		v.add(field, "must be a probability in [0, 1); got %g", got)
	}
}

func (v *validator) oneOf(field, got string, allowed ...string) {
	if !slices.Contains(allowed, got) {
		v.add(field, "must be one of %s; got %q", quoteAll(allowed), got)
	}
}

func quoteAll(ss []string) string {
	q := make([]string, len(ss))
	for i, s := range ss {
		q[i] = fmt.Sprintf("%q", s)
	}
	return strings.Join(q, ", ")
}

// fault checks one fault injection.
func (v *validator) fault(c *Config, p string, f *Fault) {
	if c.Mode != ModeDES {
		v.add(p+"kind", "faults are injected only in simulation (mode des); live faults are injected from outside")
		return
	}
	if !slices.Contains(FaultKinds(), f.Kind) {
		v.add(p+"kind", "must be one of %s; got %q", strings.Join(FaultKinds(), ", "), f.Kind)
		return
	}
	if f.AtS < 0 || f.AtS > c.DurationS {
		v.add(p+"at_s", "must be within the run (0 to %g); got %g", c.DurationS, f.AtS)
	}
	ends := map[string]bool{"link_loss": true, "partition": true, "link_delay": true, "worker_restart": true,
		"agent_restart": true, "engine_event_loss": true, "replica_restart": true, "registry_down": true}
	if ends[f.Kind] && f.UntilS <= f.AtS {
		v.add(p+"until_s", "must be after at_s (%g) for %s; got %g", f.AtS, f.Kind, f.UntilS)
	}
	if !ends[f.Kind] && f.UntilS != 0 {
		v.add(p+"until_s", "does not apply to %s, which does not end", f.Kind)
	}
	switch f.Kind {
	case "link_loss", "partition", "link_delay":
		if f.From == "" || f.To == "" {
			v.add(p+"from", "%s needs from and to", f.Kind)
		}
	case "worker_crash", "worker_restart", "cache_clear", "agent_restart", "engine_event_loss":
		for _, w := range f.Workers {
			if w < 1 || w > c.Fleet.Workers {
				v.add(p+"workers", "worker %d is not in the fleet of %d", w, c.Fleet.Workers)
			}
		}
		if f.Count < 0 || f.Count > c.Fleet.Workers {
			v.add(p+"count", "must be 0 to %d; got %d", c.Fleet.Workers, f.Count)
		}
	case "replica_restart":
		if f.Node == "" {
			v.add(p+"node", "replica_restart needs the replica's node name")
		}
	case "reshard":
		if f.Shards < 1 {
			v.add(p+"shards", "must be at least 1; got %d", f.Shards)
		}
	}
	switch f.Kind {
	case "link_loss", "engine_event_loss":
		// 0 is allowed so a sweep can include the fault-free point.
		v.probability(p+"probability", f.Probability)
	case "link_delay":
		v.nonNegative(p+"delay_ms", f.DelayMs)
	case "reshard":
		if f.DelayMs < 0 {
			v.add(p+"delay_ms", "must not be negative; got %g", f.DelayMs)
		}
		if c.Router.Policy != "cairn" {
			v.add(p+"kind", "re-sharding needs the sharded index (router.policy cairn); got %q", c.Router.Policy)
		}
	}
}
