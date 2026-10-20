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
func (c *Config) Validate() error {
	errs := c.validateFields()
	errs = append(errs, c.validateSweep()...)
	return errors.Join(errs...)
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
	v.nonNegative("warmup_s", c.WarmupS)
	if c.WarmupS >= c.DurationS {
		v.add("warmup_s", "must be less than duration_s (%g); got %g", c.DurationS, c.WarmupS)
	}

	v.atLeast("fleet.workers", c.Fleet.Workers, 1)
	v.atLeast("fleet.capacity_blocks", c.Fleet.CapacityBlocks, 1)
	v.atLeast("fleet.max_concurrency", c.Fleet.MaxConcurrency, 1)
	cm := c.Fleet.CostModel
	v.oneOf("fleet.cost_model.kind", cm.Kind, "linear_attn")
	v.nonNegative("fleet.cost_model.a_ms", cm.AMs)
	v.nonNegative("fleet.cost_model.b_us_per_tok", cm.BUsPerTok)
	v.nonNegative("fleet.cost_model.c_ns_per_tok2", cm.CNsPerTok2)
	v.nonNegative("fleet.cost_model.t_decode_ms", cm.TDecodeMs)
	if run, calibrated := strings.CutPrefix(cm.Provenance, "calibrated:"); cm.Provenance != "synthetic" && (!calibrated || run == "") {
		v.add("fleet.cost_model.provenance", `must be "synthetic" or "calibrated:<run-id>"; got %q`, cm.Provenance)
	}

	if c.Namespace.ModelID == "" {
		v.add("namespace.model_id", "must not be empty")
	}
	if c.Namespace.BlockSize < 1 {
		v.add("namespace.block_size", "must be at least 1")
	}

	v.oneOf("workload.kind", c.Workload.Kind, "mooncake", "synthetic")
	switch c.Workload.Kind {
	case "mooncake":
		if c.Workload.Path == "" {
			v.add("workload.path", `is required when workload.kind is "mooncake"`)
		}
	case "synthetic":
		if c.Workload.Path != "" {
			v.add("workload.path", `must be empty when workload.kind is "synthetic"; got %q`, c.Workload.Path)
		}
	}
	v.positive("workload.time_scale", c.Workload.TimeScale)

	ix := c.Index
	v.atLeast("index.shards", ix.Shards, 1)
	v.atLeast("index.replicas", ix.Replicas, 1)
	v.atLeast("index.segment_len", ix.SegmentLen, 1)
	v.atLeast("index.vnodes_per_node", ix.VnodesPerNode, 1)
	v.atLeast("index.batch.max_mutations", ix.Batch.MaxMutations, 1)
	v.nonNegative("index.batch.max_delay_ms", ix.Batch.MaxDelayMs)
	v.atLeast("index.replay_buffer_batches", ix.ReplayBufferBatches, 1)
	v.positive("index.anti_entropy_interval_s", ix.AntiEntropyIntervalS)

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

	if c.Mode == ModeDES {
		lat := c.Network.Latency
		switch lat.Dist {
		case "lognormal":
			v.positive("network.latency.median_us", lat.MedianUs)
			if lat.P99Us < lat.MedianUs {
				v.add("network.latency.p99_us", "must be at least median_us (%g); got %g", lat.MedianUs, lat.P99Us)
			}
		case "constant":
			v.nonNegative("network.latency.median_us", lat.MedianUs)
			if lat.P99Us != lat.MedianUs {
				v.add("network.latency.p99_us", "must equal median_us (%g) for a constant distribution; got %g", lat.MedianUs, lat.P99Us)
			}
		default:
			v.oneOf("network.latency.dist", lat.Dist, "lognormal", "constant")
		}
		v.probability("network.loss", c.Network.Loss)
		v.probability("network.duplicate", c.Network.Duplicate)
		v.probability("network.reorder", c.Network.Reorder)
	}

	if len(c.Faults) > 0 {
		v.add("faults", "fault injection is not supported yet; the list must be empty")
	}
	return v.errs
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
