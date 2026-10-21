// Package sim simulates the serving workers of an LLM fleet: a paged KV
// cache per worker with prefix reuse and LRU eviction, a request queue, and
// a cost model for prefill and decode time. It emits the same kind of cache
// events a real engine does, so the agent and index see realistic input,
// and it records ground truth: what each worker really had cached.
package sim

import (
	"fmt"
	"math"
	"time"
)

// CostModel gives simulated service times. Prefill of n new tokens in a
// context of m tokens takes Base + PerToken·n + Attention·n·m + Context·m,
// and each output token takes Decode. The context term is the cost of
// reading the cached part of the prompt, which a measured engine shows even
// when few tokens are new. All arithmetic is in integers (nanoseconds and
// picoseconds), so service times are identical on every architecture.
type CostModel struct {
	baseNs        int64
	perTokenPs    int64
	attentionPsN2 int64 // per new token per context token
	contextPs     int64 // per context token
	decodeNs      int64
}

// NewCostModel converts coefficients in configuration units: a in
// milliseconds, b in microseconds per token, c in nanoseconds per token²,
// d in microseconds per context token, decode in milliseconds per output
// token.
func NewCostModel(aMs, bUsPerTok, cNsPerTok2, dUsPerCtxTok, decodeMs float64) (CostModel, error) {
	conv := func(name string, v, scale float64) (int64, error) {
		x := math.Round(v * scale)
		if math.IsNaN(x) || x < 0 || x > math.MaxInt64/1e6 {
			return 0, fmt.Errorf("sim: cost model %s = %g is negative or too large", name, v)
		}
		return int64(x), nil
	}
	var c CostModel
	var err error
	if c.baseNs, err = conv("a_ms", aMs, 1e6); err != nil {
		return CostModel{}, err
	}
	if c.perTokenPs, err = conv("b_us_per_tok", bUsPerTok, 1e6); err != nil {
		return CostModel{}, err
	}
	if c.attentionPsN2, err = conv("c_ns_per_tok2", cNsPerTok2, 1e3); err != nil {
		return CostModel{}, err
	}
	if c.contextPs, err = conv("d_us_per_ctx_tok", dUsPerCtxTok, 1e6); err != nil {
		return CostModel{}, err
	}
	if c.decodeNs, err = conv("t_decode_ms", decodeMs, 1e6); err != nil {
		return CostModel{}, err
	}
	return c, nil
}

// Prefill returns the time to prefill newTokens tokens in a context of
// ctxTokens tokens.
func (c CostModel) Prefill(newTokens, ctxTokens int) time.Duration {
	n, m := int64(newTokens), int64(ctxTokens)
	return time.Duration(c.baseNs + (c.perTokenPs*n+c.attentionPsN2*n*m+c.contextPs*m)/1000)
}

// Decode returns the time to generate outTokens tokens.
func (c CostModel) Decode(outTokens int) time.Duration {
	return time.Duration(c.decodeNs * int64(outTokens))
}
