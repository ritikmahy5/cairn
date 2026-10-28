package results

import (
	"maps"
	"math"
	"slices"
	"time"
)

// Summary holds the metrics of one run, computed from its request records
// over the steady-state window. Ratios are nil when their denominator is
// zero. Percentiles are exact nearest-rank values over the window's
// records (the p-th percentile of n sorted values is the value at rank
// ceil(p·n)).
type Summary struct {
	SchemaVersion      int       `json:"schema_version"`
	WindowStartNs      int64     `json:"window_start_ns"`
	WindowEndNs        int64     `json:"window_end_ns"`
	Requests           int       `json:"requests"`
	AllRequests        int       `json:"all_requests"`
	TimeUnit           string    `json:"time_unit"` // "virtual" or "wall"
	PercentileOf       string    `json:"percentile_method"`
	BlockSize          int       `json:"block_size"`
	ReuseRatio         *float64  `json:"reuse_ratio"`
	OracleGap          *float64  `json:"oracle_gap"`
	FalsePositive      *float64  `json:"false_positive_reuse"`
	FalseNegative      *float64  `json:"false_negative_reuse"`
	IndexFalseNeg      *float64  `json:"index_false_negative"`
	TTFTNs             Quantiles `json:"ttft_ns"`
	QueueNs            Quantiles `json:"queue_ns"`
	LookupNs           Quantiles `json:"lookup_ns"`
	SegmentsPerRequest *float64  `json:"segments_per_request"`
	FailedSegments     int       `json:"failed_segments"`
	DeadWorkerChosen   int       `json:"dead_worker_chosen"`
	// Extra holds run-specific values such as the simulation's event-log
	// hash; it never holds a metric defined above.
	Extra map[string]any `json:"extra"`
}

// Quantiles summarizes a distribution.
type Quantiles struct {
	N    int      `json:"n"`
	Mean *float64 `json:"mean"`
	P50  *int64   `json:"p50"`
	P90  *int64   `json:"p90"`
	P99  *int64   `json:"p99"`
	Max  *int64   `json:"max"`
}

// TimeBucket is one second of the time series, by arrival time.
type TimeBucket struct {
	Second     int64    `json:"second"`
	Requests   int      `json:"requests"`
	ReuseRatio *float64 `json:"reuse_ratio"`
	MeanTTFTNs *float64 `json:"mean_ttft_ns"`
}

// Summarizer accumulates records into a Summary and a time series. It is a
// Sink.
type Summarizer struct {
	blockSize         int
	start, end        int64
	all               int
	inWindow          int
	trueTok, inputTok int64
	trueB, oracleB    int64
	claimedB          int64
	fpB, fnB, idxFnB  int64
	segments, failed  int
	dead              int
	ttft, queue, look []int64
	buckets           map[int64]*bucketAcc
}

type bucketAcc struct {
	n                 int
	trueTok, inputTok int64
	ttft              int64
}

// NewSummarizer summarizes records that arrive in [warmup, duration].
func NewSummarizer(blockSize int, warmup, duration time.Duration) *Summarizer {
	return &Summarizer{blockSize: blockSize, start: int64(warmup), end: int64(duration), buckets: map[int64]*bucketAcc{}}
}

// Write implements Sink.
func (s *Summarizer) Write(r RequestRecord) error {
	s.all++
	b := s.buckets[r.ArriveNs/int64(time.Second)]
	if b == nil {
		b = &bucketAcc{}
		s.buckets[r.ArriveNs/int64(time.Second)] = b
	}
	b.n++
	b.trueTok += int64(r.TrueBlocks * s.blockSize)
	b.inputTok += int64(r.InputTokens)
	b.ttft += r.FirstTokenNs - r.ArriveNs
	if r.ArriveNs < s.start || r.ArriveNs > s.end {
		return nil
	}
	s.inWindow++
	s.trueTok += int64(r.TrueBlocks * s.blockSize)
	s.inputTok += int64(r.InputTokens)
	s.trueB += int64(r.TrueBlocks)
	s.oracleB += int64(r.OracleBlocks)
	s.claimedB += int64(r.ClaimedBlocks)
	s.fpB += int64(max(0, r.ClaimedBlocks-r.TrueBlocks))
	s.fnB += int64(max(0, r.OracleBlocks-r.ClaimedBlocks))
	s.idxFnB += int64(max(0, r.TrueBlocks-r.ClaimedBlocks))
	s.segments += r.SegmentsQueried
	s.failed += r.SegmentsFailed
	if r.DeadWorkerChosen {
		s.dead++
	}
	s.ttft = append(s.ttft, r.FirstTokenNs-r.ArriveNs)
	s.queue = append(s.queue, r.StartNs-r.ArriveNs)
	s.look = append(s.look, r.LookupNs)
	return nil
}

func ratio(num, den int64) *float64 {
	if den == 0 {
		return nil
	}
	v := float64(num) / float64(den)
	return &v
}

// QuantilesOf summarizes xs as the summary does its own distributions.
func QuantilesOf(xs []int64) Quantiles { return quantiles(xs) }

func quantiles(xs []int64) Quantiles {
	q := Quantiles{N: len(xs)}
	if len(xs) == 0 {
		return q
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	rank := func(p float64) *int64 {
		i := int(math.Ceil(p*float64(len(s)))) - 1
		v := s[max(0, min(i, len(s)-1))]
		return &v
	}
	var sum float64
	for _, x := range s {
		sum += float64(x)
	}
	mean := sum / float64(len(s))
	q.Mean, q.P50, q.P90, q.P99, q.Max = &mean, rank(0.5), rank(0.9), rank(0.99), &s[len(s)-1]
	return q
}

// Summary returns the metrics. timeUnit is "virtual" for simulation runs.
func (s *Summarizer) Summary(timeUnit string) Summary {
	sum := Summary{
		SchemaVersion: SchemaVersion, WindowStartNs: s.start, WindowEndNs: s.end,
		Requests: s.inWindow, AllRequests: s.all, TimeUnit: timeUnit, PercentileOf: "exact nearest rank",
		BlockSize:  s.blockSize,
		ReuseRatio: ratio(s.trueTok, s.inputTok), OracleGap: ratio(s.trueB, s.oracleB),
		FalsePositive: ratio(s.fpB, s.claimedB), FalseNegative: ratio(s.fnB, s.oracleB),
		IndexFalseNeg: ratio(s.idxFnB, s.trueB),
		TTFTNs:        quantiles(s.ttft), QueueNs: quantiles(s.queue), LookupNs: quantiles(s.look),
		SegmentsPerRequest: ratio(int64(s.segments), int64(s.inWindow)), FailedSegments: s.failed,
		DeadWorkerChosen: s.dead, Extra: map[string]any{},
	}
	return sum
}

// TimeSeries returns one bucket per second that saw arrivals, in order.
func (s *Summarizer) TimeSeries() []TimeBucket {
	var out []TimeBucket
	for _, sec := range slices.Sorted(maps.Keys(s.buckets)) {
		b := s.buckets[sec]
		var ttft *float64
		if b.n > 0 {
			v := float64(b.ttft) / float64(b.n)
			ttft = &v
		}
		out = append(out, TimeBucket{Second: sec, Requests: b.n, ReuseRatio: ratio(b.trueTok, b.inputTok), MeanTTFTNs: ttft})
	}
	return out
}
