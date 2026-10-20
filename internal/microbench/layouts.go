// Package microbench holds the microbenchmarks used to choose the index's
// in-memory entry layout and the block-key hash function.
//
// An index entry says that worker w holds block k at version v. Most blocks
// are held by one worker, a few (popular system prompts) by many, so the
// layout question is how to store "a small set of entries per key" cheaply.
// Two candidates are compared on bytes per entry, apply cost and lookup
// cost; both implement exactly the same semantics so the comparison is fair.
package microbench

import "github.com/ritikmahy5/cairn/internal/keys"

// entry is one (block, worker) fact. Version order is (epoch, opVersion).
type entry struct {
	worker    uint32
	epoch     uint32
	opVersion uint64
	tier      uint8
	live      bool
}

func newer(epoch uint32, opVersion uint64, e *entry) bool {
	return epoch > e.epoch || epoch == e.epoch && opVersion > e.opVersion
}

// sliceLayout stores each key's entries in its own heap-allocated slice.
type sliceLayout struct {
	m map[keys.BlockKey][]entry
}

func newSliceLayout() *sliceLayout { return &sliceLayout{m: map[keys.BlockKey][]entry{}} }

func (l *sliceLayout) apply(k keys.BlockKey, worker, epoch uint32, opVersion uint64, tier uint8, live bool) {
	es := l.m[k]
	for i := range es {
		if es[i].worker == worker {
			if newer(epoch, opVersion, &es[i]) {
				es[i] = entry{worker, epoch, opVersion, tier, live}
			}
			return
		}
	}
	l.m[k] = append(es, entry{worker, epoch, opVersion, tier, live})
}

func (l *sliceLayout) each(k keys.BlockKey, f func(*entry)) {
	es := l.m[k]
	for i := range es {
		f(&es[i])
	}
}

// inlineLayout stores up to two entries inside the map value itself and
// spills the rest to a slice, so the common one- or two-worker key needs no
// allocation of its own.
type inlineLayout struct {
	m map[keys.BlockKey]inlineSet
}

const inlineCap = 2

type inlineSet struct {
	n     uint8
	first [inlineCap]entry
	more  []entry
}

func newInlineLayout() *inlineLayout { return &inlineLayout{m: map[keys.BlockKey]inlineSet{}} }

func (l *inlineLayout) apply(k keys.BlockKey, worker, epoch uint32, opVersion uint64, tier uint8, live bool) {
	s := l.m[k]
	e := l.find(&s, worker)
	switch {
	case e != nil:
		if !newer(epoch, opVersion, e) {
			return
		}
		*e = entry{worker, epoch, opVersion, tier, live}
	case s.n < inlineCap:
		s.first[s.n] = entry{worker, epoch, opVersion, tier, live}
		s.n++
	default:
		s.more = append(s.more, entry{worker, epoch, opVersion, tier, live})
	}
	l.m[k] = s
}

func (l *inlineLayout) find(s *inlineSet, worker uint32) *entry {
	for i := range s.n {
		if s.first[i].worker == worker {
			return &s.first[i]
		}
	}
	for i := range s.more {
		if s.more[i].worker == worker {
			return &s.more[i]
		}
	}
	return nil
}

func (l *inlineLayout) each(k keys.BlockKey, f func(*entry)) {
	s := l.m[k]
	for i := range s.n {
		f(&s.first[i])
	}
	for i := range s.more {
		f(&s.more[i])
	}
}

// layout is what the benchmarks need from a candidate. Lookups are methods
// with direct loops rather than going through a callback, because a closure
// passed through an interface escapes to the heap and would make the
// benchmark measure allocation instead of the layout.
type layout interface {
	apply(k keys.BlockKey, worker, epoch uint32, opVersion uint64, tier uint8, live bool)
	each(k keys.BlockKey, f func(*entry))
	longestPrefix(chain []keys.BlockKey, out []match) []match
}

// match is one worker's number of leading live keys of a chain.
type match struct {
	worker  uint32
	matched uint32
}

// longestPrefix returns, for each worker holding chain[0] live, how many
// leading keys of chain it holds live, appending to out[:0].
func (l *sliceLayout) longestPrefix(chain []keys.BlockKey, out []match) []match {
	out = out[:0]
	if len(chain) == 0 {
		return out
	}
	for _, e := range l.m[chain[0]] {
		if e.live {
			out = append(out, match{worker: e.worker, matched: 1})
		}
	}
	active := len(out) // out[:active] are still extending
	for i := 1; i < len(chain) && active > 0; i++ {
		es := l.m[chain[i]]
		next := 0
		for j := range active {
			if holdsLive(es, out[j].worker) {
				out[j].matched++
				out[next], out[j] = out[j], out[next]
				next++
			}
		}
		active = next
	}
	return out
}

// longestPrefix is sliceLayout.longestPrefix for the inline layout.
func (l *inlineLayout) longestPrefix(chain []keys.BlockKey, out []match) []match {
	out = out[:0]
	if len(chain) == 0 {
		return out
	}
	first := l.m[chain[0]]
	for _, e := range first.first[:first.n] {
		if e.live {
			out = append(out, match{worker: e.worker, matched: 1})
		}
	}
	for _, e := range first.more {
		if e.live {
			out = append(out, match{worker: e.worker, matched: 1})
		}
	}
	active := len(out)
	for i := 1; i < len(chain) && active > 0; i++ {
		s := l.m[chain[i]]
		next := 0
		for j := range active {
			w := out[j].worker
			if holdsLive(s.first[:s.n], w) || holdsLive(s.more, w) {
				out[j].matched++
				out[next], out[j] = out[j], out[next]
				next++
			}
		}
		active = next
	}
	return out
}

func holdsLive(es []entry, worker uint32) bool {
	for i := range es {
		if es[i].worker == worker {
			return es[i].live
		}
	}
	return false
}
