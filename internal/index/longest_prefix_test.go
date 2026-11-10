package index

import (
	"cmp"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// naiveLongestPrefix is LongestPrefix as first written: for each key of the
// chain it scans the key's entries once per worker still matching. It is
// kept as the reference that faster versions must agree with exactly.
func (r *Replica) naiveLongestPrefix(chain []keys.BlockKey) []sm.WorkerMatch {
	if len(chain) == 0 {
		return nil
	}
	var out []sm.WorkerMatch
	for _, e := range r.entries[chain[0]] {
		if r.naiveCurrent(&e) {
			out = append(out, sm.WorkerMatch{Worker: e.worker, WorkerEpoch: e.epoch, Matched: 1})
		}
	}
	active := len(out) // out[:active] are still extending
	for i := 1; i < len(chain) && active > 0; i++ {
		es := r.entries[chain[i]]
		next := 0
		for j := range active {
			if r.naiveHolds(es, out[j].Worker) {
				out[j].Matched++
				out[next], out[j] = out[j], out[next]
				next++
			}
		}
		active = next
	}
	slices.SortFunc(out, func(a, b sm.WorkerMatch) int { return cmp.Compare(a.Worker, b.Worker) })
	return out
}

func (r *Replica) naiveCurrent(e *entry) bool {
	return e.live && e.epoch == r.epochs[r.slots[e.worker]]
}

func (r *Replica) naiveHolds(es []entry, w sm.WorkerID) bool {
	for i := range es {
		if es[i].worker == w {
			return r.naiveCurrent(&es[i])
		}
	}
	return false
}

// TestLongestPrefixMatchesNaive drives a replica through random histories
// (puts and deletes of chains shared by several workers and of chains each
// worker holds alone, tombstone collection, restarts that start a new worker
// epoch, and batches from an epoch already replaced) and checks after every
// step that every key's entries are in strictly increasing worker order and
// carry their worker's slot, and that LongestPrefix answers exactly as the reference does, and as a model
// built only from the operations the test sends, for the chains written and
// for random chains over the same keys.
func TestLongestPrefixMatchesNaive(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		grace := time.Duration(rapid.IntRange(1, 5).Draw(t, "graceMs")) * time.Millisecond
		cfg := testConfig()
		cfg.TombstoneGrace = grace
		rep := NewReplica(cfg)

		// Sparse worker IDs, so the order of workers is not the order of
		// their first writes.
		ids := rapid.SliceOfNDistinct(rapid.Uint32Range(0, 1<<20), 1, 12, rapid.ID[uint32]).Draw(t, "workers")
		pool := make([]keys.BlockKey, rapid.IntRange(1, 10).Draw(t, "sharedKeys"))
		for i := range pool {
			pool[i] = keys.BlockKey{1, byte(i)}
		}
		own := func(w, i int) keys.BlockKey { return keys.BlockKey{2, byte(w), byte(i)} }
		chainGen := rapid.SliceOfN(rapid.SampledFrom(pool), 1, 8)
		shared := rapid.SliceOfN(chainGen, 1, 4).Draw(t, "sharedChains")

		type writer struct {
			epoch   uint32
			seq     uint64 // last sequence number in the current epoch
			version uint64 // last op version in the current epoch
		}
		ws := make([]writer, len(ids))
		for i := range ws {
			ws[i].epoch = 1
		}
		// The model: per worker, the newest epoch the replica has heard of
		// and the keys live in it. A restart clears the worker's keys once a
		// batch of the new epoch arrives, since until then the replica cannot
		// know of it; a batch from an older epoch changes nothing. Every
		// batch sent in the current epoch is in sequence and newer than what
		// it overwrites, so a put adds its key and a delete removes it.
		type modelWorker struct {
			epoch uint32
			live  map[keys.BlockKey]bool
		}
		model := make([]modelWorker, len(ids))
		send := func(w int, epoch uint32, first uint64, ms []sm.Mutation) {
			rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(sm.WorkerID(ids[w]), epoch), FirstSeq: first, Mutations: ms})
			m := &model[w]
			if epoch < m.epoch {
				return
			}
			if epoch > m.epoch {
				m.epoch, m.live = epoch, map[keys.BlockKey]bool{}
			}
			for _, mu := range ms {
				if mu.Op == sm.OpPut {
					m.live[mu.Key] = true
				} else {
					delete(m.live, mu.Key)
				}
			}
		}
		byWorker := make([]int, len(ids)) // worker indices in worker ID order
		for i := range byWorker {
			byWorker[i] = i
		}
		slices.SortFunc(byWorker, func(a, b int) int { return cmp.Compare(ids[a], ids[b]) })
		modelPrefix := func(chain []keys.BlockKey) []sm.WorkerMatch {
			var out []sm.WorkerMatch
			for _, w := range byWorker {
				n := 0
				for n < len(chain) && model[w].live[chain[n]] {
					n++
				}
				if n > 0 {
					out = append(out, sm.WorkerMatch{Worker: sm.WorkerID(ids[w]), WorkerEpoch: model[w].epoch, Matched: uint32(n)})
				}
			}
			return out
		}
		write := func(w int, chain []keys.BlockKey, depth int, op sm.Op) {
			ms := make([]sm.Mutation, min(depth, len(chain)))
			for i := range ms {
				ws[w].version++
				ms[i] = sm.Mutation{Key: chain[i], OpVersion: ws[w].version, Op: op}
			}
			send(w, ws[w].epoch, ws[w].seq+1, ms)
			ws[w].seq += uint64(len(ms))
		}
		ownChain := func(w int) []keys.BlockKey {
			c := make([]keys.BlockKey, 8)
			for i := range c {
				c[i] = own(w, i)
			}
			return c
		}

		now := sm.Time(0)
		steps := rapid.IntRange(1, 60).Draw(t, "steps")
		for range steps {
			w := rapid.IntRange(0, len(ids)-1).Draw(t, "w")
			switch rapid.IntRange(0, 6).Draw(t, "op") {
			case 0, 1: // put a shared chain to some depth
				c := rapid.SampledFrom(shared).Draw(t, "chain")
				write(w, c, rapid.IntRange(1, len(c)).Draw(t, "depth"), sm.OpPut)
			case 2: // put the worker's own chain to some depth
				write(w, ownChain(w), rapid.IntRange(1, 8).Draw(t, "depth"), sm.OpPut)
			case 3: // delete one key, shared or the worker's own
				k := rapid.SampledFrom(append(slices.Clone(pool), ownChain(w)...)).Draw(t, "delKey")
				write(w, []keys.BlockKey{k}, 1, sm.OpDel)
			case 4: // time passes; expired tombstones are collected
				now = now.Add(time.Duration(rapid.IntRange(0, 6).Draw(t, "advanceMs")) * time.Millisecond)
				rep.Tick(now)
			case 5: // the worker restarts: a new epoch, sequence numbers from 1
				ws[w].epoch++
				ws[w].seq, ws[w].version = 0, 0
			case 6: // a late batch from an epoch the replica knows is replaced
				if model[w].epoch == ws[w].epoch && ws[w].epoch > 1 {
					c := rapid.SampledFrom(shared).Draw(t, "staleChain")
					ms := []sm.Mutation{put(c[0], 1<<40)}
					send(w, ws[w].epoch-1, 1<<40, ms)
				}
			}

			for k, es := range rep.entries {
				for i := range es {
					if i > 0 && es[i-1].worker >= es[i].worker {
						t.Fatalf("entries of key %x are not in strictly increasing worker order: %v", k, es)
					}
					if slot, ok := rep.slots[es[i].worker]; !ok || slot != es[i].slot {
						t.Fatalf("entry of key %x for worker %d has slot %d, the worker's is %d (known %v)",
							k, es[i].worker, es[i].slot, slot, ok)
					}
				}
			}
			queries := append(slices.Clone(shared), ownChain(w), nil)
			queries = append(queries, rapid.SliceOfN(chainGen, 0, 3).Draw(t, "randomChains")...)
			for _, q := range queries {
				got, naive, modelled := rep.LongestPrefix(q), rep.naiveLongestPrefix(q), modelPrefix(q)
				if !slices.Equal(got, naive) || !slices.Equal(got, modelled) {
					t.Fatalf("chain %x:\n got       %v\n reference %v\n model     %v", q, got, naive, modelled)
				}
			}
		}
	})
}
