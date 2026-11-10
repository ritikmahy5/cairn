package index

import (
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// keyIn returns key i placed in digest bucket b.
func keyIn(i, b byte) keys.BlockKey {
	k := keys.BlockKey{i}
	k[keys.KeySize-1] = b
	return k
}

func digestOf(ks ...keys.BlockKey) *digest.Digest {
	var d digest.Digest
	for _, k := range ks {
		d.Add(k, 0)
	}
	return &d
}

// auditedReplica returns a new replica whose entries are checked, for
// order and slots, when the test ends, after whatever snapshots it applied.
func auditedReplica(t *testing.T, cfg Config) *Replica {
	r := NewReplica(cfg)
	t.Cleanup(func() {
		if err := r.CheckEntries(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func liveKeys(r *Replica, w sm.WorkerID) []keys.BlockKey {
	var out []keys.BlockKey
	for k, es := range r.entries {
		for i := range es {
			if es[i].worker == w && r.current(&es[i]) {
				out = append(out, k)
			}
		}
	}
	slices.SortFunc(out, func(a, b keys.BlockKey) int { return slices.Compare(a[:], b[:]) })
	return out
}

func TestMatchingOfferClosesAGapReplayCannotFill(t *testing.T) {
	r := auditedReplica(t, testConfig())
	id := streamOf(1, 1)
	a, b := keyIn(1, 3), keyIn(2, 9)
	// Batch 1 arrives; batch 2 (seqs 2-3) is lost for good; batch 3 is held.
	r.Handle(0, "agent", batch(id, 1, put(a, 1)))
	r.Handle(1, "agent", batch(id, 4, put(b, 4)))
	if st := r.streams[id]; st.watermark != 1 || len(st.early) != 1 {
		t.Fatalf("watermark %d, %d held", st.watermark, len(st.early))
	}
	// The lost batch put and deleted a key, so the agent's resident set at
	// seq 3 is just {a}, which the replica also holds: the digests agree.
	out := r.Handle(2, "agent", &sm.DigestOffer{Stream: id, OpVersion: 3, HighSeq: 3, Buckets: digestOf(a)})
	if ack := ackOf(t, out); ack.Watermark != 4 || ack.NeedsReplay {
		t.Fatalf("after a matching offer: %+v, want watermark 4 (gap closed, held batch applied)", ack)
	}
	if got := liveKeys(r, 1); !slices.Equal(got, []keys.BlockKey{a, b}) {
		t.Fatalf("live keys %v", got)
	}
	if err := r.CheckDigests(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRepairsMismatchedBucketsOnly(t *testing.T) {
	r := auditedReplica(t, testConfig())
	id := streamOf(1, 1)
	keep, stale, missing, other := keyIn(1, 5), keyIn(2, 5), keyIn(3, 7), keyIn(4, 8)
	r.Handle(0, "agent", batch(id, 1, put(keep, 1), put(stale, 2), put(other, 3)))
	// The agent holds keep, missing and other; stale is gone there.
	offer := &sm.DigestOffer{Stream: id, OpVersion: 9, HighSeq: 3, Buckets: digestOf(keep, missing, other)}
	out := r.Handle(1, "agent", offer)
	req, ok := out[0].Msg.(*sm.SnapshotRequest)
	if !ok || !slices.Equal(req.Buckets, []uint32{5, 7}) || req.HighSeq != 3 {
		t.Fatalf("offer answered with %+v, want a snapshot request for buckets 5 and 7", out[0].Msg)
	}
	snap := &sm.Snapshot{Stream: id, OpVersion: 9, HighSeq: 3, Buckets: req.Buckets,
		Mutations: []sm.Mutation{put(keep, 0), put(missing, 0)}}
	ack := ackOf(t, r.Handle(2, "agent", snap))
	if ack.Watermark != 3 {
		t.Fatalf("ack %+v", ack)
	}
	if got := liveKeys(r, 1); !slices.Equal(got, []keys.BlockKey{keep, missing, other}) {
		t.Fatalf("live keys after the snapshot %v", got)
	}
	if *r.Digest(1) != *offer.Buckets {
		t.Fatal("digests still differ after the snapshot")
	}
	if err := r.CheckDigests(); err != nil {
		t.Fatal(err)
	}
}

// A snapshot is taken at one op version; mutations the agent made after it
// must win whichever arrives first.
func TestNewerMutationsWinOverASnapshot(t *testing.T) {
	r := auditedReplica(t, testConfig())
	id := streamOf(1, 1)
	k, gone := keyIn(1, 4), keyIn(2, 4)
	// The delete of k (version 12) and the put of gone (version 11) were
	// made after the snapshot at version 10, and arrive before it.
	r.Handle(0, "agent", batch(id, 1, put(k, 1)))
	r.Handle(1, "agent", batch(id, 2, put(gone, 11), del(k, 12)))
	snap := &sm.Snapshot{Stream: id, OpVersion: 10, HighSeq: 1, Buckets: []uint32{4},
		Mutations: []sm.Mutation{put(k, 0)}} // at version 10, k was resident and gone was not
	r.Handle(2, "agent", snap)
	if got := liveKeys(r, 1); !slices.Equal(got, []keys.BlockKey{gone}) {
		t.Fatalf("live keys %v, want only the newer put to survive", got)
	}
	if err := r.CheckDigests(); err != nil {
		t.Fatal(err)
	}
}

func TestOffersFromOldIncarnationsAreIgnoredAndNewOnesStartClean(t *testing.T) {
	r := auditedReplica(t, testConfig())
	r.Handle(0, "agent", batch(streamOf(1, 2), 1, put(keyIn(1, 1), 1)))
	if out := r.Handle(1, "agent", &sm.DigestOffer{Stream: streamOf(1, 1), Buckets: &digest.Digest{}}); out != nil {
		t.Fatalf("offer of a replaced incarnation answered: %+v", out)
	}
	// A new incarnation's empty offer kills the old entries and matches.
	out := r.Handle(2, "agent", &sm.DigestOffer{Stream: streamOf(1, 3), Buckets: &digest.Digest{}})
	if ack := ackOf(t, out); ack.Stream != streamOf(1, 3) {
		t.Fatalf("ack %+v", ack)
	}
	if got := liveKeys(r, 1); len(got) != 0 {
		t.Fatalf("old incarnation's keys still live: %v", got)
	}
	if r.LongestPrefix([]keys.BlockKey{keyIn(1, 1)}) != nil {
		t.Fatal("lookup still sees the old incarnation")
	}
}

func TestColdReplicaWarmsUpOnceCaughtUpWithEveryWorker(t *testing.T) {
	cfg := testConfig()
	cfg.Cold, cfg.WarmFrom, cfg.Notify = true, 10, []sm.NodeID{"router-1", "router-2"}
	r := auditedReplica(t, cfg)
	a, b := keyIn(1, 1), keyIn(2, 2)
	// Two workers offer; worker 1 matches at once (nothing held), worker 2
	// needs a snapshot.
	r.Handle(1, "agent-1", &sm.DigestOffer{Stream: streamOf(1, 1), Buckets: &digest.Digest{}})
	out := r.Handle(2, "agent-2", &sm.DigestOffer{Stream: streamOf(2, 1), HighSeq: 1, Buckets: digestOf(a, b)})
	if _, ok := out[0].Msg.(*sm.SnapshotRequest); !ok || r.Warm() {
		t.Fatalf("worker 2's offer answered with %+v, warm %v", out, r.Warm())
	}
	// Before WarmFrom nothing makes it warm.
	r.Handle(3, "agent-2", &sm.Snapshot{Stream: streamOf(2, 1), OpVersion: 1, HighSeq: 1, Buckets: []uint32{1, 2},
		Mutations: []sm.Mutation{put(a, 0), put(b, 0)}})
	if r.Warm() {
		t.Fatal("warm before WarmFrom")
	}
	if next, _ := r.NextTick(); next != 10 {
		t.Fatalf("next tick %v, want WarmFrom", next)
	}
	notes := r.Tick(10)
	if !r.Warm() || len(notes) != 2 {
		t.Fatalf("at WarmFrom: warm %v, %d notices", r.Warm(), len(notes))
	}
	if w, ok := notes[0].Msg.(*sm.ReplicaWarm); !ok || w.Shard != 0 || w.MapEpoch != 1 || notes[0].To != "router-1" {
		t.Fatalf("notice %+v", notes[0])
	}
}

func TestColdReplicaWaitsForAWorkerStillOutOfSync(t *testing.T) {
	cfg := testConfig()
	cfg.Cold, cfg.WarmFrom, cfg.Notify = true, 0, []sm.NodeID{"router"}
	r := auditedReplica(t, cfg)
	r.Handle(1, "agent-1", &sm.DigestOffer{Stream: streamOf(1, 1), HighSeq: 1, Buckets: digestOf(keyIn(1, 1))})
	if r.Tick(2); r.Warm() {
		t.Fatal("warm while a worker's digest mismatches")
	}
	if _, ok := r.NextTick(); ok {
		t.Fatal("a cold replica past WarmFrom asked to be ticked again with nothing to do")
	}
	out := r.Handle(3, "agent-1", &sm.Snapshot{Stream: streamOf(1, 1), OpVersion: 1, HighSeq: 1, Buckets: []uint32{1},
		Mutations: []sm.Mutation{put(keyIn(1, 1), 0)}})
	if !r.Warm() || len(out) != 2 {
		t.Fatalf("after the snapshot: warm %v, %d envelopes", r.Warm(), len(out))
	}
}

// A worker heard from only through batches (its offer lost or late) is not
// yet caught up: the replica stays cold, and says so in its answers.
func TestColdReplicaWaitsForAWorkerItHeardOnlyFromBatches(t *testing.T) {
	cfg := testConfig()
	cfg.Cold, cfg.WarmFrom, cfg.Notify = true, 0, []sm.NodeID{"router"}
	r := auditedReplica(t, cfg)
	k := keyIn(1, 1)
	// Batch 2 of worker 1 arrives; batch 1 and the offer never do.
	r.Handle(1, "agent-1", &sm.MutationBatch{Stream: streamOf(1, 1), FirstSeq: 2, Mutations: []sm.Mutation{put(k, 2)}})
	if r.Tick(2); r.Warm() {
		t.Fatal("warm with a gap in worker 1's stream and no offer from it")
	}
	resp := r.Handle(3, "router", &sm.LookupRequest{ID: 1, Keys: []keys.BlockKey{k}, MapEpoch: 1})[0].Msg.(*sm.LookupResponse)
	if !resp.Cold {
		t.Fatal("a cold replica's answer is not flagged cold")
	}
	r.Handle(4, "agent-1", &sm.Snapshot{Stream: streamOf(1, 1), OpVersion: 2, HighSeq: 2, Buckets: []uint32{uint32(digest.Bucket(k))},
		Mutations: []sm.Mutation{put(k, 2)}})
	resp = r.Handle(5, "router", &sm.LookupRequest{ID: 2, Keys: []keys.BlockKey{k}, MapEpoch: 1})[0].Msg.(*sm.LookupResponse)
	if !r.Warm() || resp.Cold {
		t.Fatalf("after the snapshot: warm %v, answer flagged cold %v", r.Warm(), resp.Cold)
	}
}

// A snapshot delayed past a newer delete whose tombstone has since been
// collected must not bring the deleted key back.
func TestDelayedSnapshotDoesNotResurrectAForgottenDelete(t *testing.T) {
	r := auditedReplica(t, testConfig()) // tombstones kept for one second
	k := keyIn(1, 1)
	r.Handle(0, "agent-1", &sm.MutationBatch{Stream: streamOf(1, 1), FirstSeq: 1, Mutations: []sm.Mutation{put(k, 1)}})
	r.Handle(0, "agent-1", &sm.MutationBatch{Stream: streamOf(1, 1), FirstSeq: 2, Mutations: []sm.Mutation{del(k, 6)}})
	r.Tick(sm.Time(2 * time.Second)) // the delete's tombstone is collected
	if r.Stats().TombstonesCollected != 1 {
		t.Fatalf("%d tombstones collected, want 1", r.Stats().TombstonesCollected)
	}
	r.Handle(sm.Time(3*time.Second), "agent-1", &sm.Snapshot{Stream: streamOf(1, 1), OpVersion: 5, HighSeq: 1,
		Buckets: []uint32{uint32(digest.Bucket(k))}, Mutations: []sm.Mutation{put(k, 5)}})
	if got := r.LongestPrefix([]keys.BlockKey{k}); len(got) != 0 || r.Stats().BehindForgotten != 1 {
		t.Fatalf("matches %+v after a snapshot older than the delete (%d ignored)", got, r.Stats().BehindForgotten)
	}
	// A snapshot newer than the delete still restores the key.
	r.Handle(sm.Time(4*time.Second), "agent-1", &sm.Snapshot{Stream: streamOf(1, 1), OpVersion: 7, HighSeq: 3,
		Buckets: []uint32{uint32(digest.Bucket(k))}, Mutations: []sm.Mutation{put(k, 7)}})
	if got := r.LongestPrefix([]keys.BlockKey{k}); len(got) != 1 {
		t.Fatalf("matches %+v after a snapshot newer than the delete", got)
	}
}
