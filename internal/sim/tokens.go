package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
)

// Source produces requests in order of arrival. Next returns false when the
// workload is exhausted; Err then reports whether it ended because of an
// error.
type Source interface {
	Next() (*Request, bool)
	Err() error
}

// tokenRand returns a generator determined only by the domain and ids, so
// the same content is produced wherever and in whatever order it is needed.
func tokenRand(domain string, ids ...uint64) *rand.Rand {
	h := sha256.New()
	h.Write([]byte(domain))
	var b [8]byte
	for _, id := range ids {
		binary.LittleEndian.PutUint64(b[:], id)
		h.Write(b[:])
	}
	sum := h.Sum(nil)
	return rand.New(rand.NewPCG(binary.LittleEndian.Uint64(sum[:8]), binary.LittleEndian.Uint64(sum[8:16])))
}

// appendTokens appends n tokens of the content named by domain and ids.
func appendTokens(dst []uint32, n int, domain string, ids ...uint64) []uint32 {
	r := tokenRand(domain, ids...)
	for range n {
		dst = append(dst, r.Uint32())
	}
	return dst
}
