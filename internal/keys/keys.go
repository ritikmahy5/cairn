// Package keys derives Cairn's engine-independent identifiers for KV-cache
// blocks.
//
// A block key identifies a whole prefix, not just one block: key i is a hash
// of the namespace, key i−1 and the tokens of block i. Two requests therefore
// share KV state exactly as far as their key chains agree, and anyone who
// knows the namespace and the token IDs (an agent, a router, the simulator)
// computes the same keys without asking the engine.
//
// The byte layout is fixed and cross-checked against an independent Python
// implementation (scripts/keys_reference.py). Changing it changes every key.
package keys

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

// KeySize is the length of a BlockKey in bytes. 128 bits keeps accidental
// collisions negligible at hundreds of millions of live entries and makes
// deliberate collisions (to mis-route other tenants' requests) infeasible.
const KeySize = 16

// blockDomain separates block-key hashes from any other use of the hash.
const blockDomain = "cairn/v1/block"

// Namespace is everything that changes the KV tensors a token sequence
// produces. Two blocks can only match when their namespaces are identical,
// so a fine-tuned model, a different KV dtype or another tenant's salt yields
// a disjoint key space.
type Namespace struct {
	ModelID       string // e.g. "meta-llama/Llama-3.1-8B-Instruct"
	ModelRevision string // weights hash or commit
	KVLayout      string // dtype, quantization and parallel layout that shape the KV tensors
	BlockSize     uint32 // tokens per block
	LoRAID        string // empty if no adapter
	TenantSalt    []byte // empty for a shared namespace
}

// NamespaceID is the 64-bit identifier of a Namespace.
type NamespaceID uint64

// BlockKey identifies a block together with its entire prefix.
type BlockKey [KeySize]byte

// String returns the key in lowercase hex.
func (k BlockKey) String() string { return hex.EncodeToString(k[:]) }

// Compare orders keys bytewise, for iterating sets of keys reproducibly.
func Compare(a, b BlockKey) int { return bytes.Compare(a[:], b[:]) }

// Validate reports whether n can identify a real model. It names the
// offending field.
func (n Namespace) Validate() error {
	var errs []error
	if n.ModelID == "" {
		errs = append(errs, errors.New("namespace.model_id: must not be empty"))
	}
	if n.BlockSize == 0 {
		errs = append(errs, errors.New("namespace.block_size: must be at least 1"))
	}
	return errors.Join(errs...)
}

// ID returns the namespace's identifier: the first 8 bytes of the SHA-256 of
// its canonical encoding, read as a little-endian integer.
func (n Namespace) ID() NamespaceID {
	sum := sha256.Sum256(n.canonical())
	return NamespaceID(binary.LittleEndian.Uint64(sum[:8]))
}

// canonical encodes every field in declaration order as a 4-byte
// little-endian length followed by the field's bytes. Strings are taken as
// their UTF-8 bytes without normalization; BlockSize is 4 little-endian bytes.
// The length prefixes make the encoding unambiguous: ("ab", "c") and
// ("a", "bc") encode differently.
func (n Namespace) canonical() []byte {
	var blockSize [4]byte
	binary.LittleEndian.PutUint32(blockSize[:], n.BlockSize)
	fields := [][]byte{
		[]byte(n.ModelID),
		[]byte(n.ModelRevision),
		[]byte(n.KVLayout),
		blockSize[:],
		[]byte(n.LoRAID),
		n.TenantSalt,
	}
	size := 0
	for _, f := range fields {
		size += 4 + len(f)
	}
	buf := make([]byte, 0, size)
	for _, f := range fields {
		buf = appendBytes(buf, f)
	}
	return buf
}

// DeriveKey returns the key of a block given the key of its parent block
// (the zero BlockKey for the first block of a sequence), the block's token
// IDs and its extra key material, such as hashes of multimodal inputs. Extra
// may be nil.
//
// The hash input is
//
//	"cairn/v1/block" ‖ LE64(ns) ‖ parent ‖ LE32(len(tokens)) ‖ LE32(t) for each token ‖ LE32(len(extra)) ‖ extra
//
// and the key is the first 16 bytes of its SHA-256.
func DeriveKey(ns NamespaceID, parent BlockKey, tokens []uint32, extra []byte) BlockKey {
	buf := make([]byte, 0, keyInputSize(len(tokens), len(extra)))
	return deriveInto(buf, ns, parent, tokens, extra)
}

// DeriveChain returns the keys of every full block of tokens, in order. Only
// full blocks are cacheable, so a trailing partial block gets no key. It
// panics if blockSize is 0.
func DeriveChain(ns NamespaceID, blockSize uint32, tokens []uint32) []BlockKey {
	if blockSize == 0 {
		panic("keys: DeriveChain called with block size 0")
	}
	size := int(blockSize)
	n := len(tokens) / size
	if n == 0 {
		return nil
	}
	chain := make([]BlockKey, n)
	buf := make([]byte, 0, keyInputSize(size, 0))
	var parent BlockKey
	for i := range n {
		parent = deriveInto(buf[:0], ns, parent, tokens[i*size:(i+1)*size], nil)
		chain[i] = parent
	}
	return chain
}

func keyInputSize(tokens, extra int) int {
	return len(blockDomain) + 8 + KeySize + 4 + 4*tokens + 4 + extra
}

// deriveInto hashes the key input, using buf (length 0) as scratch space.
func deriveInto(buf []byte, ns NamespaceID, parent BlockKey, tokens []uint32, extra []byte) BlockKey {
	buf = append(buf, blockDomain...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(ns))
	buf = append(buf, parent[:]...)
	buf = appendLen(buf, len(tokens))
	for _, t := range tokens {
		buf = binary.LittleEndian.AppendUint32(buf, t)
	}
	buf = appendBytes(buf, extra)
	sum := sha256.Sum256(buf)
	var k BlockKey
	copy(k[:], sum[:KeySize])
	return k
}

func appendBytes(buf, b []byte) []byte {
	buf = appendLen(buf, len(b))
	return append(buf, b...)
}

func appendLen(buf []byte, n int) []byte {
	if uint64(n) > 0xFFFF_FFFF {
		panic(fmt.Sprintf("keys: length %d does not fit the 4-byte length prefix", n))
	}
	return binary.LittleEndian.AppendUint32(buf, uint32(n))
}
