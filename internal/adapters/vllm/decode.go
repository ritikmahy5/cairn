// Package vllm reads vLLM's KV-cache event stream and turns it into the
// agent's engine events.
//
// vLLM publishes batches of events over ZeroMQ: each message is three frames
// (a topic, an 8-byte big-endian sequence number, a msgpack payload). A
// payload is an array [ts, events, data_parallel_rank]; each event is a map
// tagged by its type under "type", with fields at their default value left
// out. The layout here is that of vLLM v0.32.0
// (vllm/distributed/kv_events.py).
//
// Decoding is strict about types and tolerant about additions: a field of
// the wrong type rejects the batch, naming the field, while a field or event
// type this package does not know is skipped and reported, so a newer vLLM
// degrades to missing information instead of wrong information.
package vllm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// EventType is the kind of one KV-cache event.
type EventType uint8

// Event types, named as vLLM names them.
const (
	BlockStored EventType = iota + 1
	BlockRemoved
	AllBlocksCleared
)

// Batch is one published batch of events.
type Batch struct {
	// TS is the publisher's wall-clock time in seconds.
	TS     float64
	Events []Event
	// DPRank is the data-parallel rank that published the batch, if given.
	DPRank    int64
	HasDPRank bool
}

// Event is one KV-cache event. Fields not carried by an event's type are
// zero.
type Event struct {
	Type EventType
	// BlockHashes name the blocks. vLLM publishes 64-bit integers by
	// default and 32-byte SHA-256 digests when
	// VLLM_KV_EVENTS_USE_INT_BLOCK_HASHES=0; digests are folded to their
	// low 64 bits, as vLLM folds them, so both forms name a block alike.
	BlockHashes []uint64
	ParentHash  uint64
	HasParent   bool
	TokenIDs    []uint32
	BlockSize   uint32
	LoRAName    string
	HasLoRA     bool
	Medium      string
	// ExtraKeys has one entry per block when present; nil if the event
	// carries none.
	ExtraKeys []BlockExtra
	GroupIdx  int64
	HasGroup  bool
	// SpecKind is the kind of the KV-cache group, e.g. "full_attention".
	SpecKind  string
	Locality  string
	Ownership string
	SessionID string
}

// BlockExtra is one block's extra hash keys, as vLLM publishes them: bare
// values without the tags its hash uses.
type BlockExtra struct {
	// Items are in published order; nil for a block without extra keys.
	Items []ExtraItem
}

// ExtraKind classifies one extra key by its msgpack type, which is all that
// tells them apart once published: LoRA names and cache salts are strings,
// multimodal inputs are (identifier, offset) arrays, and prompt-embedding
// digests are bytes.
type ExtraKind uint8

// Extra key kinds.
const (
	ExtraString ExtraKind = iota + 1
	ExtraArray
	ExtraBytes
	ExtraOther
)

// ExtraItem is one extra key.
type ExtraItem struct {
	Kind ExtraKind
	Str  string // for ExtraString
}

// Decode decodes one payload. unknown lists, once each, the fields and
// event types the payload carries that this package does not know.
func Decode(payload []byte) (b *Batch, unknown []string, err error) {
	r := bytes.NewReader(payload)
	d := &decoder{dec: msgpack.NewDecoder(r), r: r, seen: map[string]bool{}}
	b, err = d.batch()
	if err != nil {
		return nil, nil, err
	}
	if _, err := d.dec.PeekCode(); !errors.Is(err, io.EOF) {
		return nil, nil, errors.New("vllm: trailing bytes after the batch")
	}
	return b, d.unknown, nil
}

type decoder struct {
	dec *msgpack.Decoder
	// r is the payload the decoder reads, used directly (a bytes.Reader
	// needs no buffering), so r.Len() is the bytes not yet decoded. Every
	// element takes at least one byte, so no length may exceed it: checking
	// a claimed length against it keeps a short payload from making the
	// decoder allocate for elements or bytes that are not there.
	r       *bytes.Reader
	seen    map[string]bool
	unknown []string
}

func (d *decoder) note(name string) {
	if !d.seen[name] {
		d.seen[name] = true
		d.unknown = append(d.unknown, name)
	}
}

func (d *decoder) peek(field string) (byte, error) {
	c, err := d.dec.PeekCode()
	if err != nil {
		return 0, fmt.Errorf("vllm: %s: %w", field, err)
	}
	return c, nil
}

func isNil(c byte) bool { return c == msgpcode.Nil }
func isStr(c byte) bool { return msgpcode.IsString(c) }
func isBin(c byte) bool { return msgpcode.IsBin(c) }
func isArray(c byte) bool {
	return msgpcode.IsFixedArray(c) || c == msgpcode.Array16 || c == msgpcode.Array32
}
func isMap(c byte) bool { return msgpcode.IsFixedMap(c) || c == msgpcode.Map16 || c == msgpcode.Map32 }
func isInt(c byte) bool {
	return msgpcode.IsFixedNum(c) || c >= msgpcode.Uint8 && c <= msgpcode.Uint64 || c >= msgpcode.Int8 && c <= msgpcode.Int64
}
func isFloat(c byte) bool { return c == msgpcode.Float || c == msgpcode.Double }

func typeErr(field, want string, c byte) error {
	return fmt.Errorf("vllm: %s: want %s, got msgpack type 0x%02x", field, want, c)
}

// arrayLen reads an array header, rejecting lengths the payload cannot hold.
func (d *decoder) arrayLen(field string) (int, error) {
	c, err := d.peek(field)
	if err != nil {
		return 0, err
	}
	if !isArray(c) {
		return 0, typeErr(field, "an array", c)
	}
	n, err := d.dec.DecodeArrayLen()
	if err != nil {
		return 0, fmt.Errorf("vllm: %s: %w", field, err)
	}
	if n > d.r.Len() {
		return 0, fmt.Errorf("vllm: %s: array of %d elements with %d bytes left", field, n, d.r.Len())
	}
	return n, nil
}

func (d *decoder) str(field string) (string, error) {
	c, err := d.peek(field)
	if err != nil {
		return "", err
	}
	if !isStr(c) {
		return "", typeErr(field, "a string", c)
	}
	s, err := d.dec.DecodeString()
	if err != nil {
		return "", fmt.Errorf("vllm: %s: %w", field, err)
	}
	return s, nil
}

// optStr reads a string or nil.
func (d *decoder) optStr(field string) (string, bool, error) {
	c, err := d.peek(field)
	if err != nil {
		return "", false, err
	}
	if isNil(c) {
		return "", false, d.dec.DecodeNil()
	}
	s, err := d.str(field)
	return s, err == nil, err
}

func (d *decoder) int(field string) (int64, error) {
	c, err := d.peek(field)
	if err != nil {
		return 0, err
	}
	if !isInt(c) {
		return 0, typeErr(field, "an integer", c)
	}
	if c == msgpcode.Uint64 {
		u, err := d.dec.DecodeUint64()
		if err != nil {
			return 0, fmt.Errorf("vllm: %s: %w", field, err)
		}
		if u > 1<<63-1 {
			return 0, fmt.Errorf("vllm: %s: %d does not fit in 64 signed bits", field, u)
		}
		return int64(u), nil
	}
	v, err := d.dec.DecodeInt64()
	if err != nil {
		return 0, fmt.Errorf("vllm: %s: %w", field, err)
	}
	return v, nil
}

// optInt reads an integer or nil.
func (d *decoder) optInt(field string) (int64, bool, error) {
	c, err := d.peek(field)
	if err != nil {
		return 0, false, err
	}
	if isNil(c) {
		return 0, false, d.dec.DecodeNil()
	}
	v, err := d.int(field)
	return v, err == nil, err
}

// hash reads a block hash: a non-negative integer below 2^64, or a digest
// of at least 8 bytes folded to its last 8 (big-endian), as vLLM folds it.
func (d *decoder) hash(field string) (uint64, error) {
	c, err := d.peek(field)
	if err != nil {
		return 0, err
	}
	switch {
	case isBin(c):
		// Not DecodeBytes: msgpack allocates the length a bin header
		// claims before reading any of it, so a few bytes claiming 4 GB
		// would allocate 4 GB. The length is checked against what is left.
		n, err := d.dec.DecodeBytesLen()
		if err != nil {
			return 0, fmt.Errorf("vllm: %s: %w", field, err)
		}
		if n > d.r.Len() {
			return 0, fmt.Errorf("vllm: %s: %d-byte digest with %d bytes left", field, n, d.r.Len())
		}
		h := make([]byte, n)
		if err := d.dec.ReadFull(h); err != nil {
			return 0, fmt.Errorf("vllm: %s: %w", field, err)
		}
		if len(h) < 8 {
			return 0, fmt.Errorf("vllm: %s: %d-byte hash, want at least 8", field, len(h))
		}
		return binary.BigEndian.Uint64(h[len(h)-8:]), nil
	case c == msgpcode.Uint64:
		u, err := d.dec.DecodeUint64()
		if err != nil {
			return 0, fmt.Errorf("vllm: %s: %w", field, err)
		}
		return u, nil
	case isInt(c):
		v, err := d.int(field)
		if err != nil {
			return 0, err
		}
		if v < 0 {
			return 0, fmt.Errorf("vllm: %s: negative hash %d", field, v)
		}
		return uint64(v), nil
	}
	return 0, typeErr(field, "an integer or bytes", c)
}

func (d *decoder) batch() (*Batch, error) {
	n, err := d.arrayLen("batch")
	if err != nil {
		return nil, err
	}
	if n < 2 {
		return nil, fmt.Errorf("vllm: batch: %d elements, want at least ts and events", n)
	}
	b := &Batch{}
	c, err := d.peek("batch.ts")
	if err != nil {
		return nil, err
	}
	if !isFloat(c) && !isInt(c) {
		return nil, typeErr("batch.ts", "a number", c)
	}
	if b.TS, err = d.dec.DecodeFloat64(); err != nil {
		return nil, fmt.Errorf("vllm: batch.ts: %w", err)
	}
	events, err := d.arrayLen("batch.events")
	if err != nil {
		return nil, err
	}
	for i := range events {
		e, known, err := d.event(fmt.Sprintf("batch.events[%d]", i))
		if err != nil {
			return nil, err
		}
		if known {
			b.Events = append(b.Events, e)
		}
	}
	if n >= 3 {
		if b.DPRank, b.HasDPRank, err = d.optInt("batch.data_parallel_rank"); err != nil {
			return nil, err
		}
	}
	for i := 3; i < n; i++ {
		d.note(fmt.Sprintf("batch[%d]", i))
		if err := d.dec.Skip(); err != nil {
			return nil, fmt.Errorf("vllm: batch[%d]: %w", i, err)
		}
	}
	return b, nil
}

// event decodes one tagged event map. known is false for an event type this
// package does not know, which is skipped.
func (d *decoder) event(field string) (e Event, known bool, err error) {
	c, err := d.peek(field)
	if err != nil {
		return e, false, err
	}
	if !isMap(c) {
		return e, false, typeErr(field, "a map", c)
	}
	n, err := d.dec.DecodeMapLen()
	if err != nil {
		return e, false, fmt.Errorf("vllm: %s: %w", field, err)
	}
	if n > d.r.Len() {
		return e, false, fmt.Errorf("vllm: %s: map of %d entries with %d bytes left", field, n, d.r.Len())
	}
	// msgspec writes the tag first, but nothing requires it: collect the
	// fields, then interpret them once the type is known.
	typ := ""
	seen := map[string]bool{}
	for range n {
		key, err := d.str(field + " key")
		if err != nil {
			return e, false, err
		}
		if seen[key] {
			return e, false, fmt.Errorf("vllm: %s: duplicate field %q", field, key)
		}
		seen[key] = true
		f := field + "." + key
		switch key {
		case "type":
			if typ, err = d.str(f); err != nil {
				return e, false, err
			}
		case "block_hashes":
			m, err := d.arrayLen(f)
			if err != nil {
				return e, false, err
			}
			e.BlockHashes = make([]uint64, 0, m)
			for i := range m {
				h, err := d.hash(fmt.Sprintf("%s[%d]", f, i))
				if err != nil {
					return e, false, err
				}
				e.BlockHashes = append(e.BlockHashes, h)
			}
		case "parent_block_hash":
			c, err := d.peek(f)
			if err != nil {
				return e, false, err
			}
			if isNil(c) {
				err = d.dec.DecodeNil()
			} else {
				e.ParentHash, err = d.hash(f)
				e.HasParent = err == nil
			}
			if err != nil {
				return e, false, err
			}
		case "token_ids":
			m, err := d.arrayLen(f)
			if err != nil {
				return e, false, err
			}
			e.TokenIDs = make([]uint32, 0, m)
			for i := range m {
				v, err := d.int(fmt.Sprintf("%s[%d]", f, i))
				if err != nil {
					return e, false, err
				}
				if v < 0 || v > 1<<32-1 {
					return e, false, fmt.Errorf("vllm: %s[%d]: token id %d out of range", f, i, v)
				}
				e.TokenIDs = append(e.TokenIDs, uint32(v))
			}
		case "block_size":
			v, err := d.int(f)
			if err != nil {
				return e, false, err
			}
			if v <= 0 || v > 1<<32-1 {
				return e, false, fmt.Errorf("vllm: %s: %d out of range", f, v)
			}
			e.BlockSize = uint32(v)
		case "lora_id":
			// Deprecated in favour of lora_name, which is what the engine
			// hashes; read only to check its type.
			if _, _, err := d.optInt(f); err != nil {
				return e, false, err
			}
		case "lora_name":
			if e.LoRAName, e.HasLoRA, err = d.optStr(f); err != nil {
				return e, false, err
			}
		case "medium":
			if e.Medium, _, err = d.optStr(f); err != nil {
				return e, false, err
			}
		case "extra_keys":
			if e.ExtraKeys, err = d.extraKeys(f); err != nil {
				return e, false, err
			}
		case "group_idx":
			if e.GroupIdx, e.HasGroup, err = d.optInt(f); err != nil {
				return e, false, err
			}
		case "kv_cache_spec_kind":
			if e.SpecKind, _, err = d.optStr(f); err != nil {
				return e, false, err
			}
		case "kv_cache_spec_sliding_window":
			if _, _, err := d.optInt(f); err != nil {
				return e, false, err
			}
		case "locality":
			if e.Locality, _, err = d.optStr(f); err != nil {
				return e, false, err
			}
		case "ownership":
			if e.Ownership, _, err = d.optStr(f); err != nil {
				return e, false, err
			}
		case "session_id":
			if e.SessionID, _, err = d.optStr(f); err != nil {
				return e, false, err
			}
		default:
			d.note("event field " + key)
			if err := d.dec.Skip(); err != nil {
				return e, false, fmt.Errorf("vllm: %s: %w", f, err)
			}
		}
	}
	allowed, required := fieldsOf(typ)
	if allowed == nil {
		if typ == "" {
			return e, false, fmt.Errorf("vllm: %s: event without a type", field)
		}
		d.note("event type " + typ)
		return e, false, nil
	}
	for key := range seen {
		if key != "type" && !allowed(key) && knownField(key) {
			return e, false, fmt.Errorf("vllm: %s: field %q does not belong to %s", field, key, typ)
		}
	}
	for _, key := range required {
		if !seen[key] {
			return e, false, fmt.Errorf("vllm: %s: %s without %q", field, typ, key)
		}
	}
	switch typ {
	case "BlockStored":
		e.Type = BlockStored
	case "BlockRemoved":
		e.Type = BlockRemoved
	case "AllBlocksCleared":
		e.Type = AllBlocksCleared
	}
	return e, true, nil
}

// storedField and removedField report whether key is a field of
// BlockStored or BlockRemoved.
func storedField(key string) bool {
	switch key {
	case "block_hashes", "parent_block_hash", "token_ids", "block_size", "lora_id", "medium", "lora_name",
		"extra_keys", "group_idx", "kv_cache_spec_kind", "kv_cache_spec_sliding_window", "locality",
		"ownership", "session_id":
		return true
	}
	return false
}

func removedField(key string) bool {
	switch key {
	case "block_hashes", "medium", "group_idx", "locality", "ownership":
		return true
	}
	return false
}

// knownField reports whether key is a field this package decodes for some type.
func knownField(key string) bool { return storedField(key) || removedField(key) }

// fieldsOf returns which fields an event type may carry and those it always
// carries (the ones without a default value in vLLM, which msgspec always
// writes); allowed is nil for an unknown type.
func fieldsOf(typ string) (allowed func(string) bool, required []string) {
	switch typ {
	case "BlockStored":
		return storedField, []string{"block_hashes", "parent_block_hash", "token_ids", "block_size", "lora_id", "medium", "lora_name"}
	case "BlockRemoved":
		return removedField, []string{"block_hashes", "medium"}
	case "AllBlocksCleared":
		return func(string) bool { return false }, nil
	}
	return nil, nil
}

// extraKeys reads the per-block extra keys: an array with one entry per
// block, each nil or an array of bare keys.
func (d *decoder) extraKeys(field string) ([]BlockExtra, error) {
	c, err := d.peek(field)
	if err != nil {
		return nil, err
	}
	if isNil(c) {
		return nil, d.dec.DecodeNil()
	}
	n, err := d.arrayLen(field)
	if err != nil {
		return nil, err
	}
	out := make([]BlockExtra, n)
	for i := range n {
		f := fmt.Sprintf("%s[%d]", field, i)
		c, err := d.peek(f)
		if err != nil {
			return nil, err
		}
		if isNil(c) {
			if err := d.dec.DecodeNil(); err != nil {
				return nil, err
			}
			continue
		}
		m, err := d.arrayLen(f)
		if err != nil {
			return nil, err
		}
		out[i].Items = make([]ExtraItem, 0, m)
		for j := range m {
			g := fmt.Sprintf("%s[%d]", f, j)
			c, err := d.peek(g)
			if err != nil {
				return nil, err
			}
			item := ExtraItem{Kind: ExtraOther}
			switch {
			case isStr(c):
				item.Kind = ExtraString
				if item.Str, err = d.str(g); err != nil {
					return nil, err
				}
			case isArray(c):
				item.Kind = ExtraArray
				err = d.dec.Skip()
			case isBin(c):
				item.Kind = ExtraBytes
				err = d.dec.Skip()
			default:
				err = d.dec.Skip()
			}
			if err != nil {
				return nil, fmt.Errorf("vllm: %s: %w", g, err)
			}
			out[i].Items = append(out[i].Items, item)
		}
	}
	return out, nil
}
