package vllm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// Message is one message of vLLM's event stream: its three frames, with
// the sequence number decoded.
type Message struct {
	Topic   []byte
	Seq     uint64
	Payload []byte
}

// ParseFrames reads a message from the frames a subscriber receives:
// topic, 8-byte big-endian sequence number, payload.
func ParseFrames(frames [][]byte) (Message, error) {
	if len(frames) != 3 {
		return Message{}, fmt.Errorf("vllm: message of %d frames, want topic, sequence number and payload", len(frames))
	}
	if len(frames[1]) != 8 {
		return Message{}, fmt.Errorf("vllm: sequence frame of %d bytes, want 8", len(frames[1]))
	}
	return Message{Topic: frames[0], Seq: binary.BigEndian.Uint64(frames[1]), Payload: frames[2]}, nil
}

// ReadRecording reads a recorded stream: a sequence of msgpack arrays, one
// per message, each holding the message's three frames as bytes (the form
// scripts/record_vllm_events.py writes).
func ReadRecording(r io.Reader) ([]Message, error) {
	dec := msgpack.NewDecoder(bufio.NewReader(r))
	var out []Message
	for i := 0; ; i++ {
		c, err := dec.PeekCode()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("vllm: recording message %d: %w", i, err)
		}
		if !isArray(c) {
			return nil, fmt.Errorf("vllm: recording message %d: want an array of frames, got msgpack type 0x%02x", i, c)
		}
		n, err := dec.DecodeArrayLen()
		if err != nil {
			return nil, fmt.Errorf("vllm: recording message %d: %w", i, err)
		}
		if n < 0 || n > 3 {
			return nil, fmt.Errorf("vllm: recording message %d: %d frames, want 3", i, n)
		}
		frames := make([][]byte, n)
		for j := range frames {
			c, err := dec.PeekCode()
			if err != nil {
				return nil, fmt.Errorf("vllm: recording message %d frame %d: %w", i, j, err)
			}
			if !msgpcode.IsBin(c) {
				return nil, fmt.Errorf("vllm: recording message %d frame %d: want bytes, got msgpack type 0x%02x", i, j, c)
			}
			if frames[j], err = readFrame(dec); err != nil {
				return nil, fmt.Errorf("vllm: recording message %d frame %d: %w", i, j, err)
			}
		}
		m, err := ParseFrames(frames)
		if err != nil {
			return nil, fmt.Errorf("vllm: recording message %d: %w", i, err)
		}
		out = append(out, m)
	}
}

// MaxRecordedFrame is the longest frame ReadRecording accepts. A recorded
// frame is one ZMQ frame of vLLM's event stream: a topic, a sequence number
// or a batch of events, kilobytes in practice.
const MaxRecordedFrame = 64 << 20

// readFrame reads one bin value. Not DecodeBytes: msgpack allocates the
// length a bin header claims before reading any of it, so a few bytes
// claiming 4 GB would allocate 4 GB. A recording is a stream of unknown
// length, so the claimed length is capped, and the frame is read in pieces
// that grow with the bytes actually read.
func readFrame(dec *msgpack.Decoder) ([]byte, error) {
	n, err := dec.DecodeBytesLen()
	if err != nil {
		return nil, err
	}
	if n > MaxRecordedFrame {
		return nil, fmt.Errorf("frame of %d bytes, longer than the %d accepted", n, MaxRecordedFrame)
	}
	b := make([]byte, 0, min(n, 64<<10))
	for len(b) < n {
		start := len(b)
		b = append(b, make([]byte, min(n-start, max(start, 64<<10)))...)
		if err := dec.ReadFull(b[start:]); err != nil {
			return nil, err
		}
	}
	return b, nil
}
