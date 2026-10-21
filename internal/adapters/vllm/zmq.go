package vllm

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-zeromq/zmq4"
)

// isEnd reports whether a replay frame holds the sequence number vLLM sends
// to end a replay: -1 as 8 big-endian bytes.
func isEnd(seq []byte) bool { return len(seq) == 8 && binary.BigEndian.Uint64(seq) == 1<<64-1 }

// SubscriberConfig says where a vLLM engine publishes its events.
type SubscriberConfig struct {
	// Endpoint is the engine's PUB socket, e.g. "tcp://10.0.0.5:5557"
	// (vLLM's --kv-events-config endpoint, with the engine's address).
	Endpoint string
	// ReplayEndpoint is its ROUTER socket for replays; empty if the engine
	// was started without one, in which case gaps cannot be filled.
	ReplayEndpoint string
	// Topic is the topic the engine publishes under ("" by default).
	Topic string
	// ReplayTimeout bounds how long a replay may take; a replay that has
	// not ended by then is treated as having ended.
	ReplayTimeout time.Duration
}

// Subscribe connects to an engine and calls handle with every message, in
// order, until ctx ends or handle fails. Connecting retries until the
// engine is up; a lost connection is re-established.
func Subscribe(ctx context.Context, cfg SubscriberConfig, log *slog.Logger, handle func(Delivery) error) error {
	if cfg.Endpoint == "" {
		return errors.New("vllm: subscriber needs the engine's event endpoint")
	}
	if cfg.ReplayTimeout <= 0 {
		return errors.New("vllm: subscriber needs a positive replay timeout")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts := []zmq4.Option{zmq4.WithDialerMaxRetries(-1), zmq4.WithDialerRetry(time.Second), zmq4.WithAutomaticReconnect(true)}
	sub := zmq4.NewSub(ctx, opts...)
	defer func() { _ = sub.Close() }()
	if err := sub.Dial(cfg.Endpoint); err != nil {
		return fmt.Errorf("vllm: subscribe to %s: %w", cfg.Endpoint, err)
	}
	if err := sub.SetOption(zmq4.OptionSubscribe, cfg.Topic); err != nil {
		return fmt.Errorf("vllm: subscribe to topic %q: %w", cfg.Topic, err)
	}
	log.Info("subscribed to vLLM events", "endpoint", cfg.Endpoint, "replay", cfg.ReplayEndpoint)

	var dealer zmq4.Socket
	if cfg.ReplayEndpoint != "" {
		dealer = zmq4.NewDealer(ctx, opts...)
		defer func() { _ = dealer.Close() }()
		if err := dealer.Dial(cfg.ReplayEndpoint); err != nil {
			return fmt.Errorf("vllm: connect to replay endpoint %s: %w", cfg.ReplayEndpoint, err)
		}
	}

	published, replayed := make(chan zmq4.Msg), make(chan zmq4.Msg)
	errs := make(chan error, 2)
	recv := func(s zmq4.Socket, out chan<- zmq4.Msg) {
		for {
			m, err := s.Recv()
			if err != nil {
				errs <- err
				return
			}
			select {
			case out <- m:
			case <-ctx.Done():
				return
			}
		}
	}
	go recv(sub, published)
	if dealer != nil {
		go recv(dealer, replayed)
	}

	stream := NewStream()
	// outstanding counts replay requests whose end marker has not arrived;
	// only the end of the latest one ends the stream's replay, so a late
	// end of one that timed out cannot cut the next one short.
	outstanding := 0
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	deliver := func(ds []Delivery) error {
		for _, d := range ds {
			if err := handle(d); err != nil {
				return err
			}
		}
		return nil
	}
	request := func(from uint64) error {
		if dealer == nil {
			// Nothing can fill a gap: end each replay at once.
			for again := true; again; {
				var out []Delivery
				out, _, again = stream.ReplayDone()
				if err := deliver(out); err != nil {
					return err
				}
			}
			return nil
		}
		var seq [8]byte
		binary.BigEndian.PutUint64(seq[:], from)
		if err := dealer.Send(zmq4.NewMsgFrom([]byte{}, seq[:])); err != nil {
			return fmt.Errorf("vllm: replay request: %w", err)
		}
		outstanding++
		timer.Reset(cfg.ReplayTimeout)
		return nil
	}
	ended := func() error {
		timer.Stop()
		out, from, again := stream.ReplayDone()
		if err := deliver(out); err != nil {
			return err
		}
		if again {
			return request(from)
		}
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errs:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("vllm: receive: %w", err)
		case zm := <-published:
			m, err := ParseFrames(zm.Frames)
			if err != nil {
				log.Warn("dropping malformed vLLM message", "err", err)
				continue
			}
			out, from, replay := stream.Published(m)
			if err := deliver(out); err != nil {
				return err
			}
			if replay {
				if err := request(from); err != nil {
					return err
				}
			}
		case zm := <-replayed:
			// A DEALER sees the ROUTER's reply without the identity frame:
			// an empty delimiter, then topic, sequence number, payload.
			frames := zm.Frames
			if len(frames) != 4 || len(frames[0]) != 0 {
				log.Warn("dropping malformed vLLM replay message", "frames", len(frames))
				continue
			}
			if isEnd(frames[2]) {
				outstanding--
				if outstanding <= 0 {
					outstanding = 0
					if err := ended(); err != nil {
						return err
					}
				}
				continue
			}
			m, err := ParseFrames(frames[1:])
			if err != nil {
				log.Warn("dropping malformed vLLM replay message", "err", err)
				continue
			}
			if err := deliver(stream.Replayed(m)); err != nil {
				return err
			}
		case <-timer.C:
			log.Warn("vLLM replay timed out; treating what it did not bring as lost", "timeout", cfg.ReplayTimeout)
			if err := ended(); err != nil {
				return err
			}
		}
	}
}
