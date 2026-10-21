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
	// was started without one, in which case gaps cannot be filled and a
	// lost connection cannot be noticed (see Heartbeat).
	ReplayEndpoint string
	// Topic is the topic the engine publishes under ("" by default).
	Topic string
	// ReplayTimeout bounds how long a replay may take; a replay that has
	// not ended by then is treated as having ended.
	ReplayTimeout time.Duration
	// Heartbeat is how often, with a replay endpoint, the subscriber asks
	// for a replay of what it has not seen yet. An engine always answers,
	// if only with the end of the replay, so no answer within ReplayTimeout
	// means the connection to the engine is gone. Zero means 5 s.
	Heartbeat time.Duration
}

// handlerError wraps an error returned by the caller's handler, which ends
// the subscription instead of causing a reconnect.
type handlerError struct{ err error }

func (e handlerError) Error() string { return e.err.Error() }
func (e handlerError) Unwrap() error { return e.err }

// Subscribe connects to an engine and calls handle with every message, in
// order, until ctx ends or handle fails. Connecting retries until the
// engine is up. When the connection is lost (the engine restarted, or the
// network failed) it reconnects with fresh sockets and starts over: the
// engine's history is asked for again and the next message is marked Lost,
// because events may have been missed meanwhile.
func Subscribe(ctx context.Context, cfg SubscriberConfig, log *slog.Logger, handle func(Delivery) error) error {
	if cfg.Endpoint == "" {
		return errors.New("vllm: subscriber needs the engine's event endpoint")
	}
	if cfg.ReplayTimeout <= 0 {
		return errors.New("vllm: subscriber needs a positive replay timeout")
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 5 * time.Second
	}
	if cfg.ReplayEndpoint == "" {
		log.Warn("no vLLM replay endpoint: missed events cannot be fetched again, and a silent engine cannot be told from a lost one")
	}
	stream := NewStream()
	wait := 250 * time.Millisecond
	for {
		started := time.Now()
		err := session(ctx, cfg, log, stream, handle)
		var he handlerError
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.As(err, &he):
			return he.err
		}
		if time.Since(started) > time.Minute {
			wait = 250 * time.Millisecond // the connection had been up a while
		}
		log.Warn("lost the connection to vLLM; reconnecting and starting over", "err", err, "retry_in", wait)
		if err := handle(stream.Reset()); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, 10*time.Second)
	}
}

// session runs one connection to the engine until it fails.
func session(ctx context.Context, cfg SubscriberConfig, log *slog.Logger, stream *Stream, handle func(Delivery) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Each session dials fresh sockets and reconnects itself (Subscribe
	// loops): a socket that reconnected on its own would hide that events
	// may have been missed.
	opts := []zmq4.Option{zmq4.WithDialerMaxRetries(-1), zmq4.WithDialerRetry(time.Second),
		zmq4.WithAutomaticReconnect(false), zmq4.WithTimeout(cfg.ReplayTimeout)}
	sub := zmq4.NewSub(ctx, opts...)
	defer func() { _ = sub.Close() }()
	if err := sub.Dial(cfg.Endpoint); err != nil {
		return fmt.Errorf("vllm: subscribe to %s: %w", cfg.Endpoint, err)
	}
	if err := sub.SetOption(zmq4.OptionSubscribe, cfg.Topic); err != nil {
		return fmt.Errorf("vllm: subscribe to topic %q: %w", cfg.Topic, err)
	}
	var dealer zmq4.Socket
	if cfg.ReplayEndpoint != "" {
		dealer = zmq4.NewDealer(ctx, opts...)
		defer func() { _ = dealer.Close() }()
		if err := dealer.Dial(cfg.ReplayEndpoint); err != nil {
			return fmt.Errorf("vllm: connect to replay endpoint %s: %w", cfg.ReplayEndpoint, err)
		}
	}
	log.Info("subscribed to vLLM events", "endpoint", cfg.Endpoint, "replay", cfg.ReplayEndpoint)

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

	// outstanding counts replay requests (heartbeats included) whose end
	// marker has not arrived; only the end of the latest one ends the
	// stream's replay, so a late end of one that timed out cannot cut the
	// next one short.
	outstanding := 0
	answered := time.Now() // the last time the engine ended a replay
	deliver := func(ds []Delivery) error {
		for _, d := range ds {
			if err := handle(d); err != nil {
				return handlerError{err}
			}
		}
		return nil
	}
	send := func(from uint64) error {
		var seq [8]byte
		binary.BigEndian.PutUint64(seq[:], from)
		if err := dealer.Send(zmq4.NewMsgFrom([]byte{}, seq[:])); err != nil {
			return fmt.Errorf("vllm: replay request: %w", err)
		}
		outstanding++
		return nil
	}
	replayTimer := time.NewTimer(time.Hour)
	replayTimer.Stop()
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
		replayTimer.Reset(cfg.ReplayTimeout)
		return send(from)
	}
	ended := func() error {
		replayTimer.Stop()
		out, from, again := stream.ReplayDone()
		if err := deliver(out); err != nil {
			return err
		}
		if again {
			return request(from)
		}
		return nil
	}
	heartbeat := time.NewTicker(cfg.Heartbeat)
	defer heartbeat.Stop()
	if from, ok := stream.PendingReplay(); ok {
		if err := request(from); err != nil {
			return err
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errs:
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
				answered = time.Now()
				outstanding = max(0, outstanding-1)
				if outstanding == 0 && stream.Replaying() {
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
		case <-replayTimer.C:
			log.Warn("vLLM replay timed out; treating what it did not bring as lost", "timeout", cfg.ReplayTimeout)
			outstanding = 0 // later end markers must not wait for this one's
			if err := ended(); err != nil {
				return err
			}
		case <-heartbeat.C:
			if dealer == nil {
				continue
			}
			if outstanding > 0 && time.Since(answered) > cfg.Heartbeat+cfg.ReplayTimeout {
				return errors.New("vllm: the engine has stopped answering replay requests")
			}
			if outstanding == 0 {
				// Ask for what has not been seen: an engine that is up
				// always answers, if only with the end marker.
				if err := send(stream.next); err != nil {
					return err
				}
			}
		}
	}
}
