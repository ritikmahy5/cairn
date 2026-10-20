package live

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/ritikmahy5/cairn/internal/membership"
)

// FollowShardMap follows src in the background and returns the first shard
// map, waiting at most wait for it. Every later map is passed to later, on
// the following goroutine. The returned channel reports how following
// ended.
func FollowShardMap(ctx context.Context, src membership.ShardMapSource, wait time.Duration, later func(membership.ShardMap)) (membership.ShardMap, <-chan error, error) {
	first := make(chan membership.ShardMap, 1)
	done := make(chan error, 1)
	seen := false
	go func() {
		done <- src.WatchShardMap(ctx, func(s membership.ShardMap) {
			if !seen {
				seen = true
				first <- s
				return
			}
			later(s)
		})
	}()
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case s := <-first:
		return s, done, nil
	case err := <-done:
		return membership.ShardMap{}, nil, fmt.Errorf("live: reading the shard map: %w", err)
	case <-t.C:
		return membership.ShardMap{}, nil, fmt.Errorf("live: no shard map published within %v; publish one with cairnctl shardmap publish", wait)
	case <-ctx.Done():
		return membership.ShardMap{}, nil, ctx.Err()
	}
}

// Serve runs srv on lis until ctx ends, then stops it, giving open calls
// and streams up to grace to finish.
func Serve(ctx context.Context, srv *grpc.Server, lis net.Listener, grace time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(lis) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() { srv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(grace):
		srv.Stop()
	}
	if err := <-errc; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// ServeAnnounced serves srv on lis and keeps a announced in m with the
// given lease time-to-live, until ctx ends or either fails; whichever ends
// first ends the other, and the announcement is withdrawn on the way out.
func ServeAnnounced(ctx context.Context, srv *grpc.Server, lis net.Listener, m *membership.Etcd, a membership.Announcement, ttl time.Duration) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	announced := make(chan error, 1)
	go func() { announced <- m.Announce(ctx, a, ttl) }()
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, srv, lis, 5*time.Second) }()
	select {
	case err := <-announced:
		cancel()
		serr := <-served
		if !errors.Is(err, context.Canceled) {
			return fmt.Errorf("live: announcing %s %s: %w", a.Kind, a.Node, err)
		}
		return serr
	case err := <-served:
		cancel()
		<-announced
		return err
	}
}

// MetricsAddr returns the address others scrape metrics at: the host of
// advertised (the component's gRPC address) with the port of listen (its
// metrics listen address), unless listen names a host itself.
func MetricsAddr(advertised, listen string) (string, error) {
	lhost, lport, err := net.SplitHostPort(listen)
	if err != nil {
		return "", fmt.Errorf("live: metrics listen address %q: %w", listen, err)
	}
	if lhost != "" && lhost != "0.0.0.0" && lhost != "::" {
		return listen, nil
	}
	host, _, err := net.SplitHostPort(advertised)
	if err != nil {
		return "", fmt.Errorf("live: advertised address %q: %w", advertised, err)
	}
	return net.JoinHostPort(host, lport), nil
}

// StopOnError cancels when done delivers an error other than
// cancellation, and returns a function reporting that error. Services
// use it to stop when following the shard map fails: a record they cannot
// read must not be ignored.
func StopOnError(done <-chan error, cancel context.CancelFunc) func() error {
	var mu sync.Mutex
	var failed error
	go func() {
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			mu.Lock()
			failed = err
			mu.Unlock()
			cancel()
		}
	}()
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		return failed
	}
}
