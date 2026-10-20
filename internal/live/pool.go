package live

import (
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Pool keeps one client connection per address; gRPC multiplexes every
// call and stream to that address over it.
type Pool struct {
	opts  []grpc.DialOption
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// reconnect returns how fast a pooled connection retries after it fails. gRPC's
// default backoff grows to two minutes, so a peer that comes back after a
// partition of a few tens of seconds would stay unreachable for several
// more; every peer in the pool is inside the cluster, where a retry each
// second at most costs nothing.
func reconnect() grpc.ConnectParams {
	return grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
		MinConnectTimeout: 2 * time.Second,
	}
}

// NewPool returns a pool that dials with opts, retrying failed connections
// at least once a second.
func NewPool(opts ...grpc.DialOption) *Pool {
	opts = append([]grpc.DialOption{grpc.WithConnectParams(reconnect())}, opts...)
	return &Pool{opts: opts, conns: map[string]*grpc.ClientConn{}}
}

// Conn returns the connection to addr. Connections are established lazily
// and re-established by gRPC after failures.
func (p *Pool) Conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.conns[addr]; c != nil {
		return c, nil
	}
	c, err := grpc.NewClient(addr, p.opts...)
	if err != nil {
		return nil, fmt.Errorf("live: client for %s: %w", addr, err)
	}
	p.conns[addr] = c
	return c, nil
}

// Close closes every connection.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = map[string]*grpc.ClientConn{}
}

// IndexClientsAt returns index clients for the nodes in addrs.
func IndexClientsAt(p *Pool, addrs map[sm.NodeID]string) IndexClients {
	return func(n sm.NodeID) (cairnv1.IndexServiceClient, error) {
		addr, ok := addrs[n]
		if !ok {
			return nil, fmt.Errorf("live: no address for index replica %q", n)
		}
		c, err := p.Conn(addr)
		if err != nil {
			return nil, err
		}
		return cairnv1.NewIndexServiceClient(c), nil
	}
}

// RouterClientsAt returns router clients for the nodes in addrs.
func RouterClientsAt(p *Pool, addrs map[sm.NodeID]string) RouterClients {
	return func(n sm.NodeID) (cairnv1.RouterServiceClient, error) {
		addr, ok := addrs[n]
		if !ok {
			return nil, fmt.Errorf("live: no address for router %q", n)
		}
		c, err := p.Conn(addr)
		if err != nil {
			return nil, err
		}
		return cairnv1.NewRouterServiceClient(c), nil
	}
}
