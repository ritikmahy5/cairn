//go:build integration

package etcdtest

import (
	"io"
	"net"
	"sync"
	"testing"
)

// Proxy forwards TCP connections to etcd and can cut them all at once, so
// a test can make etcd unreachable abruptly. (Closing the embedded server
// is no outage: it drains open streams for seconds while it keeps
// expiring leases.)
type Proxy struct {
	t      *testing.T
	addr   string
	target string
	mu     sync.Mutex
	l      net.Listener
	conns  []net.Conn
}

// StartProxy forwards a fresh loopback address to target until the test
// ends.
func StartProxy(t *testing.T, target string) *Proxy {
	t.Helper()
	p := &Proxy{t: t, addr: FreeAddr(t), target: target}
	p.Heal()
	t.Cleanup(p.Cut)
	return p
}

// Heal accepts connections again, on the same address.
func (p *Proxy) Heal() {
	p.t.Helper()
	l, err := net.Listen("tcp", p.addr)
	if err != nil {
		p.t.Fatal(err)
	}
	p.mu.Lock()
	p.l = l
	p.mu.Unlock()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, u)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(u, c); _ = u.Close() }()
			go func() { _, _ = io.Copy(c, u); _ = c.Close() }()
		}
	}()
}

// Cut closes every connection and refuses new ones until Heal.
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.l != nil {
		_ = p.l.Close()
		p.l = nil
	}
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// Addr returns the proxy's host:port.
func (p *Proxy) Addr() string { return p.addr }
