//go:build integration

// Package etcdtest runs a real single-member etcd inside a test process,
// for integration tests. It builds only with the integration tag, so the
// etcd server never ends up in a Cairn binary.
//
// The server keeps etcd's default heartbeat (100 ms) and election timeout
// (1 s), which make its minimum lease time-to-live 2 s.
package etcdtest

import (
	"net"
	"net/url"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

// Server is an embedded etcd.
type Server struct {
	t      *testing.T
	dir    string
	client string // client URL, http://host:port
	peer   string
	srv    *embed.Etcd
}

// FreeAddr returns a loopback address with a currently unused port.
func FreeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// Start runs an etcd for the rest of the test.
func Start(t *testing.T) *Server {
	t.Helper()
	s := &Server{t: t, dir: t.TempDir(), client: "http://" + FreeAddr(t), peer: "http://" + FreeAddr(t)}
	s.start()
	t.Cleanup(s.Stop)
	return s
}

// ClientURL returns the URL clients connect to.
func (s *Server) ClientURL() string { return s.client }

// ClientAddr returns the client host:port.
func (s *Server) ClientAddr() string { return s.client[len("http://"):] }

func (s *Server) start() {
	s.t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = s.dir
	cfg.LogLevel = "error"
	cu, pu := mustURL(s.t, s.client), mustURL(s.t, s.peer)
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{cu}, []url.URL{cu}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{pu}, []url.URL{pu}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	srv, err := embed.StartEtcd(cfg)
	if err != nil {
		s.t.Fatal(err)
	}
	select {
	case <-srv.Server.ReadyNotify():
	case <-time.After(30 * time.Second):
		srv.Close()
		s.t.Fatal("embedded etcd did not become ready in 30 s")
	}
	s.srv = srv
}

// Stop closes the server. Closing drains open streams for seconds while
// the server keeps running (and expiring leases), so it is not a way to
// make etcd unreachable abruptly; use a Proxy for that.
func (s *Server) Stop() {
	if s.srv != nil {
		s.srv.Close()
		s.srv = nil
	}
}

func mustURL(t *testing.T, s string) url.URL {
	t.Helper()
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return *u
}
