package testetcd

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

type Server struct {
	endpoint string
	etcd     *embed.Etcd
}

func Start(t testing.TB) *Server {
	t.Helper()

	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.Name = sanitizeName(t.Name())
	cfg.Logger = "zap"
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{os.DevNull}
	cfg.InitialClusterToken = sanitizeName(t.Name()) + "-cluster"

	peerURL := mustURL(t, freeAddress(t))
	clientURL := mustURL(t, freeAddress(t))
	cfg.ListenPeerUrls = []url.URL{peerURL}
	cfg.AdvertisePeerUrls = []url.URL{peerURL}
	cfg.ListenClientUrls = []url.URL{clientURL}
	cfg.AdvertiseClientUrls = []url.URL{clientURL}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("start embedded etcd: %v", err)
	}

	select {
	case <-etcd.Server.ReadyNotify():
	case err := <-etcd.Err():
		etcd.Close()
		t.Fatalf("embedded etcd failed before ready: %v", err)
	case <-time.After(30 * time.Second):
		etcd.Server.Stop()
		etcd.Close()
		t.Fatal("embedded etcd did not become ready in time")
	}

	srv := &Server{
		endpoint: clientURL.String(),
		etcd:     etcd,
	}

	t.Cleanup(func() {
		etcd.Close()
		select {
		case <-etcd.Err():
		case <-time.After(3 * time.Second):
		}
	})

	return srv
}

func (s *Server) Endpoint() string {
	return s.endpoint
}

func sanitizeName(name string) string {
	name = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r
		case r >= 'A' && r <= 'Z':
			return r + ('a' - 'A')
		case r >= '0' && r <= '9':
			return r
		default:
			return '-'
		}
	}, name)
	name = strings.Trim(name, "-")
	if name == "" {
		return "test"
	}
	return name
}

func freeAddress(t testing.TB) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate address: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return fmt.Sprintf("http://%s", addr)
}

func mustURL(t testing.TB, raw string) url.URL {
	t.Helper()

	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return *parsed
}
