package etcdembed

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

type Server struct {
	endpoint  string
	etcd      *embed.Etcd
	dir       string
	closeOnce sync.Once
}

func Start(ctx context.Context) (*Server, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	dir, err := os.MkdirTemp("", "etcdx-demo-*")
	if err != nil {
		return nil, fmt.Errorf("etcdembed: create temp dir: %w", err)
	}

	cfg := embed.NewConfig()
	cfg.Dir = dir
	cfg.Name = sanitizeName(fmt.Sprintf("etcdx-demo-%d", time.Now().UnixNano()))
	cfg.Logger = "zap"
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{os.DevNull}
	cfg.InitialClusterToken = cfg.Name + "-cluster"

	peerURL, err := freeURL()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("etcdembed: allocate peer url: %w", err)
	}
	clientURL, err := freeURL()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("etcdembed: allocate client url: %w", err)
	}

	cfg.ListenPeerUrls = []url.URL{peerURL}
	cfg.AdvertisePeerUrls = []url.URL{peerURL}
	cfg.ListenClientUrls = []url.URL{clientURL}
	cfg.AdvertiseClientUrls = []url.URL{clientURL}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("etcdembed: start embedded etcd: %w", err)
	}

	server := &Server{
		endpoint: clientURL.String(),
		etcd:     etcd,
		dir:      dir,
	}

	select {
	case <-etcd.Server.ReadyNotify():
		return server, nil
	case err := <-etcd.Err():
		_ = server.Close()
		return nil, fmt.Errorf("etcdembed: embedded etcd failed before ready: %w", err)
	case <-ctx.Done():
		_ = server.Close()
		return nil, fmt.Errorf("etcdembed: wait ready: %w", ctx.Err())
	case <-time.After(30 * time.Second):
		_ = server.Close()
		return nil, fmt.Errorf("etcdembed: embedded etcd did not become ready in time")
	}
}

func (s *Server) Endpoint() string {
	if s == nil {
		return ""
	}
	return s.endpoint
}

func (s *Server) Close() error {
	if s == nil {
		return nil
	}

	s.closeOnce.Do(func() {
		if s.etcd != nil {
			s.etcd.Close()
			select {
			case <-s.etcd.Err():
			case <-time.After(3 * time.Second):
			}
		}
		if s.dir != "" {
			_ = os.RemoveAll(s.dir)
		}
	})

	return nil
}

func freeURL() (url.URL, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return url.URL{}, err
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		return url.URL{}, err
	}

	parsed, err := url.Parse("http://" + addr)
	if err != nil {
		return url.URL{}, err
	}
	return *parsed, nil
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
		return "etcdx-demo"
	}
	return name
}
