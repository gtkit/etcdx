package etcdx_test

import (
	"context"
	"log"
	"time"

	gtlogger "github.com/gtkit/logger"

	"github.com/gtkit/etcdx"
)

func ExampleNew() {
	client, err := etcdx.New(
		etcdx.Config{
			Endpoints: []string{"127.0.0.1:2379"},
			Namespace: "/prod/app",
		},
		etcdx.WithLogger(gtlogger.Channel("etcdx")),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := client.Put(ctx, "config/db_dsn", "postgres://app:secret@db:5432/app"); err != nil {
		log.Fatal(err)
	}

	got, err := client.Get(ctx, "config/db_dsn")
	if err != nil {
		log.Fatal(err)
	}
	if got.Count == 0 {
		log.Fatal("missing config")
	}
}

func ExampleClient_WatchPrefix() {
	client, err := etcdx.New(etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Namespace: "/prod/app",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	stream, err := client.WatchPrefix(
		context.Background(),
		"services/",
		etcdx.WithWatchCreatedNotify(),
		etcdx.WithWatchPrevKV(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Stop()

	for event := range stream.C() {
		if event.Created || event.ProgressNotify {
			continue
		}
		log.Printf("watch event type=%s key=%s", event.Type, event.KV.Key)
	}
}

func ExampleClient_KeepAlive() {
	client, err := etcdx.New(etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Lease: etcdx.LeaseConfig{
			KeepAliveTimeout: 2 * time.Second,
			MinimumTTL:       1,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	lease, err := client.GrantLease(context.Background(), 10)
	if err != nil {
		log.Fatal(err)
	}

	stream, err := client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Stop()

	select {
	case ka, ok := <-stream.C():
		if !ok {
			log.Fatal("keepalive stream closed")
		}
		log.Printf("lease=%d ttl=%d", ka.ID, ka.TTL)
	case <-time.After(5 * time.Second):
		log.Fatal("keepalive timeout")
	}
}
