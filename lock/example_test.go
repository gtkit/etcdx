package lock_test

import (
	"context"
	"log"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/lock"
)

func ExampleLocker_Acquire() {
	client, err := etcdx.New(etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Namespace: "/prod/app",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	locker := lock.New(client, lock.WithDefaultTTL(15))
	mutex, err := locker.Acquire(context.Background(), "jobs/reconcile")
	if err != nil {
		log.Fatal(err)
	}
	defer mutex.Unlock(context.Background())

	log.Printf("acquired lock key=%s lease=%d", mutex.Key(), mutex.LeaseID())
}
