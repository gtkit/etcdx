package election_test

import (
	"context"
	"log"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/election"
)

func ExampleElector_Campaign() {
	client, err := etcdx.New(etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Namespace: "/prod/app",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	elector := election.New(client, election.WithDefaultTTL(10))

	leader, err := elector.Campaign(context.Background(), "leaders/api", "node-a")
	if err != nil {
		log.Fatal(err)
	}
	defer leader.Resign(context.Background())

	observer, err := elector.Observe(context.Background(), "leaders/api")
	if err != nil {
		log.Fatal(err)
	}
	defer observer.Stop()

	event := <-observer.C()
	log.Printf("leader=%s lease=%d", event.Value, leader.LeaseID())
}
