package registry_test

import (
	"context"
	"log"

	"github.com/gtkit/etcdx"
	"github.com/gtkit/etcdx/registry"
)

func ExampleRegistry_Register() {
	client, err := etcdx.New(etcdx.Config{
		Endpoints: []string{"127.0.0.1:2379"},
		Namespace: "/prod/app",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	reg := registry.New(client)

	registration, err := reg.Register(context.Background(), registry.Service{
		Name:    "api",
		ID:      "node-a",
		Address: "10.0.0.10:8080",
		Version: "v1.2.3",
		Tags:    []string{"blue", "grpc"},
		Metadata: map[string]string{
			"zone": "cn-east-1a",
		},
		Status: "passing",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer registration.Deregister(context.Background())

	instances, err := reg.Discover(context.Background(), "api")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("instances=%d", len(instances))
}
