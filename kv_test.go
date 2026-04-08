package etcdx

import (
	"context"
	"testing"

	"github.com/gtkit/etcdx/internal/testetcd"
)

func TestKVPutGetDelete(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/kv",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	if _, err := client.Put(ctx, "foo", "bar"); err != nil {
		t.Fatalf("put: %v", err)
	}

	got, err := client.Get(ctx, "foo")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Count != 1 {
		t.Fatalf("unexpected count: %d", got.Count)
	}
	if len(got.KVs) != 1 {
		t.Fatalf("unexpected kv count: %d", len(got.KVs))
	}
	if string(got.KVs[0].Key) != "foo" {
		t.Fatalf("unexpected key: %q", string(got.KVs[0].Key))
	}
	if string(got.KVs[0].Value) != "bar" {
		t.Fatalf("unexpected value: %q", string(got.KVs[0].Value))
	}

	deleted, err := client.Delete(ctx, "foo")
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if deleted.Deleted != 1 {
		t.Fatalf("unexpected deleted count: %d", deleted.Deleted)
	}

	afterDelete, err := client.Get(ctx, "foo")
	if err != nil {
		t.Fatalf("get after delete: %v", err)
	}
	if afterDelete.Count != 0 {
		t.Fatalf("unexpected count after delete: %d", afterDelete.Count)
	}
}

func TestKVGetPrefix(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/prefix",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	for key, value := range map[string]string{
		"svc/a": "one",
		"svc/b": "two",
	} {
		if _, err := client.Put(ctx, key, value); err != nil {
			t.Fatalf("put %q: %v", key, err)
		}
	}

	got, err := client.Get(ctx, "svc/", WithGetPrefix())
	if err != nil {
		t.Fatalf("get prefix: %v", err)
	}
	if got.Count != 2 {
		t.Fatalf("unexpected count: %d", got.Count)
	}
	if len(got.KVs) != 2 {
		t.Fatalf("unexpected kv count: %d", len(got.KVs))
	}
}

func TestTxnCompareAndSet(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/txn",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	if _, err := client.Put(ctx, "item", "old"); err != nil {
		t.Fatalf("seed put: %v", err)
	}

	result, err := client.Txn(ctx).
		If(CompareValue("item", "=", "old")).
		Then(OpPut("item", "new")).
		Else(OpPut("item", "wrong")).
		Commit()
	if err != nil {
		t.Fatalf("commit txn: %v", err)
	}
	if !result.Succeeded {
		t.Fatal("expected transaction to succeed")
	}

	got, err := client.Get(ctx, "item")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.KVs) != 1 || string(got.KVs[0].Value) != "new" {
		t.Fatalf("unexpected kvs: %#v", got.KVs)
	}
}

func TestGetFromKeyRespectsNamespace(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/tenant",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	for key, value := range map[string]string{
		"/tenant/a": "one",
		"/tenant/b": "two",
		"/zz":       "outside",
	} {
		if _, err := client.Raw().Put(ctx, key, value); err != nil {
			t.Fatalf("seed raw put %q: %v", key, err)
		}
	}

	got, err := client.Get(ctx, "a", WithGetFromKey())
	if err != nil {
		t.Fatalf("get from key: %v", err)
	}
	if got.Count != 2 {
		t.Fatalf("unexpected count: %d", got.Count)
	}
	if len(got.KVs) != 2 {
		t.Fatalf("unexpected kv count: %d", len(got.KVs))
	}
	if string(got.KVs[0].Key) != "a" || string(got.KVs[1].Key) != "b" {
		t.Fatalf("unexpected keys: %#v", got.KVs)
	}
}

func TestDeleteFromKeyRespectsNamespace(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/tenant",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	for key, value := range map[string]string{
		"/tenant/a": "one",
		"/tenant/b": "two",
		"/zz":       "outside",
	} {
		if _, err := client.Raw().Put(ctx, key, value); err != nil {
			t.Fatalf("seed raw put %q: %v", key, err)
		}
	}

	deleted, err := client.Delete(ctx, "a", WithDeleteFromKey())
	if err != nil {
		t.Fatalf("delete from key: %v", err)
	}
	if deleted.Deleted != 2 {
		t.Fatalf("unexpected deleted count: %d", deleted.Deleted)
	}

	outside, err := client.Raw().Get(ctx, "/zz")
	if err != nil {
		t.Fatalf("get outside key: %v", err)
	}
	if outside.Count != 1 {
		t.Fatalf("outside key should remain, got count=%d", outside.Count)
	}
}

func TestTxnOpDeleteFromKeyRespectsNamespace(t *testing.T) {
	t.Parallel()

	srv := testetcd.Start(t)
	client, err := New(Config{
		Endpoints: []string{srv.Endpoint()},
		Namespace: "/tenant",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	ctx := context.Background()
	for key, value := range map[string]string{
		"/tenant/a": "one",
		"/tenant/b": "two",
		"/zz":       "outside",
	} {
		if _, err := client.Raw().Put(ctx, key, value); err != nil {
			t.Fatalf("seed raw put %q: %v", key, err)
		}
	}

	result, err := client.Txn(ctx).
		Then(OpDelete("a", WithDeleteFromKey())).
		Commit()
	if err != nil {
		t.Fatalf("txn delete from key: %v", err)
	}
	if !result.Succeeded {
		t.Fatal("expected transaction to succeed")
	}

	outside, err := client.Raw().Get(ctx, "/zz")
	if err != nil {
		t.Fatalf("get outside key: %v", err)
	}
	if outside.Count != 1 {
		t.Fatalf("outside key should remain, got count=%d", outside.Count)
	}
}
