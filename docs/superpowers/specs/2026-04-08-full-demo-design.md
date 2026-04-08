# Full Demo Design

## Goal

Add a runnable example program under `examples/full_demo` that starts an embedded etcd instance and demonstrates the main `etcdx` capabilities end to end:

- client construction
- KV put/get
- watch
- lease keepalive
- distributed lock
- leader election
- service registry

The demo must be executable with:

```bash
go run ./examples/full_demo
```

## Constraints

- no dependency on test-only packages
- reuse the same public APIs shown in README
- output must be concise and deterministic enough for automated validation
- use `github.com/gtkit/logger` for the demo logger integration
- keep the demo self-contained so new users can run it locally without needing an external etcd cluster

## Approach

### Single Executable Demo

Create one executable:

- `examples/full_demo/main.go`

It will:

1. start embedded etcd
2. build an `etcdx.Client`
3. run each demo section in order
4. print stable markers for each successful stage
5. shut everything down cleanly

### Internal Helper

Add a small non-test internal helper package for embedded etcd startup:

- `internal/etcdembed/embed.go`

This avoids importing `internal/testetcd` from example code and gives the project a reusable embedded-etcd helper outside tests.

### Verification Strategy

Add one integration-style test:

- `examples_demo_test.go`

The test will run:

```bash
go run ./examples/full_demo
```

and verify the output contains the expected stage markers.

## Output Format

The demo prints one line per completed section:

- `demo: embedded etcd ready`
- `demo: kv ok`
- `demo: watch ok`
- `demo: lease ok`
- `demo: lock ok`
- `demo: election ok`
- `demo: registry ok`
- `demo: completed`

This keeps the program readable for humans and easy to assert in tests.

## Scope Boundaries

The demo is not a benchmark, not a tutorial framework, and not a production daemon.

It should:

- show the recommended public APIs
- keep timeouts explicit
- stop all streams and release all resources

It should not:

- add CLI flags
- add multiple demo binaries
- add custom config parsing
- duplicate the full README inside code comments
