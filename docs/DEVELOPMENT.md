# Development

## Requirements

Go 1.24 or newer. Nothing else: no dependencies, no network access, no code
generation. The tests start real servers on loopback and, for `test/e2e` and
`bench`, build and run `streamforged` as child processes, so `go` must be on the
PATH when they run. Linux and macOS work; the SIGKILL tests use Unix signals.

## Layout

See the component table in docs/ARCHITECTURE.md. Test files sit beside the code
they test; `test/e2e` holds the multi-process tests, `internal/proctest` the
harness, `bench/sfbench` the benchmark program, `tools/` the measurement scripts.

## Everyday commands

```
go build ./... && go vet ./... && gofmt -l .
go test -p 1 -count=1 ./...                    # everything, one package at a time
go test -short -p 1 ./...                      # skips the multi-process tests
go test -p 1 ./internal/cluster                # one package
go test -race -p 1 ./...                       # race detector (much slower)
SF_SIM_SEEDS=200 go test -p 1 ./internal/sim   # more simulation seeds
go test -run xxx -fuzz FuzzDecoders -fuzztime 30s ./internal/wire
tools/measure.sh                               # hygiene, counts, tests, coverage -> measurements/
go run ./bench/sfbench -out bench/results/my-run.json
```

Use `-p 1`: the tests are timing sensitive and several start servers, and two
packages running at once on a small machine produce spurious timeouts.

## Rules of the tree

- Standard library only. `tools/measure.sh` fails if `go.mod` gains a dependency.
- The broker core (`internal/cluster`, `internal/raft`) is single threaded and
  driven by a caller; do not add goroutines or locks there (ADR 0003). New durable
  state goes through `internal/vfs` so that the simulator can crash and corrupt it.
- Time and randomness in the core come from the configuration (`Now`, `Seed`), not
  from `time` or `math/rand` globals, so that simulations reproduce.
- A fix for a defect comes with a test that fails without it. Several tests say
  "Regression:" in their comment and name how the defect was found.
- No em dash characters in any file (a hygiene check in `tools/measure.sh`).
- Attribution and history: commits are made as the repository owner; do not rewrite
  history.

## Reproducing a simulation failure

A failing simulation test prints `seed N: invariant violations:` followed by the
checker report. A scenario is `sim.Scenario{Seed: N, ...}` run with `Run()` (see
`runAndCheck` in `internal/sim/sim_test.go`); put the failing seed in a scenario of
the same shape to reproduce it exactly. The same seed gives the same trace digest,
which `TestDeterminismSameSeedSameTrace` checks. `SF_SIM_SEEDS=N` sets how many seeds
each scenario test runs, and `-short` reduces it.

## Adding an API request

1. Add the key and codecs in `internal/wire/messages.go` with a round trip test and
   truncation cases in `wire_test.go`.
2. Add the handler in `internal/cluster` and the ACL check in `internal/node/conn.go`.
3. Add the client method and a test in `client/`.
4. Document it in docs/PROTOCOL.md and docs/API.md.
