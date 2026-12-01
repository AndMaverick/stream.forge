# ADR 0003: The broker core is a single-threaded state machine

Status: accepted.

## Context

Concurrency defects in replicated storage are the hardest to find and to
reproduce. The Go race detector finds data races, not ordering bugs.

## Decision

`cluster.Broker` is driven from one goroutine only: it receives `Tick`, peer
messages and client requests as function calls and returns work through callbacks.
`internal/node` owns that goroutine (the event loop). Network goroutines decode
frames, post closures to the loop and write the responses the loop produces. Background
maintenance goes through the `Async` hook.

## Consequences

- The same broker code runs under the deterministic simulator (`internal/sim`)
  and under real TCP, so a failure found in simulation is a failure of the real
  code.
- One broker uses one core for protocol work. Parallelism across cores comes from
  running more brokers, not from more threads in one broker. Storage writes, including fsync, are issued from the loop, so a slow disk slows the whole broker.
- `/healthz` asks the loop to run a no-op within one second, so it detects a
  stuck loop and not only a live process.
