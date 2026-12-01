# Benchmarks

Everything here was measured by `bench/sfbench` (source in the repository) and
the raw JSON results, including the environment and load averages, are in
`bench/results/`. Nothing in this document is an estimate or a projection; what
was not measured is listed at the end.

## How to reproduce

```
go run ./bench/sfbench -messages 300000 -out bench/results/my-run.json
```

The program builds `streamforged`, starts a three broker cluster of separate
processes with authentication on loopback (each with its own data directory
under the system temporary directory), runs the scenarios below in order against
it, and writes the report. `-quick` runs a smoke size. The scenarios:

| Scenario | What is measured |
|---|---|
| produce | N messages sent as fast as the producers allow into a 3 partition topic (replication factor 3, or 1 for the baseline), `acks=all`, default batching (5 ms linger, 256 KiB batches), unbounded send rate with a 32 MiB buffer per producer. Throughput is acknowledged messages over wall time. "Ack latency" is Send to acknowledgement and includes time spent queued in the producer buffer behind other messages, so it is large by construction when the send rate exceeds the service rate; it is not a service latency |
| consume | one standalone consumer per partition reads the preloaded 3 partition topic from offset 0 to the end |
| commit latency | one synchronous producer, one message in flight, `acks=all`: send, replicate to a majority with fsync, apply, acknowledge. This is the replication latency a producer sees |
| end to end | a producer sends a timestamped message every 5 ms; a consumer positioned at the end reports receive time minus send time (same machine, same clock) |
| failover | one synchronous producer writes continuously to a partition; its leader process is SIGKILLed; the gap in acknowledged writes is measured; the broker is then restarted |
| restart | all three brokers are SIGKILLed and restarted over their data; time until all report ready and until a consumer gets its first record |

## Hardware and conditions

A 2 vCPU virtual machine (Intel Xeon @ 2.30 GHz, 8 GB RAM, ext4 on a virtual disk,
Linux 6.18) that was shared with other build and test jobs at the same time. The
three brokers and the load generator all ran on those 2 CPUs. The load average
before each scenario is in the tables; it was between 3 and 5, that is the CPUs
were oversubscribed by other work during the whole run. Every acknowledgement
includes an fsync (ADR 0009). Treat the figures as the behaviour of this code on
a small, busy machine, not as a capability statement. They are single runs; no
repeat runs or confidence intervals were made.

## Results: 300,000 messages per throughput scenario (`run-2026-12-02-300k.json`)

### Producer throughput

| Scenario | Messages | Seconds | Messages/s | MB/s (payload) | Ack latency p50 / p99 ms (includes queueing) | Failed | Load avg before |
|---|---|---|---|---|---|---|---|
| produce rf3 acks=all 1KiB x1 | 300,000 | 9.95 | 30,136 | 30.9 | 888 / 1,931 | 0 | 3.09 4.19 3.39 |
| produce rf3 acks=all 1KiB x4 | 300,000 | 8.29 | 36,205 | 37.1 | 2,614 / 4,804 | 0 | 3.31 4.20 3.41 |
| produce rf3 acks=all 100B x4 | 300,000 | 1.27 | 236,506 | 23.7 | 439 / 929 | 0 | 3.78 4.27 3.44 |
| produce rf3 acks=all idem 1KiB x4 | 300,000 | 8.19 | 36,642 | 37.5 | 2,725 / 4,757 | 0 | 3.78 4.27 3.44 |
| produce rf1 acks=all 1KiB x4 | 300,000 | 3.65 | 82,160 | 84.1 | 1,308 / 1,787 | 0 | 4.59 4.43 3.50 |

### Consumer throughput

consume rf3 3 partitions: 1,200,000 messages in 3.46 s = 347,045 messages/s, 277.2 MB/s (key and value bytes), load 4.94 4.50 3.53

### Latency (one message in flight)

| Scenario | Samples | p50 ms | p90 ms | p99 ms | max ms | mean ms |
|---|---|---|---|---|---|---|
| commit latency rf3 acks=all 1KiB | 3000 | 1.94 | 2.23 | 3.21 | 16.0 | 2.01 |
| commit latency rf1 acks=all 1KiB | 3000 | 1.55 | 1.75 | 4.07 | 23.9 | 1.64 |
| end to end latency rf3 | 1500 | 2.07 | 2.47 | 5.03 | 23.1 | 2.23 |

### Recovery

- leader SIGKILL failover: first acknowledged write 631 ms after SIGKILL of the partition leader; largest gap between consecutive acknowledged writes 633 ms; the killed broker was ready again 844 ms after restart.
- restart all brokers after SIGKILL: all three brokers ready 1,049 ms after restart, first fetch served 1,993 ms after restart, over 3,320 MB of data directories (all brokers, Raft logs and segment logs).

#### Environment recorded in the JSON

| Item | Value |
|---|---|
| timestamp | 2026-12-01T23:39:35Z |
| git_commit | 64daa03 |
| go_version | go1.24.7 |
| goos | linux |
| goarch | amd64 |
| cpu_model | Intel(R) Xeon(R) Processor @ 2.30GHz |
| num_cpu | 2 |
| gomaxprocs | 2 |
| mem_total_mb | 8023 |
| kernel | Linux 6.18.44-fc-v1045 |
| data_dir_fs | ext4 |
| brokers | 3 |
| topology | 3 broker processes and the load generator on one host, loopback TCP, fsync before every acknowledgement |
| loadavg_at_start | 3.09 4.19 3.39 (at start); 4.22 4.37 3.52 (at end) |

## Results: 60,000 messages per throughput scenario (`run-2026-12-02.json`)

An earlier, shorter run of the same program on the same machine at a slightly
different load, kept because it shows the run to run spread.

### Producer throughput

| Scenario | Messages | Seconds | Messages/s | MB/s (payload) | Ack latency p50 / p99 ms (includes queueing) | Failed | Load avg before |
|---|---|---|---|---|---|---|---|
| produce rf3 acks=all 1KiB x1 | 60,000 | 1.63 | 36,912 | 37.8 | 624 / 1,035 | 0 | 3.34 4.42 3.41 |
| produce rf3 acks=all 1KiB x4 | 60,000 | 1.50 | 39,961 | 40.9 | 693 / 1,453 | 0 | 3.34 4.42 3.41 |
| produce rf3 acks=all 100B x4 | 60,000 | 0.22 | 270,196 | 27.0 | 107 / 177 | 0 | 3.55 4.44 3.43 |
| produce rf3 acks=all idem 1KiB x4 | 60,000 | 1.58 | 38,036 | 38.9 | 980 / 1,529 | 0 | 3.55 4.44 3.43 |
| produce rf1 acks=all 1KiB x4 | 60,000 | 0.64 | 94,153 | 96.4 | 282 / 562 | 0 | 3.55 4.44 3.43 |

### Consumer throughput

consume rf3 3 partitions: 240,000 messages in 0.71 s = 338,047 messages/s, 269.7 MB/s (key and value bytes), load 3.55 4.44 3.43

### Latency (one message in flight)

| Scenario | Samples | p50 ms | p90 ms | p99 ms | max ms | mean ms |
|---|---|---|---|---|---|---|
| commit latency rf3 acks=all 1KiB | 3000 | 2.09 | 2.47 | 5.57 | 43.3 | 2.24 |
| commit latency rf1 acks=all 1KiB | 3000 | 1.48 | 1.66 | 2.62 | 52.1 | 1.56 |
| end to end latency rf3 | 1500 | 2.22 | 2.62 | 5.61 | 12.5 | 2.35 |

### Recovery

- leader SIGKILL failover: first acknowledged write 312 ms after SIGKILL of the partition leader; largest gap between consecutive acknowledged writes 314 ms; the killed broker was ready again 530 ms after restart.
- restart all brokers after SIGKILL: all three brokers ready 686 ms after restart, first fetch served 710 ms after restart, over 812 MB of data directories (all brokers, Raft logs and segment logs).

## Reading the numbers

- Replication costs throughput: with replication factor 1 the 1 KiB, 4 producer
  scenario ran at about 82,000 messages/s against about 36,000 with replication
  factor 3 in the 300,000 message run. All replicas are on the same two CPUs, so
  this exaggerates what network replication across hosts would show for CPU and
  understates what it would show for network latency.
- Commit latency with one message in flight was about 2 ms at p50 and 3 to 4 ms at
  p99 for replication factor 3, against about 1.5 ms for replication factor 1.
  That includes two fsyncs on the critical path of a majority. It reflects this
  virtual disk's fsync time; on a disk with slower sync it will be larger.
- Four producers were not much faster than one for 1 KiB messages (36,205 against
  30,136 messages/s): the two CPUs were the limit, shared with the brokers and
  other jobs. The 100 byte scenario shows the per-message cost is small
  (236,506 messages/s) when messages are small and batched.
- The idempotent producer showed no measurable difference (36,642 against 36,205
  messages/s, within the run to run spread seen between the two runs).
- A leader SIGKILL was followed by acknowledged writes again after 311 ms in the
  60,000 message run and 631 ms in the 300,000 message run: a few hundred
  milliseconds is the election timeout (10 ticks of 20 ms in the harness, with a
  randomised extension) plus client retry back-off. Restarting a killed broker took
  between 0.4 and 0.9 s to ready, and a whole cluster 0.7 to 1.0 s after SIGKILL of
  all brokers, with the first fetch served 0.7 to 2 s after restart, over 0.8 to
  3.3 GB of data directories. Recovery time grows with data volume only
  weakly in these two points; no other volumes were measured.
- Consumption ran at about 347,000 messages/s (277 MB/s) with three consumers, one
  per partition, reading data written seconds earlier (probably still in the page cache; this was
  not checked). Consuming cold data was not measured.

## Not measured

Multi-host networks and their latency; more than three brokers; partition counts
other than 1 and 3; message sizes other than 100 bytes and 1 KiB; compression;
consumer groups under load; long runs (all runs here are seconds to tens of seconds);
memory use of the brokers; CPU profiles; the streams library's throughput; behaviour
with a nearly full disk; repeat runs for variance. Comparison with other systems
was not done and no claim about relative performance is made.
