# nomak

Kafka-compatible distributed commit log broker implemented in [Blood](https://github.com/anomalyco/blood), inspired by [Jocko](https://github.com/travisjeffery/jocko).

`nomak` applies Blood's linear resource ownership, explicit capability boundaries (`caps`), and built-in model checking (`pkg/verify`) to build a clean, standalone Kafka-compatible storage engine and broker with zero JVM and zero ZooKeeper.

## Prerequisites & Installing Blood

`nomak` targets **Blood `0.0.22`** and requires **Clang 16+** (macOS 15+ arm64, Linux x86-64-v3, or Linux arm64).

Install the Blood toolchain with the official installer:

```sh
curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/HEAD/tools/install/install.sh -o install.sh
# Inspect install.sh, then run:
sh install.sh
export PATH="$HOME/.blood/bin:$PATH"
blood --version
```

Check `blood guide` for a quick language and CLI reference, or `blood new my-app` to scaffold a standalone Blood package.

## Build, Test, and Run

From the repository root:

```sh
# Fetch and verify locked dependencies (e.g. pkg/verify for model-checking tests)
blood pkg fetch

# Type-check and ownership-check the workspace
blood check

# Run static lints across workspace members
blood lint pkg/storage pkg/protocol pkg/raft pkg/broker app

# Run all unit tests, loopback TCP & multi-node Raft cluster tests, verify.spec model/liveness/conformance checks, and property tests
blood test

# Run the CLI (runs the self-contained Milestone 1 commit log demo with no arguments)
blood run nomak.main

# Start a single-broker Kafka-compatible TCP server (default --shards 1; pass --shards N for thread-per-core multi-core)
blood run nomak.main -- serve --listen 127.0.0.1:9092 --data-dir /tmp/nomak-data
blood run nomak.main -- serve --listen 127.0.0.1:9092 --data-dir /tmp/nomak-data --shards 4

# Start a 3-broker Raft cluster locally (run each command in a separate terminal)
PEERS="1=127.0.0.1:19091@127.0.0.1:9091,2=127.0.0.1:19092@127.0.0.1:9092,3=127.0.0.1:19093@127.0.0.1:9093"
blood run nomak.main -- serve --broker-id 1 --listen 127.0.0.1:9091 --raft-listen 127.0.0.1:19091 --peers "$PEERS" --data-dir /tmp/nomak-n1
blood run nomak.main -- serve --broker-id 2 --listen 127.0.0.1:9092 --raft-listen 127.0.0.1:19092 --peers "$PEERS" --data-dir /tmp/nomak-n2
blood run nomak.main -- serve --broker-id 3 --listen 127.0.0.1:9093 --raft-listen 127.0.0.1:19093 --peers "$PEERS" --data-dir /tmp/nomak-n3

# Serve with custom advertised endpoint, broker ID, and auto-create disabled
blood run nomak.main -- serve \
  --listen 0.0.0.0:9092 \
  --advertised-host 127.0.0.1 \
  --advertised-port 9092 \
  --broker-id 1 \
  --cluster-id nomak-local \
  --data-dir /tmp/nomak-data \
  --no-auto-create-topics

# Run CLI commands against an on-disk commit log directory
blood run nomak.main -- append /tmp/nomak-demo "hello nomak"
blood run nomak.main -- info /tmp/nomak-demo
blood run nomak.main -- read /tmp/nomak-demo 0
blood run nomak.main -- range /tmp/nomak-demo 0 10
blood run nomak.main -- truncate /tmp/nomak-demo 0

# Build a native executable
blood build nomak.main -o ./nomak
./nomak help
./nomak serve --listen 127.0.0.1:9092 --data-dir /tmp/nomak-data

# Run official Apache Kafka 4.0.2 CLI end-to-end compatibility suite (Podman/Docker Compose)
python3 compat/kafka-cli/run.py

# Run franz-go end-to-end compatibility tests against a live nomak binary
(cd compat/franz-go && go test -v -count=1 ./...)

# Run the reproducible 3-way benchmark (Nomak vs Jocko vs Apache Kafka 4.0.2)
python3 bench/run.py --build-jobs 8

# Run host-side benchmark harness unit tests (no containers)
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s bench/tests -v
```

## Performance & Benchmarks

`nomak` includes a reproducible 3-way container benchmark harness (`bench/`) comparing **Nomak (Blood)**, **Jocko (Rust)**, and pinned **Apache Kafka 4.0.2 (Java)** using Apache Kafka 4.0.2's official `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`. These numbers measure a controlled single-node harness, not production cluster performance — read the caveats below and in **[docs/benchmarks.md](docs/benchmarks.md)** before quoting any figure.

**Test setup (`2026-12-31`, Round 3):** AMD Ryzen 9 7950X (16 cores / 32 threads, 61 GiB RAM), Omarchy Linux `7.3.11-2-omarchy` `x86_64`, Podman / Docker Compose; release builds for Nomak (`blood 0.0.22`, `--release --opt 3 --lto full`, branch `perf/round-3` based on `3afb8ae`) and Jocko (`jocko 0.3.0`, commit `9187d7e`) vs pinned `apache/kafka:4.0.2`; single-node `RF=1`, 3 partitions, `batch.size=16384`, no compression, `0 ms` initial rebalance delay; one broker at a time on a private network with **4 CPUs**, `tmpfs` storage, and equal memory per suite (**4 GiB** standard 200k, **12 GiB** steady-state).

### Standard 200,000-Record Results (Median of 3, 20k Warmup)

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 634,921 | 60.55 | 1.02 | 0 | 7 | 15 |
| 100 B | 1 | Jocko (Rust) | 611,621 | 58.33 | 0.46 | 0 | 1 | 10 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 526,316 | 50.19 | 13.80 | 10 | 30 | 31 |
| 100 B | all | Nomak (Blood) | 490,196 | 46.75 | 0.51 | 0 | 3 | 6 |
| 100 B | all | Jocko (Rust) | 493,827 | 47.10 | 0.34 | 0 | 1 | 3 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 465,116 | 44.36 | 0.90 | 1 | 2 | 8 |
| 1024 B | 1 | Nomak (Blood) | 300,752 | 293.70 | 2.28 | 0 | 13 | 19 |
| 1024 B | 1 | Jocko (Rust) | 305,344 | 298.19 | 2.15 | 0 | 13 | 16 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 195,886 | 191.30 | 94.83 | 109 | 133 | 134 |
| 1024 B | all | Nomak (Blood) | 281,690 | 275.09 | 0.32 | 0 | 1 | 3 |
| 1024 B | all | Jocko (Rust) | 274,348 | 267.92 | 0.22 | 0 | 1 | 2 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 172,861 | 168.81 | 91.70 | 63 | 195 | 201 |

#### Consume (200,000 Records)

Each consume cell reads 200,000 records from the topic populated by the corresponding `(Record size, acks)` produce cell. `Records/s` and `MB/s` are end-to-end (including group join and rebalance in `Rebal ms`), while `Fetch Rec/s` and `Fetch MB/s` measure steady-state fetch throughput excluding rebalance. `kafka-consumer-perf-test.sh` reports throughput and rebalance/fetch timing only (no latency percentiles).

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 744,368 | 70.99 | 1,854,028 | 176.81 | 161 |
| 100 B | 1 | Jocko (Rust) | 665,023 | 63.42 | 1,482,756 | 141.41 | 166 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 648,777 | 61.87 | 1,373,096 | 130.95 | 163 |
| 100 B | all | Nomak (Blood) | 671,564 | 64.05 | 1,419,333 | 135.36 | 157 |
| 100 B | all | Jocko (Rust) | 673,640 | 64.24 | 1,449,790 | 138.26 | 159 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 635,483 | 60.60 | 1,352,547 | 128.99 | 167 |
| 1024 B | 1 | Nomak (Blood) | 542,317 | 529.61 | 943,939 | 921.82 | 157 |
| 1024 B | 1 | Jocko (Rust) | 542,477 | 529.76 | 944,217 | 922.09 | 157 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 481,959 | 470.66 | 815,020 | 795.92 | 170 |
| 1024 B | all | Nomak (Blood) | 548,677 | 535.82 | 967,473 | 944.80 | 158 |
| 1024 B | all | Jocko (Rust) | 532,343 | 519.87 | 918,170 | 896.65 | 158 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 484,287 | 472.94 | 801,980 | 783.18 | 164 |

### Steady-State Results (`--steady-state`, 100 B: 6M Records, 1024 B: 2M Records, Median of 3, 200k Warmup)

Longer runs amortize the ~0.24 s cold-JVM overhead inside `kafka-producer-perf-test.sh`'s timer identically across all three brokers (`BENCH_MEM=12g python3 bench/run.py --steady-state --skip-build`):

#### Produce (Steady-State)

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 2,587,322 | 246.75 | 0.12 | 0 | 1 | 1 |
| 100 B | 1 | Jocko (Rust) | 2,541,296 | 242.36 | 0.10 | 0 | 1 | 1 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 1,971,738 | 188.04 | 13.04 | 0 | 69 | 102 |
| 100 B | all | Nomak (Blood) | 2,399,040 | 228.79 | 0.08 | 0 | 1 | 1 |
| 100 B | all | Jocko (Rust) | 2,382,844 | 227.25 | 0.10 | 0 | 1 | 1 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 1,828,711 | 174.40 | 19.78 | 1 | 76 | 109 |
| 1024 B | 1 | Nomak (Blood) | 478,927 | 467.70 | 0.27 | 0 | 1 | 12 |
| 1024 B | 1 | Jocko (Rust) | 476,077 | 464.92 | 0.39 | 0 | 1 | 13 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 338,926 | 330.98 | 38.62 | 35 | 106 | 129 |
| 1024 B | all | Nomak (Blood) | 444,346 | 433.93 | 0.37 | 0 | 1 | 14 |
| 1024 B | all | Jocko (Rust) | 466,636 | 455.70 | 0.41 | 0 | 1 | 14 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 227,635 | 222.30 | 94.78 | 71 | 219 | 255 |

#### Consume (Steady-State)

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 7,472,411 | 712.62 | 9,331,798 | 889.95 | 160 |
| 100 B | 1 | Jocko (Rust) | 7,500,276 | 715.28 | 9,245,333 | 881.70 | 151 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 7,109,360 | 678.00 | 8,734,061 | 832.95 | 157 |
| 100 B | all | Nomak (Blood) | 7,604,703 | 725.24 | 9,389,845 | 895.49 | 150 |
| 100 B | all | Jocko (Rust) | 7,566,653 | 721.61 | 9,302,878 | 887.19 | 148 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 6,952,562 | 663.05 | 8,486,649 | 809.35 | 156 |
| 1024 B | 1 | Nomak (Blood) | 1,912,465 | 1867.64 | 2,245,160 | 2192.54 | 155 |
| 1024 B | 1 | Jocko (Rust) | 1,917,806 | 1872.86 | 2,239,946 | 2187.45 | 150 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 1,666,991 | 1627.92 | 1,929,015 | 1883.80 | 163 |
| 1024 B | all | Nomak (Blood) | 1,945,877 | 1900.27 | 2,275,725 | 2222.39 | 149 |
| 1024 B | all | Jocko (Rust) | 1,915,853 | 1870.95 | 2,247,361 | 2194.69 | 154 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 1,688,051 | 1648.49 | 1,942,079 | 1896.56 | 155 |

### Nomak Round 3 Highlights (`3afb8ae` -> `perf/round-3`)

- **Broker CPU & syscall efficiency (steady-state probe):** Hardware SSE4.2 3-way CRC-32C (with runtime detection & pure-Blood fallback), zero-allocation single-topic `Produce` fast path, `@inline` wire/error helpers, short-read `recv_upto` early exit, coalesced `acks=all` `fdatasync`/`send`, and `EXTRA_WAKE_TOKEN`-gated `signalfd` reads cut broker CPU ticks by **12.3%–22.8%**, reduced `syscr` by **66% (3.0× fewer)** on produce and **33%** on consume, and dropped CRC-32C's CPU profile share on 1024 B `acks=1` from **27.0% to 5.2%**.
- **Bottleneck note:** At steady state, the single-threaded Java load generator's main thread runs at ~99% CPU while Nomak uses <35% of one core, so single-producer wall-clock throughput tracks client/host speed (`+0.5%` to `+4.8%` on standard 200k produce; **2.59M rec/s** 100 B `acks=1` and **9.39M fetch rec/s** / **2.22 GB/s** steady-state consume, ahead of Kafka across every cell).

### Multi-client scaling (2026-12-31, 4-Way with Multi-Core Nomak)

`bench/run_multi.py` runs N = 1, 2, 4, 8 copies of the stock
`kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh` at once against a
16-partition topic. The broker is pinned with `taskset` to one CCD of the
Ryzen 9 7950X and all load generators to the other, identically for **Nomak
4-shard** (`--shards 4`), **Nomak 1-shard** (`--shards 1`, default), **Jocko**,
and **Apache Kafka 4.0.2**. Each producer sends the steady-state count
(6,000,000 records at 100 B, 2,000,000 at 1024 B); consume uses N consumers in
separate consumer groups, each reading the whole topic. Figures are medians of
3 repeats; rec/s is the sum of the per-process rates. See
[docs/design/multicore.md](docs/design/multicore.md) for the thread-per-core
shard architecture.

| Produce rec/s | N=1 | N=2 | N=4 | N=8 |
|---|---:|---:|---:|---:|
| 100 B acks=1, Nomak (4 shards) | 2,532,714 | 4,476,890 | 6,718,475 | 7,450,602 |
| 100 B acks=1, Nomak (1 shard) | 2,514,669 | 4,461,814 | 6,800,482 | 7,596,521 |
| 100 B acks=1, Jocko | 2,514,669 | 4,499,514 | 6,615,258 | 7,357,780 |
| 100 B acks=1, Kafka | 2,261,591 | 3,413,803 | 5,118,262 | 3,243,971 |
| 1024 B acks=1, Nomak (4 shards) | 465,766 | 854,706 | 1,349,153 | 1,672,240 |
| 1024 B acks=1, Nomak (1 shard) | 469,153 | 858,928 | 1,361,330 | 1,542,017 |
| 1024 B acks=1, Jocko | 466,418 | 862,908 | 1,376,050 | 1,670,023 |
| 1024 B acks=1, Kafka | 317,410 | 314,676 | 365,346 | 402,194 |

| Consume rec/s (sum) | N=1 | N=2 | N=4 | N=8 |
|---|---:|---:|---:|---:|
| 100 B acks=1, Nomak (4 shards) | 6,952,491 | 11,455,913 | 14,276,152 | 14,583,480 |
| 100 B acks=1, Nomak (1 shard) | 6,637,168 | 11,484,305 | 14,036,537 | 14,633,521 |
| 100 B acks=1, Jocko | 6,841,505 | 11,533,687 | 14,369,834 | 14,305,556 |
| 100 B acks=1, Kafka | 6,696,429 | 11,566,719 | 14,273,492 | 14,573,900 |
| 1024 B acks=1, Nomak (4 shards) | 1,677,852 | 2,722,400 | 3,542,681 | 3,610,740 |
| 1024 B acks=1, Nomak (1 shard) | 1,629,992 | 2,714,650 | 3,555,508 | 3,574,765 |
| 1024 B acks=1, Jocko | 1,644,737 | 2,723,529 | 3,501,221 | 3,628,389 |
| 1024 B acks=1, Kafka | 1,596,169 | 2,723,921 | 3,500,842 | 3,628,836 |

At `N=8, 1024 B`, multi-core Nomak (`--shards 4`, `146%` broker CPU) improves
produce throughput by **+8.4% at `acks=1`** (`1,672,240` vs `1,542,017` rec/s,
edging out Jocko at `1,670,023` and **4.16×** Kafka at `402,194`) and **+6.7%
at `acks=all`** (`1,570,943` vs `1,471,666` rec/s) without regressing default
single-shard mode (`--shards 1`) or consume throughput (zero-copy cross-shard
`sendfile` keeps `1024 B, N=8` consume at **3,610,740 rec/s** and `22%` broker
CPU). Full tables including `acks=all`, `N=16`, wall-clock throughput, CPU per
cell, and two-machine split benchmarking (`--broker-only` / `--client-only`)
are in **[docs/benchmarks.md](docs/benchmarks.md#multi-client-scaling-benchmark-2026-12-31)**.

### Key Caveats

- **Single-node, `RF=1`:** Measures a single broker's hot path rather than Raft/KRaft replication, failover, or multi-broker scaling; with one replica, `acks=all` only waits for the leader.
- **`tmpfs` storage & `fdatasync`:** Removes physical disk I/O; on `acks=1` all three write to the OS page cache without per-batch sync, while on `acks=all` Nomak still issues `fdatasync` (`SyncMode.Ordered`) syscalls on modified partition `.log` files before responding (no-op for physical disk on `tmpfs`, unlike real disks where `acks=all` durability cost would dominate).
- **No consume latency percentiles:** `kafka-consumer-perf-test.sh` reports throughput and rebalance/fetch durations only (no p50/p95/p99 latency).
- **Zero-copy `sendfile` fetch path:** Partitions store contiguous CRC-32C-validated RecordBatch v2 segments on disk, allowing `Server` to stream `Fetch` payloads directly from segment descriptors via kernel `std.sys.Net.sendfile` while keeping full write/recovery CRC-32C validation and torn-tail truncation.
- **Rebalance overhead & bridge network:** On 200k-record runs, one-time group rebalance (~162–183 ms warm) is comparable to fetch time (~150–275 ms), and `loadgen` runs on the same host bridge network.

See **[docs/benchmarks.md](docs/benchmarks.md)** for full methodology, before/after table, repeat ranges, versions, and caveats.

## Workspace Layout

```text
├── workspace.blood                 Blood workspace manifest (toolchain 0.0.22)
├── package.lock                    Pinned dependency lockfile (pkg/verify)
├── bench/
│   ├── compose.yml                 Isolated 3-way container stack (Nomak, Jocko, Apache Kafka 4.0.2, loadgen)
│   ├── compose.split.yml           Two-machine split benchmark overlay (published broker ports + host-network loadgen)
│   ├── jocko.toml                  Jocko benchmark override (0 ms initial rebalance delay)
│   ├── run.py                      Reproducible 3-way produce/consume benchmark runner
│   ├── run_multi.py                Multi-client 4-way & split two-machine scaling benchmark runner
│   └── tests/                      Host-side unit tests for perf parsers, validation, split mode, and config parity
├── docs/
│   ├── benchmarks.md               3-way/4-way benchmark methodology, measured results, and caveats
│   └── design/
│       ├── multicore.md            Thread-per-core multi-shard broker design document
│       └── multiraft.md            Per-partition Raft replication (multi-Raft) design document
├── compat/
│   ├── kafka-cli/
│   │   ├── docker-compose.yml      Live nomak broker + pinned Apache Kafka 4.0.2 CLI tools compose stack
│   │   ├── run.py                  12-case official Kafka 4.0.2 CLI & verifiable-client e2e harness
│   │   └── README.md               Suite usage, coverage table, and documented inapplicable cases
│   └── franz-go/
│       ├── go.mod                  Go module pinning franz-go (kgo + kadm + kmsg)
│       └── e2e_test.go             Live nomak binary e2e tests (admin, compression, groups, restart durability)
├── app/
│   ├── package.blood               CLI & broker binary package (entry: nomak.main)
│   └── src/
│       ├── main.blood              CLI entrypoint (demo, serve, info, append, read, range, truncate)
│       └── main_tests.blood        CLI and serve option/signal unit tests
└── pkg/
    ├── broker/
    │   ├── package.blood           Single-broker & Raft-clustered TCP server & topic manager (caps: [.Clock, .Fs, .Net])
    │   └── src/
    │       ├── error.blood         Typed broker errors (InvalidConfig, Storage, Protocol, Raft, CorruptMetadata, Io)
    │       ├── config.blood        Broker, server, and Raft cluster configuration (listen/advertised/raft addr, peers)
    │       ├── metadata_store.blood Persistent JSON topic/config/group/offset/producer metadata & BLAKE3 UUIDv8
    │       ├── partition.blood     Linear Partition wrapping CommitLog with RecordBatch v2 offset index & recovery
    │       ├── group_coordinator.blood Pure classic GroupCoordinator state machine, KIP-394/345, offsets, expiry
    │       ├── cluster_cmd.blood   Binary ClusterCommand codec (NoOp, CreateTopic, ProduceBatch) for Raft replication
    │       ├── broker.blood        Linear Broker state machine, 23-API Kafka dispatch, and idempotent Raft apply
    │       ├── server.blood        Single-broker non-blocking std.sys.Poll TCP reactor & ServerHandle shutdown
    │       ├── sharded_server.blood Thread-per-core multi-shard TCP reactor, cross-shard scatter-gather, and Shared<Fd> sendfile
    │       ├── sharded_tests.blood Multi-shard FIFO ordering, pipelining, concurrent client, DDL sync, and shutdown tests
    │       ├── cluster_server.blood Multi-broker Raft + Kafka non-blocking TCP reactor & ClusterServerHandle telemetry
    │       ├── broker_tests.blood  Unit tests for core APIs, KIP-511 fallback, error codes, and restart persistence
    │       ├── m5_tests.blood      Unit & loopback TCP e2e tests for consumer groups, offsets, InitProducerId, compression, admin
    │       ├── server_tests.blood  Single-broker loopback TCP integration tests (e2e, pipelining, malformed peers, restart)
    │       ├── cluster_tests.blood Multi-node loopback Raft cluster tests (election, replication, failover, rejoin catch-up)
    │       ├── broker_spec_tests.blood pkg/verify Spec.explore, verify.breaks, Spec.conform, and property tests
    │       └── group_spec_tests.blood pkg/verify Spec.explore, verify.breaks, Spec.conform, and property tests for GroupCoordinator
    ├── raft/
    │   ├── package.blood           Raft consensus engine, CommitLog-backed WAL store, and peer RPC codec (caps: [.Fs])
    │   └── src/
    │       ├── error.blood         Typed Raft errors (InvalidConfig, Storage, CorruptState, Wire, NotLeader, Io)
    │       ├── config.blood        Raft cluster membership (PeerInfo), quorum math, and election/heartbeat tick config
    │       ├── types.blood         Role, HardState, LogEntry, RequestVote/AppendEntries RPCs, Message, and Ready batch
    │       ├── node.blood          Pure deterministic Raft state machine (leader election, heartbeats, fast backtracking, commit safety)
    │       ├── store.blood         Linear Raft Store persisting hard_state.json and 1-based WAL entries in pkg/storage CommitLog
    │       ├── rpc.blood           Fail-closed length-prefixed binary peer RPC codec with CRC-32C integrity checks
    │       ├── rpc_tests.blood     Raft peer RPC round-trip, framing, oversized, and CRC-32C tamper unit tests
    │       ├── store_tests.blood   Hard-state persistence, log conflict truncation, and MemFs/disk recovery unit tests
    │       ├── raft_tests.blood    Single-node, 3-node failover/rejoin, Figure 8 commit safety, and stale-RPC unit tests
    │       └── raft_spec_tests.blood pkg/verify Spec.explore, verify.breaks, Spec.conform, Spec.liveness, and property tests
    ├── protocol/
    │   ├── package.blood           Pure Kafka wire protocol codec package (caps: [])
    │   └── src/
    │       ├── error.blood         Typed protocol errors (UnexpectedEof, FrameTooLarge, CrcMismatch, ...)
    │       ├── wire.blood          Big-endian primitives, varint/varlong, compact strings/arrays, UUID, TAG_BUFFER
    │       ├── frame.blood         Size-prefixed TCP frame codec (`[size: i32 BE][payload]`) with fail-closed cap
    │       ├── types.blood         ApiKey (24 APIs), ErrorCode, RequestHeader (v0–v2), ResponseHeader (v0–v1)
    │       ├── record_batch.blood  Kafka RecordBatch v2 + Record v2 framing, CRC-32C, and zero-decompression passthrough
    │       ├── api_versions.blood  ApiVersions (key 18, v0–v3 flexible + KIP-511 v0 fallback)
    │       ├── metadata.blood      Metadata (key 3, v0–v12 flexible + topic UUIDs)
    │       ├── produce.blood       Produce (key 0, v0–v9 flexible)
    │       ├── fetch.blood         Fetch (key 1, v4–v13 flexible + topic UUIDs)
    │       ├── list_offsets.blood  ListOffsets (key 2, v1–v7 flexible)
    │       ├── create_topics.blood CreateTopics (key 19, v2–v7 flexible + topic UUIDs)
    │       ├── delete_topics.blood DeleteTopics (key 20, v1–v6 flexible + topic UUIDs)
    │       ├── create_partitions.blood CreatePartitions (key 37, v0–v3 flexible)
    │       ├── configs.blood       DescribeConfigs (32, v0–v4), AlterConfigs (33, v0–v2), IncrementalAlterConfigs (44, v0–v1)
    │       ├── init_producer_id.blood InitProducerId (key 22, v0–v4 flexible)
    │       ├── describe_cluster.blood DescribeCluster (key 60, v0–v1 flexible)
    │       ├── find_coordinator.blood FindCoordinator (key 10, v0–v4 flexible)
    │       ├── join_group.blood    JoinGroup (key 11, v0–v9 flexible)
    │       ├── sync_group.blood    SyncGroup (key 14, v0–v5 flexible)
    │       ├── heartbeat.blood     Heartbeat (key 12, v0–v4 flexible)
    │       ├── leave_group.blood   LeaveGroup (key 13, v0–v5 flexible)
    │       ├── offset_commit.blood OffsetCommit (key 8, v2–v9 flexible)
    │       ├── offset_fetch.blood  OffsetFetch (key 9, v1–v9 flexible)
    │       ├── offset_delete.blood OffsetDelete (key 47, v0)
    │       ├── group_admin.blood   DescribeGroups (15, v0–v5), ListGroups (16, v0–v5), DeleteGroups (42, v0–v2)
    │       ├── dispatch.blood      Top-level 24-API request decode / response encode dispatch helpers
    │       ├── wire_tests.blood    Primitive, varint/zigzag, compact, nullable, and tagged-field unit tests
    │       ├── frame_tests.blood   Framing, partial chunk, oversized, and negative-length unit tests
    │       ├── record_batch_tests.blood RecordBatch v2 golden vector, compression passthrough, CRC-32C tamper & offset-patch tests
    │       ├── protocol_tests.blood Golden Kafka wire vectors and core API request/response round-trip tests
    │       ├── m5_protocol_tests.blood Golden vectors and full version round-trip tests for all 17 M5 APIs
    │       └── protocol_spec_tests.blood pkg/verify Spec.explore, Spec.conform, and codec property tests
    └── storage/
        ├── package.blood           Commit log library package (caps: [.Fs])
        └── src/
            ├── error.blood         Typed storage errors (OffsetOutOfRange, CorruptRecord, ...)
            ├── config.blood        LogConfig (segment size, sparse index interval, record cap, sync)
            ├── record.blood        Big-endian framed record codec with CRC-32C integrity checks
            ├── index.blood         Sparse `.index` file (8-byte BE entries, binary-search lookup)
            ├── segment.blood       Append-only `.log` + `.index` segment, recovery, and truncation
            ├── log.blood           Multi-segment CommitLog with size-based rolling and range reads
            ├── record_tests.blood  Record framing & CRC-32C corruption unit tests
            ├── index_tests.blood   Sparse offset index & torn-index recovery unit tests
            ├── segment_tests.blood Segment rolling, index rebuild, torn-tail & bitrot unit tests
            ├── log_tests.blood     CommitLog MemFs + real-disk TempDir integration tests
            └── log_spec_tests.blood pkg/verify Model, Spec.explore, Spec.conform, and property tests
```

## Milestone 1: Segmented Commit Log Architecture

- **Linear file-descriptor ownership:** `OffsetIndex`, `Segment`, and `CommitLog` are `linear struct` types wrapping `std.os.Fd`, so open handles must be deterministically closed on every path.
- **Record framing with CRC-32C:** Each on-disk record is framed in big-endian byte order as `[offset: u64][payload_len: u32][crc32c: u32][payload: [u8; N]]`, where `crc32c` (`std.hash.crc32c`) covers `[offset][payload_len][payload]` to catch single-bit corruption anywhere in the header or body.
- **Segmented storage & size-based rolling:** Segments are named with 20-digit zero-padded base offsets (`00000000000000000000.log` and `00000000000000000000.index`). When an append would push a non-empty active segment past `segment_max_bytes`, the active segment is synced and a new segment is opened at `next_offset`.
- **Sparse offset index:** Every `index_interval_bytes`, an 8-byte `[relative_offset: u32 BE][file_position: u32 BE]` entry is written to `.index`. Lookups binary-search the sparse index for the floor byte position and scan forward from there.
- **Crash recovery & torn tails:** Reopening a segment scans `.log`, rebuilds `.index` from scratch (recovering from missing or torn index files), truncates any partial header, partial payload, or corrupt trailing record on the active segment, and fails closed if a rolled segment has an offset continuity gap.
- **Truncation:** `CommitLog.truncate_to(target_offset)` drops and removes trailing rolled segment files past `target_offset` and truncates the active `.log` and `.index` files in place.
- **Model checking (`pkg/verify`):** `log_spec_tests.blood` exhaustively explores the commit-log state machine with `verify.spec` + `Spec.explore` (plus a `verify.breaks` mutation gate), proves the real `CommitLog` conforms to every reachable transition with `Spec.conform`, and runs randomized `verify.property` trials against a reference oracle.

## Milestone 2: Kafka Binary Wire Protocol Codec (`pkg/protocol`)

- **Pure, zero-capability codec (`caps: []`):** `nomak.protocol` requires no filesystem, network, or environment capabilities. Decoding operates zero-copy through a lightweight `Cursor` over borrowed `[u8]` slices, validating bounds before any allocation so malformed length prefixes fail closed without OOM.
- **Wire primitives & KIP-482 flexible versions:** Big-endian fixed-width integers (`i8`, `i16`, `i32`, `i64`, `u16`, `u32`, `u64`, `bool`), unsigned LEB128 `uvarint`/`uvarlong` with strict 5-/10-byte overflow checks, signed zig-zag `varint`/`varlong`, standard and compact strings/nullable strings/bytes/nullable bytes/arrays/nullable arrays, 16-byte UUIDs, and strictly-ordered `TAG_BUFFER` tagged fields (preserving or safely skipping unknown tags).
- **Fail-closed TCP framing:** Size-prefixed `[size: i32 BE][payload]` codec (`inspect_frame`, `decode_frame`, `encode_frame`) with configurable `max_frame_size` (default 100 MiB) that rejects negative or oversized lengths immediately on the 4-byte length prefix.
- **Headers & core Kafka APIs:** `RequestHeader` (v0, v1, v2 flexible keeping non-compact `client_id` per KIP-482), `ResponseHeader` (v0, v1 flexible), `ApiKey`, `ErrorCode`, and full request/response codecs for `ApiVersions` (v0–v3 with v0 response header and KIP-511 v0 fallback on `UNSUPPORTED_VERSION`), `Metadata` (v0–v12), `Produce` (v0–v9), `Fetch` (v4–v13), `ListOffsets` (v1–v7), and `CreateTopics` (v2–v7), plus top-level dispatch helpers (`decode_request_frame`, `encode_response_frame`).
- **RecordBatch v2 framing:** Encodes and decodes Kafka RecordBatch v2 and Record v2 entries with Castagnoli CRC-32C (`std.hash.crc32c`) verification over bytes `[21..end]`, plus in-place `base_offset`/`partition_leader_epoch` patching without invalidating the CRC.
- **Verification (`pkg/verify`):** `protocol_spec_tests.blood` proves fail-closed streaming frame-decoder invariants with `verify.spec` (`Spec.explore`, `verify.breaks`, and `Spec.conform`) alongside randomized `verify.property` tests for varints, arbitrary frame chunking, RecordBatch v2 CRC-32C tamper detection, and request/response round-trips across all 6 APIs.

## Milestone 3: Single-Broker TCP Server (`pkg/broker`)

- **Minimal explicit capabilities (`caps: [.Fs, .Net]`):** `nomak.broker` owns only filesystem and network capabilities; signal handling (`SIGINT`/`SIGTERM`) and CLI flag parsing live in `app/src/main.blood`.
- **Persistent topic & partition management:** Each topic receives a deterministic, non-zero RFC 9562 UUIDv8 derived via BLAKE3 (`std.hash.blake3_derive_key`) and strict Kafka topic-name validation (`[a-zA-Z0-9._-]`) preventing path traversal. Topic metadata is persisted atomically to `<data_dir>/metadata.json` (`std.json` + durable `std.sys.Fs.write`), while each partition owns a linear `nomak.storage.CommitLog` under `<data_dir>/topics/<topic>/<partition>/`.
- **RecordBatch v2 storage & offset assignment:** `Partition` validates incoming RecordBatch v2 headers and CRC-32C checksums atomically before patching `base_offset` and `partition_leader_epoch` in place and persisting batches into `CommitLog`. On reopen, `Partition.open` scans the log to rebuild its in-memory batch-to-offset index and verify CRC integrity and offset continuity.
- **Full 6-API Kafka dispatch:**
  - `ApiVersions` (v0–v3) plus automatic KIP-511 v0 `UNSUPPORTED_VERSION` fallback for newer client probes (e.g. v4+).
  - `Metadata` (v0–v12) with broker/controller advertisement, optional auto-topic-creation (`auto_create_topics` + `allow_auto_topic_creation`), and v10–v12 topic UUID lookup.
  - `CreateTopics` (v2–v7) with default `-1` sentinels, `validate_only`, manual replica assignment validation, and per-topic error reporting.
  - `Produce` (v0–v9) honoring `acks` (`0` fire-and-forget no-reply, `1` leader append, `-1` fsynced durability) and returning Kafka protocol errors for invalid acks, missing topics/partitions, or corrupt/oversized batches.
  - `Fetch` (v4–v13) resolving topics by name (v4–v12) or UUID (v13), returning RecordBatch v2 slices with `high_watermark`, `last_stable_offset`, and `log_start_offset`, and respecting `max_bytes` / KIP-74 single-batch progress.
  - `ListOffsets` (v1–v7) supporting earliest (`-2`), latest (`-1`), max timestamp (`-3`), and timestamp-based lookup.
- **Non-blocking `std.sys.Poll` TCP reactor:** `Server` manages concurrent TCP clients on a single poll loop with linear ownership of the listener, every client `Fd`, and `Broker`. Handles fragmented TCP reads, pipelined requests, write backpressure, graceful `ServerHandle.shutdown()` / `SIGINT` / `SIGTERM`, and cleanly drops peers on EOF or negative/oversized/malformed frames without crashing the broker.
- **Verification & Kafka client interop:** Verified with unit tests, real loopback TCP integration tests (e2e 6-API flow, pipelining, concurrent clients, malformed peer isolation, real-disk restart), `pkg/verify` (`Spec.explore`, `verify.breaks`, `Spec.conform`, `verify.property`), and end-to-end smoke testing with `franz-go` (`kgo` + `kadm`) across broker restarts.

## Milestone 4 & Multi-Raft: Per-Partition Raft Replication (`pkg/raft` + `ClusterServer`)

- **Separate Metadata Controller (Group 0) + Per-Partition Raft Groups (`group_id >= 1`):**
  - Group 0 (`METADATA_GROUP_ID = 0`) replicates topic definitions, partition assignments, configs, producer ID allocations, and classic `GroupCoordinator` state/offsets. `--controller-peers` selects which brokers from `--peers` vote in Group 0 (non-voting brokers follow Group 0 as learners while still leading data partitions).
  - Each partition runs its own independent Raft group (`PartitionRaftGroup`), with rack-aware preferred-leader placement spread evenly across all brokers so read/write throughput scales horizontally across brokers.
- **Unified Partition Log (Redpanda-style, zero double write):**
  - Produced `RecordBatch v2` payloads are written **once** directly into `<data_dir>/topics/<topic>/<partition>/<base>.log` + `.index`, paired with a lightweight `raft.idx` index sidecar mapping Raft indices to `.log` extents and a per-shard batched `shards/<s_id>/hard_state.log` (`1 fdatasync` per shard turn).
  - `acks=1` replies after the leader's local write (with leader-lease guard) and replicates asynchronously; `acks=-1` (`all`) waits for Raft majority plus `min.insync.replicas` (returning `NOT_ENOUGH_REPLICAS` when degraded). Consumers (`Fetch` / `ListOffsets`) never observe records past `high_watermark` (committed Raft index).
  - Supports Kafka `DeleteRecords` (API key 21, v0–v2, 25 total advertised APIs) and leader-driven deterministic retention (`retention.ms` / `retention.bytes`), compacting the Raft prefix and catching up lagging followers via compact 48-byte metadata-only `InstallSnapshot` frames.
- **Multi-Raft engine & transport optimizations (`pkg/raft`):**
  - PreVote (Ongaro §9.6), `TimeoutNow` preferred-leader transfer & periodic rebalancing (`--leader-rebalance-interval-ms`), non-voting learners / single-step `ConfChange`, quiescence (`--raft-quiesce-ticks`) with peer-disconnect wakeup, and v2 multiplexed peer RPC framing (`CoalescedHeartbeatReq`/`Resp`, `RaftMessageBatch`, `LeaderStatusBatch`, `TransferLeaderDirective`).
- **Thread-per-core sharded Multi-Raft (`--shards N`):**
  - Partition `(topic_slot, partition_index)` is owned by shard `(topic_slot + partition_index) % N` (`pkg/broker/src/sharded_cluster.blood`). Shard 0 owns Group 0, TCP listeners, and shard-0 partitions; Worker Shards `1..N-1` each own their own `Poller`, `HardStateLog`, `PartitionRaftGroup`s, and outbound peer Raft connections. Changing `--shards` across restarts automatically re-buckets `HardStateLog` state.
- **Offline migration (`nomak migrate-multiraft`):**
  - Legacy v1 single-log data directories fail closed on Multi-Raft startup; `nomak migrate-multiraft --data-dir <dir> --broker-id <id> --peers <list> [--shards <n>]` converts v1 dirs in place with zero segment copying, preserving topic UUIDs, records, and consumer offsets, and archives `<data_dir>/raft/` to `raft.v1.bak/`.
- **Formal verification & multi-node loopback tests:**
  - `pkg/raft/src/raft_spec_tests.blood`, `pkg/raft/src/multiraft_spec_tests.blood`, and `pkg/broker/src/multiraft_broker_spec_tests.blood` prove Raft safety, snapshot floor invariants, quiescence wakeup liveness, `Fetch <= HW`, `acks=all` durability, `min.insync.replicas`, and retention `LSO <= HW` with `verify.spec` + `verify.breaks` mutation gates.
  - `pkg/broker/src/cluster_tests.blood` and `compat/franz-go` exercise live 3-broker Multi-Raft clusters (including `--shards 2`, `--controller-peers`, leader failover, sibling partition isolation, `min.insync.replicas`, preferred-leader rebalancing, `DeleteRecords` + `InstallSnapshot`, and offline `migrate-multiraft`).

## Milestone 5: Kafka Parity — Consumer Groups, Offsets, Admin, Idempotent Producer, & Compression Passthrough

- **RecordBatch v2 zero-decompression passthrough (`pkg/protocol` + `pkg/broker`):**
  - Accepts compressed RecordBatch v2 frames (`gzip`, `snappy`, `lz4`, `zstd`) with strict magic, framing, bounds, and Castagnoli CRC-32C validation, patching `base_offset` and `partition_leader_epoch` in place (outside the CRC-32C covered region), persisting raw batch bytes directly in `pkg/storage`, and serving them verbatim to `Fetch` consumers without decompressing or recompressing.
- **Classic Consumer Group Coordinator & durable offsets (`pkg/broker/src/group_coordinator.blood`):**
  - Full wire-protocol and broker support for `FindCoordinator` (key 10, v0–v4), `JoinGroup` (key 11, v0–v9), `SyncGroup` (key 14, v0–v5), `Heartbeat` (key 12, v0–v4), `LeaveGroup` (key 13, v0–v5), `OffsetCommit` (key 8, v2–v9), `OffsetFetch` (key 9, v1–v9 single- & multi-group), `DescribeGroups` (key 15, v0–v5), `ListGroups` (key 16, v0–v5), and `DeleteGroups` (key 42, v0–v2).
  - Implements the classic consumer group state machine (`Empty -> PreparingRebalance -> CompletingRebalance -> Stable -> Dead`), deterministic single-leader election, common-protocol selection, KIP-394 `MEMBER_ID_REQUIRED` (v4+), KIP-345 static `group_instance_id` fencing (`FENCED_INSTANCE_ID`), clock-driven session timeout eviction, and durable JSON persistence of committed offsets and monotonic generation IDs across broker restarts.
- **Admin & Idempotent Producer parity (`pkg/protocol` + `pkg/broker`):**
  - Full codecs and handlers for `DeleteTopics` (key 20, v1–v6 by name or topic UUID with linear handle shutdown and disk cleanup), `CreatePartitions` (key 37, v0–v3 online partition expansion), `DescribeConfigs` (key 32, v0–v4), `AlterConfigs` (key 33, v0–v2), `IncrementalAlterConfigs` (key 44, v0–v1 with `SET`/`DELETE`/`APPEND`/`SUBTRACT`), `InitProducerId` (key 22, v0–v4 with persisted monotonic producer IDs and KIP-360/transactional epoch bumping), and `DescribeCluster` (key 60, v0–v1).
  - Accurately advertises all 23 supported APIs and version ranges in `ApiVersions` (key 18).
- **Verification (`pkg/verify` + loopback TCP):**
  - `pkg/protocol/src/m5_protocol_tests.blood` and `record_batch_tests.blood` verify golden Kafka wire vectors, every flexible/non-flexible API version, and all 4 compressed RecordBatch v2 codecs.
  - `pkg/broker/src/m5_tests.blood` tests the full consumer-group lifecycle + real-disk offset restart persistence, `InitProducerId` + compressed Produce/Fetch passthrough, and Admin APIs end-to-end over loopback TCP.
  - `pkg/broker/src/group_spec_tests.blood` proves `GroupCoordinator` generation monotonicity, single leader per generation, state-membership consistency, and offset commit monotonicity/persistence via `verify.spec` (`Spec.explore`, `verify.breaks` mutation gates, `Spec.conform`, and `verify.property`).

## Milestone 6: Official Apache Kafka 4.0.2 CLI & Real-Client E2E Compatibility (`compat/`)

- **Official Apache Kafka 4.0.2 CLI suite (`compat/kafka-cli`):** Runs the pinned upstream `docker.io/apache/kafka:4.0.2` CLI tools against a live `nomak` binary via Podman/Docker Compose across 12 end-to-end cases covering `kafka-broker-api-versions.sh`, `kafka-topics.sh`, `kafka-configs.sh`, `kafka-console-producer.sh`, `kafka-console-consumer.sh` (including all 4 compressed RecordBatch v2 codecs: `gzip`, `snappy`, `lz4`, `zstd`), `kafka-verifiable-producer.sh`, `kafka-verifiable-consumer.sh` (classic protocol), `kafka-get-offsets.sh`, `kafka-consumer-groups.sh` (`--list`, `--describe`, `--state`, live `--members`, `--reset-offsets`, `--delete-offsets`, `--delete`), `kafka-producer-perf-test.sh`, `kafka-consumer-perf-test.sh`, and container restart persistence.
- **Real-client `franz-go` e2e suite (`compat/franz-go`):** Spawns a live `nomak` process and exercises `kgo` + `kadm` + `kmsg` end-to-end across Admin APIs (`ApiVersions`, `Metadata`, `DescribeCluster`, `CreateTopics`, `DescribeTopicConfigs`, `AlterTopicConfigs`, `DescribeBrokerConfigs`, `AlterBrokerConfigs`, `UpdatePartitions`, `DeleteTopics`, `InitProducerId` + KIP-360 epoch bump), idempotent production with all 5 compression modes (`none`, `gzip`, `snappy`, `lz4`, `zstd`) preserving keys and headers, classic consumer group offset commit/resume/delete lifecycle, and `SIGTERM` broker restart durability.
- **Protocol edge cases fixed during live compatibility testing:**
  - Added `OffsetDelete` (API key 47, v0) codec, broker/group-coordinator handler (`NON_EMPTY_GROUP` and `GROUP_ID_NOT_FOUND` validation + persistent offset deletion), cluster-mode follower rejection, and golden/unit tests so `kafka-consumer-groups.sh --delete-offsets` and `kadm.DeleteOffsets` pass cleanly.
  - Added `broker.id` to `DescribeConfigs` default broker config entries so `kafka-configs.sh --describe --all --entity-type brokers --entity-name <id>` and `kadm.DescribeBrokerConfigs` report the broker ID.

## Roadmap

- [x] **M1 — Segmented commit log:** append-only segments, sparse offset index, CRC-32C framing, crash recovery with torn-tail truncation, suffix truncation, unit tests, and `verify.spec` model & conformance checks.
- [x] **M2 — Kafka binary wire protocol codec (`pkg/protocol`):** big-endian primitives, varints, compact strings/arrays, tagged fields, RecordBatch v2 with CRC-32C, fail-closed framing, and request/response codecs for core Kafka APIs (`ApiVersions`, `Metadata`, `Produce`, `Fetch`, `ListOffsets`, `CreateTopics`).
- [x] **M3 — Single-broker TCP server (`pkg/broker`):** non-blocking `std.sys.Poll` TCP server, persistent topic/partition management backed by `pkg/storage`, full 6-API request dispatch, `nomak serve` CLI, `pkg/verify` model/conformance/property checks, and end-to-end compatibility with standard Kafka clients (`franz-go`).
- [x] **M4 — Multi-broker Raft clustering (`pkg/raft`):** replicated cluster metadata and partition leadership via Raft consensus (`pkg/raft`), `ClusterServer` TCP reactor and cluster CLI flags, multi-node loopback election/failover/rejoin integration tests, and `pkg/verify` model-checked safety, liveness, conformance, and property proofs.
- [x] **M5 — Kafka parity (consumer groups, offsets, admin, compression passthrough):** RecordBatch v2 zero-decompression passthrough (`gzip`/`snappy`/`lz4`/`zstd`), classic `GroupCoordinator` + persistent offsets (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups`, `DeleteGroups`), Admin & Producer parity (`DeleteTopics`, `CreatePartitions`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `InitProducerId`, `DescribeCluster`), 23-API `ApiVersions` advertisement, loopback TCP e2e suites, and `pkg/verify` formal proofs.
- [x] **M6 — Official Apache Kafka 4.0.2 CLI & real-client e2e compatibility:** `OffsetDelete` (API 47, v0), `broker.id` config reporting, 24-API advertisement, 12-case official Apache Kafka 4.0.2 CLI compatibility suite (`compat/kafka-cli`), and live `franz-go` end-to-end test suite (`compat/franz-go`).
- [x] **M7 — Reproducible 3-way benchmark (Nomak vs Jocko vs Apache Kafka 4.0.2):** isolated container harness (`bench/`) driving Nomak (Blood), Jocko (Rust), and pinned Apache Kafka 4.0.2 (Java) via official `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`, with measured throughput (MB/s & records/s), latency percentiles (p50/p95/p99), and caveats documented in `docs/benchmarks.md` and `README.md`.
