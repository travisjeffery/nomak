# Benchmarks

This page documents the reproducible 3-way produce and consume benchmark
comparing **Nomak (Blood)**, **Jocko (Rust)**, and **Apache Kafka 4.0.2 (Java)**.
It is a controlled single-node benchmark harness, not a claim about production
cluster performance. Read the [caveats](#caveats) before quoting any number.

## How to run

Podman or Docker (with Compose support), the Blood toolchain (`blood 0.0.22`),
and a local checkout of Jocko (default `~/src/jocko`, override with
`--jocko-dir` or `JOCKO_DIR`) are the host requirements.

```sh
# Full 3-way benchmark matrix (Nomak + Jocko + Apache Kafka 4.0.2)
python3 bench/run.py --build-jobs 8
```

That builds the release Nomak binary (`blood build nomak.main --release`),
builds the release Jocko container image (`cargo build --locked --release` from
`--jocko-dir`), ensures the pinned Apache Kafka 4.0.2 image is present, and
runs the full matrix. Results land in `bench/results/<timestamp>/` as
`results.json` (every repeat), `results.md` (median table), and one raw output
text file per run.

Useful variations:

```sh
# Quicker smoke run
python3 bench/run.py --num-records 20000 --warmup-records 2000 --repeats 1

# Single system only, larger records (fits in the default 4 GiB memory limit)
python3 bench/run.py --systems nomak --record-sizes 1024,10240 --num-records 50000 --warmup-records 5000 --repeats 3

# Re-run without rebuilding Nomak or the Jocko container image
python3 bench/run.py --skip-build

# Larger runs need more container memory for tmpfs log storage
BENCH_MEM=8g python3 bench/run.py --record-sizes 1024 --num-records 1000000 --repeats 3

# Parser and harness unit tests (no containers)
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s bench/tests -v
```

Broker container limits default to 4 CPUs and 4 GiB of memory (with swap
disabled via `memswap_limit`) for all three systems; override with `BENCH_CPUS`
and `BENCH_MEM`. Each cell topic is deleted after its consume repeats so peak
tmpfs log usage is one cell (`(warmup + repeats * num_records) * record_size`,
plus framing overhead); raise `BENCH_MEM` when running larger cells.

## Method

- **Official clients only:** All three brokers are driven by the same Apache
  Kafka 4.0.2 client tools, `kafka-producer-perf-test.sh` and
  `kafka-consumer-perf-test.sh`, from a shared `loadgen` container. No client is
  hand-written for any system.
- **Nomak (Blood):** Built in release mode from this repository with
  `blood build nomak.main --release` (`blood 0.0.22`), mounted into
  `docker.io/library/debian:bookworm-slim` (matching Jocko's runtime base
  image), and run as a single broker (`--no-auto-create-topics`, without
  `--sync-on-append`, 0 ms initial group rebalance delay).
- **Jocko (Rust):** Built in release mode (`cargo build --locked --release`)
  from `~/src/jocko`'s `Dockerfile` (`rust:1-slim-bookworm` builder ->
  `debian:bookworm-slim` runtime) and run as a single node with defaults except
  `group_initial_rebalance_delay_ms = 0` in `bench/jocko.toml`.
- **Apache Kafka 4.0.2 (Java):** Pinned upstream image
  `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`,
  run as a single KRaft node with upstream defaults except the single-node
  replication settings, `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`, and
  `KAFKA_LOG_SEGMENT_DELETE_DELAY_MS=0` (so deleted cell topics release tmpfs
  space immediately) in `bench/compose.yml`.
- **Resource & network isolation:** One broker runs at a time. Each broker gets
  identical CPU and memory limits (4 CPUs, 4 GiB RAM, swap disabled) and a
  `tmpfs` data directory on a private internal Compose network with no published
  ports.
- **Matrix & matched settings:**
  - Record sizes: `100 B` and `1024 B`
  - Durability / acks: `acks=1` and `acks=all` on `tmpfs` storage (see
    [Caveats](#caveats) for the exact `fsync` nuance on `acks=all`)
  - Producer settings: `batch.size=16384` (16 KiB), `compression.type=none`,
    `--throughput -1`, `max.block.ms=60000`, `delivery.timeout.ms=600000`, tool
    defaults otherwise (linger and buffer memory)
  - Topic geometry: `3` partitions, replication factor `1`
  - Trials: a discarded `20,000`-record warmup followed by `3` measured produce
    runs of `200,000` records and `3` measured consume runs of `200,000` records
    with a fresh consumer group per repeat, then topic deletion before the next
    cell. Every run validates the produced or consumed record count before
    recording.
- **Aggregation & metrics:** Table rows report the median of 3 repeats by
  end-to-end `Records/s`. Produce rows report `Records/s`, `MB/s`, `Avg ms`,
  `p50 ms`, `p95 ms`, and `p99 ms` directly from `kafka-producer-perf-test.sh`.
  For consume, `Records/s` and `MB/s` are `kafka-consumer-perf-test.sh`'s
  end-to-end `nMsg.sec` / `MB.sec` (including group join and rebalance in
  `Rebal ms`), while `Fetch Rec/s` and `Fetch MB/s` are `fetch.nMsg.sec` /
  `fetch.MB.sec` (steady-state fetch excluding rebalance). Because
  `kafka-consumer-perf-test.sh` reports throughput and rebalance/fetch durations
  only (no latency percentiles), `Avg ms`, `p50 ms`, `p95 ms`, and `p99 ms` are
  `-` on consume rows.

## Results, 2026-12-25

### Environment & Versions

- **Date:** `2026-12-25`
- **Hardware:** AMD Ryzen 9 7950X 16-Core Processor (32 logical CPUs), 61 GiB RAM
- **OS & Kernel:** Omarchy (`4.6.0.r9517.g12aab4e`), Linux `7.3.6-17-omarchy` `x86_64` (load average ~2.15–3.07 during run)
- **Container runtime:** Podman `6.2.1` (Docker Compose CLI)
- **Nomak (Blood):** commit `ab5274fad1f72f274a65c9ac557b507bd68e8ac1` (Blood sources unchanged; built with `blood build nomak.main --release`, `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)`), runtime `debian:bookworm-slim`
- **Jocko (Rust):** `~/src/jocko` commit `9187d7e60b3eeb48b41cf3839bb5839b03db8d68` (`jocko 0.3.0`; built with `cargo build --locked --release`, `rustc 1.100.1 (20ddd0171 2026-11-25)`), runtime `debian:bookworm-slim`
- **Apache Kafka 4.0.2 (Java):** `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f` (OpenJDK `21.0.10` LTS, Temurin-21.0.10+7)
- **Broker container limits:** 4 CPUs, 4 GiB memory (swap disabled), `tmpfs` data directory
- **Workload:** 200,000 records/run (median of 3 repeats after 20,000 discarded warmup), `batch.size=16384`, 3 partitions, `RF=1`, no compression

### Produce

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 595,238 | 56.77 | 0.31 | 0 | 1 | 3 |
| 100 B | 1 | Jocko (Rust) | 625,000 | 59.60 | 0.39 | 0 | 1 | 8 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 500,000 | 47.68 | 7.28 | 5 | 16 | 17 |
| 100 B | all | Nomak (Blood) | 511,509 | 48.78 | 0.34 | 0 | 1 | 2 |
| 100 B | all | Jocko (Rust) | 481,928 | 45.96 | 0.31 | 0 | 1 | 5 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 491,400 | 46.86 | 1.34 | 1 | 3 | 6 |
| 1024 B | 1 | Nomak (Blood) | 292,826 | 285.96 | 2.76 | 0 | 14 | 20 |
| 1024 B | 1 | Jocko (Rust) | 273,973 | 267.55 | 0.29 | 0 | 1 | 6 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 210,305 | 205.38 | 80.31 | 87 | 122 | 125 |
| 1024 B | all | Nomak (Blood) | 268,456 | 262.16 | 0.32 | 0 | 1 | 5 |
| 1024 B | all | Jocko (Rust) | 263,852 | 257.67 | 0.21 | 0 | 1 | 3 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 217,391 | 212.30 | 60.90 | 65 | 91 | 94 |

### Consume

Each consume cell reads 200,000 records from the topic populated by the
corresponding `(Record size, acks)` produce cell. `kafka-consumer-perf-test.sh`
reports throughput and rebalance/fetch timing only; it does not report latency
percentiles (`Avg ms`, `p50 ms`, `p95 ms`, `p99 ms` are `-`).

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 578,087 | 55.13 | 1,183,538 | 112.87 | 177 | - | - | - | - |
| 100 B | 1 | Jocko (Rust) | 623,227 | 59.44 | 1,324,874 | 126.35 | 170 | - | - | - | - |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 601,529 | 57.37 | 1,251,931 | 119.39 | 173 | - | - | - | - |
| 100 B | all | Nomak (Blood) | 574,461 | 54.78 | 1,158,884 | 110.52 | 176 | - | - | - | - |
| 100 B | all | Jocko (Rust) | 646,074 | 61.61 | 1,353,264 | 129.06 | 162 | - | - | - | - |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 603,048 | 57.51 | 1,283,410 | 122.40 | 176 | - | - | - | - |
| 1024 B | 1 | Nomak (Blood) | 372,152 | 363.43 | 533,915 | 521.40 | 163 | - | - | - | - |
| 1024 B | 1 | Jocko (Rust) | 496,794 | 485.15 | 859,262 | 839.12 | 170 | - | - | - | - |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 447,533 | 437.04 | 734,414 | 717.20 | 175 | - | - | - | - |
| 1024 B | all | Nomak (Blood) | 374,809 | 366.02 | 540,941 | 528.26 | 164 | - | - | - | - |
| 1024 B | all | Jocko (Rust) | 505,348 | 493.50 | 858,876 | 838.75 | 163 | - | - | - | - |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 456,647 | 445.94 | 753,639 | 735.98 | 173 | - | - | - | - |

## Interpretation

- **Produce:** Nomak (Blood) and Jocko (Rust) deliver very similar throughput
  and sub-millisecond median latency across all four produce cells
  (595k vs 625k rec/s at 100 B `acks=1`; 293k vs 274k rec/s at 1024 B `acks=1`;
  268k vs 264k rec/s at 1024 B `acks=all`), outpacing single-node Apache Kafka
  4.0.2 on both throughput (especially at 1024 B: 262–286 MB/s vs 205–212 MB/s)
  and tail latency (p99 2–20 ms vs 6–125 ms). At these rates, both native
  brokers are close to the throughput ceiling of a single-threaded Java
  `kafka-producer-perf-test.sh` client.
- **Consume:** At 100 B, steady-state fetch throughput across all three brokers
  is within ~15% (1.16–1.35M rec/s). At 1024 B, Nomak reaches 521–528 MB/s
  steady-state (363–366 MB/s end-to-end) compared with 717–736 MB/s for Kafka
  and 839 MB/s for Jocko. This gap reflects Nomak's current fetch architecture:
  `Partition.fetch_batches` reads each batch from `CommitLog` into userspace,
  re-verifies its storage-layer CRC-32C checksum on every read, and serializes
  responses on a single-threaded `std.sys.Poll` event loop, whereas Kafka and
  Jocko serve fetch payloads via zero-copy `sendfile` directly from the OS page
  cache.

## Caveats

- **Single node, replication factor 1:** This measures a single broker's hot
  path, not multi-broker Raft/KRaft replication, failover, cross-rack traffic,
  or horizontal scaling. With one replica, `acks=all` only waits for the leader.
- **`tmpfs` storage and `fsync` semantics:** All three brokers run with `tmpfs`
  data directories, which removes physical disk I/O and real `fsync` latency.
  On `acks=1`, all three write to the OS page cache without per-batch `fsync`
  (Nomak is launched without `--sync-on-append`, matching Jocko and Kafka's
  default `flush.messages = MAX`). On `acks=all`, Nomak's single-broker
  `handle_produce` still invokes `Segment.sync()` (`fsync` on `.log` and
  `.index`), whereas Jocko and Kafka rely on OS page-cache writes unless
  configured to flush every batch. On `tmpfs`, `fsync` does not hit physical
  storage (adding only syscall overhead); on real NVMe/SSD/HDD disks, throughput
  and latency will change substantially—especially for `acks=all`—unless all
  three brokers use identical flush settings.
- **Consumer latency percentiles are not reported:** `kafka-consumer-perf-test.sh`
  outputs throughput and rebalance/fetch timing only and does not measure
  per-record latency percentiles. Consume rows therefore show `-` for `Avg ms`,
  `p50 ms`, `p95 ms`, and `p99 ms` rather than fabricated values.
- **Rebalance overhead on short 200,000-record consume runs:** One-time group
  rebalance (`162–177 ms` across all three brokers once warm with `0 ms` initial
  rebalance delay, and `944 ms` on Kafka's first cold consumer group join while
  `__consumer_offsets` initializes) is comparable to the `114–381 ms` fetch
  duration. Use `Fetch Rec/s` and `Fetch MB/s` for steady-state fetch throughput
  and `Records/s` / `MB/s` for end-to-end throughput including group setup.
- **Single-threaded client & fixed batch size:** All runs use
  `batch.size=16384`, `compression.type=none`, and tool defaults for linger and
  buffer memory. Tuning batch size, linger, compression, or running multiple
  concurrent producers/consumers changes the bottleneck and numbers for all
  three systems.
- **Loopback container bridge network:** The `loadgen` container runs on the
  same host and internal bridge network as the broker rather than across a real
  datacenter network.
- **Run-to-run variance on a non-dedicated desktop:** Across the three repeats
  in this run (host load average ~2.15–3.07):
  - 100 B `acks=1` produce ranged from `556k–599k` rec/s (Nomak), `623k–641k`
    (Jocko), and `127k–543k` (Kafka, with one GC/pause outlier in repeat 2).
  - 100 B `acks=all` produce ranged from `433k–513k` (Nomak), `445k–526k`
    (Jocko), and `152k–493k` (Kafka, one pause outlier in repeat 2).
  - 1024 B `acks=1` produce ranged from `289k–295k` (Nomak), `274k–290k`
    (Jocko), and `186k–224k` (Kafka).
  - 1024 B `acks=all` produce ranged from `267k–282k` (Nomak), `262k–277k`
    (Jocko), and `193k–244k` (Kafka).
  - Medians of three filter isolated outliers but do not eliminate host noise;
    run on an idle, dedicated host with more repeats for tighter bounds.
- **Compatibility suite perf checks are not benchmarks:** The 1,000-record
  `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` cases in
  `compat/kafka-cli/` are correctness checks only; no benchmark number comes
  from them.
