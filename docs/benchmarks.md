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
- **OS & Kernel:** Omarchy (`4.6.0.r9517.g12aab4e`), Linux `7.3.6-17-omarchy` `x86_64` (load average ~2.63–2.77 during run)
- **Container runtime:** Podman `6.2.1` (Docker Compose CLI)
- **Nomak (Blood):** commit `aa628284c2ab00e9fab3cf31d01f37776919629c` (built with `blood build nomak.main --release`, `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)`), runtime `debian:bookworm-slim`
- **Jocko (Rust):** `~/src/jocko` commit `9187d7e60b3eeb48b41cf3839bb5839b03db8d68` (`jocko 0.3.0`; built with `cargo build --locked --release`, `rustc 1.100.1 (20ddd0171 2026-11-25)`), runtime `debian:bookworm-slim`
- **Apache Kafka 4.0.2 (Java):** `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f` (OpenJDK `21.0.10` LTS, Temurin-21.0.10+7)
- **Broker container limits:** 4 CPUs, 4 GiB memory (swap disabled), `tmpfs` data directory
- **Workload:** 200,000 records/run (median of 3 repeats after 20,000 discarded warmup), `batch.size=16384`, 3 partitions, `RF=1`, no compression

### Produce

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 625,000 | 59.60 | 0.68 | 0 | 4 | 9 |
| 100 B | 1 | Jocko (Rust) | 560,224 | 53.43 | 1.13 | 1 | 6 | 8 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 514,139 | 49.03 | 6.69 | 7 | 19 | 22 |
| 100 B | all | Nomak (Blood) | 472,813 | 45.09 | 0.38 | 0 | 1 | 7 |
| 100 B | all | Jocko (Rust) | 466,200 | 44.46 | 0.46 | 0 | 2 | 4 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 473,934 | 45.20 | 5.97 | 3 | 16 | 19 |
| 1024 B | 1 | Nomak (Blood) | 291,121 | 284.30 | 2.09 | 0 | 14 | 20 |
| 1024 B | 1 | Jocko (Rust) | 284,091 | 277.43 | 2.12 | 0 | 13 | 26 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 239,808 | 234.19 | 49.11 | 49 | 72 | 76 |
| 1024 B | all | Nomak (Blood) | 266,312 | 260.07 | 0.39 | 0 | 1 | 5 |
| 1024 B | all | Jocko (Rust) | 261,438 | 255.31 | 0.34 | 0 | 1 | 7 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 218,818 | 213.69 | 27.43 | 26 | 64 | 66 |

### Consume

Each consume cell reads 200,000 records from the topic populated by the
corresponding `(Record size, acks)` produce cell. `kafka-consumer-perf-test.sh`
reports throughput and rebalance/fetch timing only; it does not report latency
percentiles (`Avg ms`, `p50 ms`, `p95 ms`, `p99 ms` are `-`).

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 615,655 | 58.71 | 1,299,273 | 123.91 | 171 | - | - | - | - |
| 100 B | 1 | Jocko (Rust) | 611,810 | 58.35 | 1,316,197 | 125.52 | 175 | - | - | - | - |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 597,448 | 56.98 | 1,258,774 | 120.05 | 176 | - | - | - | - |
| 100 B | all | Nomak (Blood) | 630,978 | 60.17 | 1,342,416 | 128.02 | 168 | - | - | - | - |
| 100 B | all | Jocko (Rust) | 643,312 | 61.35 | 1,333,800 | 127.20 | 161 | - | - | - | - |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 611,146 | 58.28 | 1,301,662 | 124.14 | 174 | - | - | - | - |
| 1024 B | 1 | Nomak (Blood) | 484,676 | 473.32 | 810,409 | 791.41 | 166 | - | - | - | - |
| 1024 B | 1 | Jocko (Rust) | 513,269 | 501.24 | 877,961 | 857.38 | 162 | - | - | - | - |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 466,233 | 455.31 | 777,054 | 758.84 | 172 | - | - | - | - |
| 1024 B | all | Nomak (Blood) | 517,121 | 505.00 | 885,513 | 864.76 | 161 | - | - | - | - |
| 1024 B | all | Jocko (Rust) | 504,068 | 492.25 | 858,863 | 838.73 | 164 | - | - | - | - |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 446,403 | 435.94 | 759,223 | 741.43 | 185 | - | - | - | - |

### Nomak Before vs After (`6d0b7af` baseline -> `aa62828`)

Comparing Nomak's median three-way numbers against the previous `6d0b7af`
three-way baseline (same host, harness, limits, and client versions):

| Phase | Record size | acks | Baseline (`6d0b7af`) | Optimized (`aa62828`) | Delta |
| --- | ---: | --- | ---: | ---: | ---: |
| produce | 100 B | 1 | 595,238 rec/s (56.77 MB/s) | 625,000 rec/s (59.60 MB/s) | +5.0% |
| produce | 100 B | all | 511,509 rec/s (48.78 MB/s) | 472,813 rec/s (45.09 MB/s) | -7.6% |
| produce | 1024 B | 1 | 292,826 rec/s (285.96 MB/s) | 291,121 rec/s (284.30 MB/s) | -0.6% |
| produce | 1024 B | all | 268,456 rec/s (262.16 MB/s) | 266,312 rec/s (260.07 MB/s) | -0.8% |
| consume (E2E) | 100 B | 1 | 578,087 rec/s (55.13 MB/s) | 615,655 rec/s (58.71 MB/s) | +6.5% |
| consume (Fetch) | 100 B | 1 | 1,183,538 rec/s (112.87 MB/s) | 1,299,273 rec/s (123.91 MB/s) | +9.8% |
| consume (E2E) | 100 B | all | 574,461 rec/s (54.78 MB/s) | 630,978 rec/s (60.17 MB/s) | +9.8% |
| consume (Fetch) | 100 B | all | 1,158,884 rec/s (110.52 MB/s) | 1,342,416 rec/s (128.02 MB/s) | +15.8% |
| consume (E2E) | 1024 B | 1 | 372,152 rec/s (363.43 MB/s) | 484,676 rec/s (473.32 MB/s) | +30.2% |
| consume (Fetch) | 1024 B | 1 | 533,915 rec/s (521.40 MB/s) | 810,409 rec/s (791.41 MB/s) | +51.8% |
| consume (E2E) | 1024 B | all | 374,809 rec/s (366.02 MB/s) | 517,121 rec/s (505.00 MB/s) | +38.0% |
| consume (Fetch) | 1024 B | all | 540,941 rec/s (528.26 MB/s) | 885,513 rec/s (864.76 MB/s) | +63.7% |

Note that the `100 B acks=all` produce median was lower than the earlier
`6d0b7af` run (472.8k vs 511.5k, with repeat 2 reaching 563.4k; Jocko and Kafka
also measured lower in that cell at 466.2k and 473.9k vs 481.9k and 491.4k),
and the `1024 B` produce medians remained flat within ~1% run-to-run variance
at the single-threaded Java client ceiling.

## Interpretation

- **Produce:** Nomak (Blood) edges out Jocko (Rust) across all four produce
  cells (625k vs 560k rec/s at 100 B `acks=1`; 473k vs 466k at 100 B `acks=all`;
  291k vs 284k at 1024 B `acks=1`; 266k vs 261k at 1024 B `acks=all`) and
  outpaces single-node Apache Kafka 4.0.2 on both throughput (260–284 MB/s vs
  214–234 MB/s at 1024 B) and tail latency (p99 5–20 ms vs 19–76 ms). At these
  rates, both native brokers operate near the throughput ceiling of a
  single-threaded Java `kafka-producer-perf-test.sh` client.
- **Consume:** Storing contiguous validated RecordBatch v2 frames in partition
  segments and streaming `Fetch` payloads directly from segment file
  descriptors via kernel zero-copy `std.sys.Net.sendfile` (with cursor-based
  `rx`/`tx` buffers and zero-allocation fetch range planning) closed the entire
  1024 B consume gap. Nomak now beats Apache Kafka 4.0.2 across all four
  consume cells and runs neck-and-neck with Jocko (Rust): at 1024 B, Nomak
  reaches **791–865 MB/s** steady-state (**473–505 MB/s** end-to-end, up
  +51.8% to +63.7% over `6d0b7af`'s 521–528 MB/s) vs **741–759 MB/s** for Kafka
  and **839–857 MB/s** for Jocko; at 100 B, Nomak reaches **1.30–1.34M rec/s**
  steady-state (**124–128 MB/s**) vs **1.26–1.30M rec/s** for Kafka and
  **1.32–1.33M rec/s** for Jocko.

## Caveats

- **Single node, replication factor 1:** This measures a single broker's hot
  path, not multi-broker Raft/KRaft replication, failover, cross-rack traffic,
  or horizontal scaling. With one replica, `acks=all` only waits for the leader.
- **`tmpfs` storage and `fsync` semantics:** All three brokers run with `tmpfs`
  data directories, which removes physical disk I/O and real `fsync` latency.
  On `acks=1`, all three write to the OS page cache without per-batch `fsync`
  (Nomak is launched without `--sync-on-append`, matching Jocko and Kafka's
  default `flush.messages = MAX`). On `acks=all`, Nomak's single-broker
  produce path still invokes `fsync` on modified partition `.log` files before
  sending any response bytes (coalescing `fsync` across pipelined `acks=all`
  frames drained in the same receive batch), whereas Jocko and Kafka rely on OS
  page-cache writes unless configured to flush every batch. On `tmpfs`, `fsync`
  does not hit physical storage (adding only syscall overhead); on real
  NVMe/SSD/HDD disks, throughput and latency will change substantially—especially
  for `acks=all`—unless all three brokers use identical flush settings.
- **Consumer latency percentiles are not reported:** `kafka-consumer-perf-test.sh`
  outputs throughput and rebalance/fetch timing only and does not measure
  per-record latency percentiles. Consume rows therefore show `-` for `Avg ms`,
  `p50 ms`, `p95 ms`, and `p99 ms` rather than fabricated values.
- **Rebalance overhead on short 200,000-record consume runs:** One-time group
  rebalance (`161–185 ms` across all three brokers once warm with `0 ms` initial
  rebalance delay, and longer on Kafka's first cold consumer group join while
  `__consumer_offsets` initializes) is comparable to the `120–265 ms` fetch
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
  in this run (host load average ~2.63–2.77):
  - 100 B `acks=1` produce ranged from `606k–631k` rec/s (Nomak), `525k–601k`
    (Jocko), and `503k–517k` (Kafka).
  - 100 B `acks=all` produce ranged from `469k–563k` rec/s (Nomak), `461k–474k`
    (Jocko), and `437k–493k` (Kafka).
  - 1024 B `acks=1` produce ranged from `288k–296k` rec/s (Nomak), `263k–288k`
    (Jocko), and `184k–242k` (Kafka).
  - 1024 B `acks=all` produce ranged from `261k–290k` rec/s (Nomak), `260k–265k`
    (Jocko), and `65k–234k` (Kafka, with one GC/pause outlier in repeat 0).
  - 1024 B steady-state fetch ranged from `791–865` MB/s (`acks=1`) and
    `839–876` MB/s (`acks=all`) for Nomak, `811–881` MB/s (`acks=1`) and
    `825–880` MB/s (`acks=all`) for Jocko, and `720–802` MB/s (`acks=1`) and
    `741–812` MB/s (`acks=all`) for Kafka.
  - Medians of three filter isolated outliers but do not eliminate host noise;
    run on an idle, dedicated host with more repeats for tighter bounds.
- **Compatibility suite perf checks are not benchmarks:** The 1,000-record
  `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` cases in
  `compat/kafka-cli/` are correctness checks only; no benchmark number comes
  from them.
