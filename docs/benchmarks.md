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

That builds the release Nomak binary (`blood build nomak.main --release --opt 3 --lto full`),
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

# Steady-state preset (100 B: 6,000,000 records, 1024 B: 2,000,000 records, 200,000 warmup, 3 repeats)
# Identical client commands and settings for Nomak, Jocko, and Kafka; uses 12 GiB tmpfs for all three.
BENCH_MEM=12g python3 bench/run.py --steady-state --skip-build

# Custom per-record-size counts (same flag applied identically to all three systems)
BENCH_MEM=12g python3 bench/run.py --num-records-by-size 100:6000000,1024:2000000 --warmup-records 200000 --repeats 3

# Multi-client scaling preset: N = 1, 2, 4, 8 copies of the stock Kafka
# perf tools in parallel (4-way: Nomak 4-shard, Nomak 1-shard, Jocko, Kafka),
# broker pinned to CCD 0 and load generators to CCD 1
BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --skip-build \
  --systems nomak-multi,nomak-single,jocko,kafka --nomak-shards 4

# Split two-machine mode (broker host + client host):
# Broker host:
python3 bench/run_multi.py --broker-only --skip-build --systems nomak-multi \
  --nomak-shards 4 --advertised-host <BROKER_LAN_IP> --broker-cpu-out broker-cpu.json
# Client host:
python3 bench/run_multi.py --client-only --bootstrap <BROKER_LAN_IP>:9092 \
  --system-label nomak-multi --clients 1,2,4,8 --no-pin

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
  `blood build nomak.main --release --opt 3 --lto full` (`blood 0.0.22`), mounted into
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

## Results, 2026-12-31 (Round 3)

### Environment & Versions

- **Date:** `2026-12-31`
- **Hardware:** AMD Ryzen 9 7950X 16-Core Processor (32 logical CPUs), 61 GiB RAM
- **OS & Kernel:** Omarchy, Linux `7.3.11-2-omarchy` `x86_64` (load average `1.38` -> `2.81` during 200k runs, `2.74` -> `3.54` during steady-state runs)
- **Container runtime:** Podman / Docker Compose CLI
- **Nomak (Blood):** Round 3 (`perf/round-3`, based on `3afb8ae`; built with `blood build nomak.main --release --opt 3 --lto full`, `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)`), runtime `debian:bookworm-slim`
- **Jocko (Rust):** `~/src/jocko` commit `9187d7e60b3eeb48b41cf3839bb5839b03db8d68` (`jocko 0.3.0`), runtime `debian:bookworm-slim`
- **Apache Kafka 4.0.2 (Java):** `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`
- **Raw results directories:**
  - Standard 200k baseline (`3afb8ae`): `/data/src/nomak-perf-r3/results-200k-base/20261231T110513`
  - Standard 200k 3-way (`perf/round-3`): `/data/src/nomak-perf-r3/results-200k-r3/20261231T110616`
  - Steady-state baseline (`3afb8ae`): `/data/src/nomak-perf-r3/results-steady-base/20261231T110928`
  - Steady-state 3-way (`perf/round-3`): `/data/src/nomak-perf-r3/results-steady-r3/20261231T111114`

### Standard 200,000-record 3-Way Results (Comparable to Round 1 & Round 2)

- **Broker limits:** 4 CPUs, 4 GiB memory (swap disabled), `tmpfs` data directory
- **Workload:** 200,000 records/run (median of 3 repeats after 20,000 discarded warmup), `batch.size=16384`, 3 partitions, `RF=1`, no compression

#### Produce (200,000 records)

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

#### Consume (200,000 records)

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 744,368 | 70.99 | 1,854,028 | 176.81 | 161 | - | - | - | - |
| 100 B | 1 | Jocko (Rust) | 665,023 | 63.42 | 1,482,756 | 141.41 | 166 | - | - | - | - |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 648,777 | 61.87 | 1,373,096 | 130.95 | 163 | - | - | - | - |
| 100 B | all | Nomak (Blood) | 671,564 | 64.05 | 1,419,333 | 135.36 | 157 | - | - | - | - |
| 100 B | all | Jocko (Rust) | 673,640 | 64.24 | 1,449,790 | 138.26 | 159 | - | - | - | - |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 635,483 | 60.60 | 1,352,547 | 128.99 | 167 | - | - | - | - |
| 1024 B | 1 | Nomak (Blood) | 542,317 | 529.61 | 943,939 | 921.82 | 157 | - | - | - | - |
| 1024 B | 1 | Jocko (Rust) | 542,477 | 529.76 | 944,217 | 922.09 | 157 | - | - | - | - |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 481,959 | 470.66 | 815,020 | 795.92 | 170 | - | - | - | - |
| 1024 B | all | Nomak (Blood) | 548,677 | 535.82 | 967,473 | 944.80 | 158 | - | - | - | - |
| 1024 B | all | Jocko (Rust) | 532,343 | 519.87 | 918,170 | 896.65 | 158 | - | - | - | - |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 484,287 | 472.94 | 801,980 | 783.18 | 164 | - | - | - | - |

### Steady-State 3-Way Results (`--steady-state`, Separate Methodology)

Because each 200,000-record measured repeat launches a fresh JVM client with roughly `0.24 s` of fixed per-run overhead inside `kafka-producer-perf-test.sh`'s timer (and `~150–170 ms` group rebalance on consume), the table below reports longer steady-state runs using the exact same official Kafka 4.0.2 CLI tools and client settings identically for all three brokers:

- **Command:** `BENCH_MEM=12g python3 bench/run.py --steady-state --skip-build`
- **Broker limits:** 4 CPUs, 12 GiB memory (swap disabled), `tmpfs` data directory (identical for Nomak, Jocko, and Kafka)
- **Workload:** `100 B`: `6,000,000` records/run; `1024 B`: `2,000,000` records/run (median of 3 repeats after `200,000`-record discarded warmup), `batch.size=16384`, 3 partitions, `RF=1`, no compression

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

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 7,472,411 | 712.62 | 9,331,798 | 889.95 | 160 | - | - | - | - |
| 100 B | 1 | Jocko (Rust) | 7,500,276 | 715.28 | 9,245,333 | 881.70 | 151 | - | - | - | - |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 7,109,360 | 678.00 | 8,734,061 | 832.95 | 157 | - | - | - | - |
| 100 B | all | Nomak (Blood) | 7,604,703 | 725.24 | 9,389,845 | 895.49 | 150 | - | - | - | - |
| 100 B | all | Jocko (Rust) | 7,566,653 | 721.61 | 9,302,878 | 887.19 | 148 | - | - | - | - |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 6,952,562 | 663.05 | 8,486,649 | 809.35 | 156 | - | - | - | - |
| 1024 B | 1 | Nomak (Blood) | 1,912,465 | 1867.64 | 2,245,160 | 2192.54 | 155 | - | - | - | - |
| 1024 B | 1 | Jocko (Rust) | 1,917,806 | 1872.86 | 2,239,946 | 2187.45 | 150 | - | - | - | - |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 1,666,991 | 1627.92 | 1,929,015 | 1883.80 | 163 | - | - | - | - |
| 1024 B | all | Nomak (Blood) | 1,945,877 | 1900.27 | 2,275,725 | 2222.39 | 149 | - | - | - | - |
| 1024 B | all | Jocko (Rust) | 1,915,853 | 1870.95 | 2,247,361 | 2194.69 | 154 | - | - | - | - |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 1,688,051 | 1648.49 | 1,942,079 | 1896.56 | 155 | - | - | - | - |

### Nomak Round 3 Before vs After (`3afb8ae` -> `perf/round-3`)

Back-to-back matched runs on the same host (note host background load rose from `1.38` to `3.54` across the sequence):

| Suite / Phase | Record size | acks | `main` (`3afb8ae`) | Round 3 (`perf/round-3`) | Delta |
| --- | ---: | --- | ---: | ---: | ---: |
| 200k produce | 100 B | 1 | 606,061 rec/s | 634,921 rec/s | +4.8% |
| 200k produce | 100 B | all | 487,805 rec/s | 490,196 rec/s | +0.5% |
| 200k produce | 1024 B | 1 | 297,619 rec/s | 300,752 rec/s | +1.1% |
| 200k produce | 1024 B | all | 272,109 rec/s | 281,690 rec/s | +3.5% |
| 200k consume (Fetch) | 100 B | 1 | 1,452,862 rec/s | 1,854,028 rec/s | +27.6% |
| 200k consume (Fetch) | 100 B | all | 1,419,993 rec/s | 1,419,333 rec/s | -0.05% |
| 200k consume (Fetch) | 1024 B | 1 | 948,488 rec/s | 943,939 rec/s | -0.5% |
| 200k consume (Fetch) | 1024 B | all | 948,427 rec/s | 967,473 rec/s | +2.0% |
| Steady-state produce (6M) | 100 B | 1 | 2,572,899 rec/s | 2,587,322 rec/s | +0.6% |
| Steady-state produce (6M) | 100 B | all | 2,452,984 rec/s | 2,399,040 rec/s | -2.2% |
| Steady-state produce (2M) | 1024 B | 1 | 471,365 rec/s | 478,927 rec/s | +1.6% |
| Steady-state produce (2M) | 1024 B | all | 464,792 rec/s | 444,346 rec/s | -4.4% |
| Steady-state consume Fetch (6M) | 100 B | 1 | 9,524,202 rec/s | 9,331,798 rec/s | -2.0% |
| Steady-state consume Fetch (6M) | 100 B | all | 9,631,538 rec/s | 9,389,845 rec/s | -2.5% |
| Steady-state consume Fetch (2M) | 1024 B | 1 | 2,384,195 rec/s | 2,245,160 rec/s | -5.8% |
| Steady-state consume Fetch (2M) | 1024 B | all | 2,267,764 rec/s | 2,275,725 rec/s | +0.4% |

#### Broker CPU & Syscall Efficiency (Single-Run Diagnostic Probe, `/data/src/nomak-perf-r3/scratch/ab-*`)

At steady state, the single-threaded Java load generator's main thread runs at ~99% CPU while Nomak uses less than half of one core, so broker-side CPU ticks and syscall counts isolate the broker win far more cleanly than wall-clock throughput:

| Workload | `main` CPU ticks | Round 3 CPU ticks | CPU Delta | `main` `syscr` | Round 3 `syscr` | `syscr` Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| produce 100 B `acks=1` (6M) | 57 | 44 | -22.8% | 112,764 | 38,093 | -66.2% |
| produce 100 B `acks=all` (6M) | 57 | 50 | -12.3% | 112,263 | 38,131 | -66.0% |
| produce 1024 B `acks=1` (2M) | 169 | 136 | -19.5% | 351,886 | 119,058 | -66.2% |
| produce 1024 B `acks=all` (2M) | 171 | 144 | -15.8% | 347,487 | 116,857 | -66.4% |
| consume 100 B (3M) | 2 | 3 | +1 tick | 749 | 504 | -32.7% |
| consume 1024 B (2M) | 12 | 13 | +1 tick | 4,108 | 2,766 | -32.7% |

Key Round 3 broker changes:
1. **Hardware-accelerated CRC-32C (`pkg/broker/native/crc32c_hw.c`, `pkg/broker/src/crc32c.blood`):** runtime-dispatched 3-way interleaved SSE4.2 `crc32q` (plus ARMv8 CRC32 path and transparent fallback to pure-Blood `std.hash.crc32c`), cutting CRC-32C's CPU profile share on 1024 B `acks=1` produce from `27.0%` (169/625 samples, `std.hash.crc32c_long`) to `5.2%` (28/543 samples, `nomak_crc32c_u32`). Kafka RecordBatch v2 CRC validation semantics are unchanged.
2. **Zero-allocation single-topic Produce fast path (`pkg/broker/src/broker.blood`, `pkg/protocol/src/{wire,types}.blood`):** byte-span topic lookup with 1-entry MRU topic cache (no per-request `str`, `Vec<ProduceTopicSpan>`, or `Vec<ProducePartSpan>` allocations), reused per-connection `scratch_parts`, direct `push_byte(0u8)` for empty tagged fields, and `@inline` on `Writer.write_uvarint` (1-byte fast path), `Writer.write_empty_tagged_fields`, `Writer.write_flex_nullable_string`, `Writer.write_flex_array_len`, and `ErrorCode.code`.
3. **Syscall coalescing & `signalfd` gating (`pkg/broker/src/server.blood`):** stop `recv_upto` immediately on short reads (`got < READ_CHUNK_BYTES`) on level-triggered `epoll` (eliminating guaranteed trailing `EAGAIN` syscalls); coalesce `acks=all` `fdatasync` and `send` across consecutive full 64 KiB reads while strictly syncing every dirty partition before any response bytes leave the socket or any non-`Produce` request runs; and only invoke `should_stop()` (`signalfd` read) on `EXTRA_WAKE_TOKEN`, idle timeout, or the 25 ms expiry tick instead of on every active network wakeup.

## Results, 2026-12-25 (Round 2)

### Environment & Versions

- **Date:** `2026-12-25`
- **Hardware:** AMD Ryzen 9 7950X 16-Core Processor (32 logical CPUs), 61 GiB RAM
- **OS & Kernel:** Omarchy (`4.6.0.r9517.g12aab4e`), Linux `7.3.6-17-omarchy` `x86_64` (load average ~4.02–4.94 during run)
- **Container runtime:** Podman `6.2.1` (Docker Compose CLI)
- **Nomak (Blood):** commit `21b715d2e2e3ecd31f5603b87101165b679d0818` (built with `blood build nomak.main --release --opt 3 --lto full`, `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)`), runtime `debian:bookworm-slim`
- **Jocko (Rust):** `~/src/jocko` commit `9187d7e60b3eeb48b41cf3839bb5839b03db8d68` (`jocko 0.3.0`; built with `cargo build --locked --release`, `rustc 1.100.1 (20ddd0171 2026-11-25)`), runtime `debian:bookworm-slim`
- **Apache Kafka 4.0.2 (Java):** `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f` (OpenJDK `21.0.10` LTS, Temurin-21.0.10+7)
- **Broker container limits:** 4 CPUs, 4 GiB memory (swap disabled), `tmpfs` data directory
- **Workload:** 200,000 records/run (median of 3 repeats after 20,000 discarded warmup), `batch.size=16384`, 3 partitions, `RF=1`, no compression

### Produce

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 578,035 | 55.13 | 0.55 | 0 | 1 | 12 |
| 100 B | 1 | Jocko (Rust) | 563,380 | 53.73 | 0.46 | 0 | 1 | 11 |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 488,998 | 46.63 | 13.86 | 7 | 38 | 40 |
| 100 B | all | Nomak (Blood) | 547,945 | 52.26 | 0.34 | 0 | 1 | 5 |
| 100 B | all | Jocko (Rust) | 452,489 | 43.15 | 0.30 | 0 | 1 | 4 |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 421,941 | 40.24 | 1.19 | 1 | 2 | 7 |
| 1024 B | 1 | Nomak (Blood) | 289,017 | 282.24 | 2.30 | 0 | 13 | 19 |
| 1024 B | 1 | Jocko (Rust) | 287,770 | 281.03 | 1.92 | 0 | 13 | 18 |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 64,809 | 63.29 | 401.28 | 73 | 2234 | 2235 |
| 1024 B | all | Nomak (Blood) | 281,690 | 275.09 | 3.14 | 0 | 19 | 28 |
| 1024 B | all | Jocko (Rust) | 258,064 | 252.02 | 0.31 | 0 | 1 | 4 |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 217,155 | 212.07 | 24.71 | 24 | 53 | 59 |

### Consume

Each consume cell reads 200,000 records from the topic populated by the
corresponding `(Record size, acks)` produce cell. `kafka-consumer-perf-test.sh`
reports throughput and rebalance/fetch timing only; it does not report latency
percentiles (`Avg ms`, `p50 ms`, `p95 ms`, `p99 ms` are `-`).

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Nomak (Blood) | 621,677 | 59.29 | 1,334,533 | 127.27 | 172 | - | - | - | - |
| 100 B | 1 | Jocko (Rust) | 629,928 | 60.07 | 1,335,447 | 127.36 | 168 | - | - | - | - |
| 100 B | 1 | Apache Kafka 4.0.2 (Java) | 598,015 | 57.03 | 1,259,969 | 120.16 | 176 | - | - | - | - |
| 100 B | all | Nomak (Blood) | 618,009 | 58.94 | 1,283,558 | 122.41 | 168 | - | - | - | - |
| 100 B | all | Jocko (Rust) | 646,674 | 61.67 | 1,354,520 | 129.18 | 162 | - | - | - | - |
| 100 B | all | Apache Kafka 4.0.2 (Java) | 594,288 | 56.68 | 1,275,637 | 121.65 | 180 | - | - | - | - |
| 1024 B | 1 | Nomak (Blood) | 472,113 | 461.05 | 800,704 | 781.94 | 174 | - | - | - | - |
| 1024 B | 1 | Jocko (Rust) | 491,853 | 480.32 | 859,159 | 839.02 | 174 | - | - | - | - |
| 1024 B | 1 | Apache Kafka 4.0.2 (Java) | 453,609 | 442.98 | 734,414 | 717.20 | 169 | - | - | - | - |
| 1024 B | all | Nomak (Blood) | 464,633 | 453.74 | 785,322 | 766.92 | 176 | - | - | - | - |
| 1024 B | all | Jocko (Rust) | 485,818 | 474.43 | 830,527 | 811.06 | 171 | - | - | - | - |
| 1024 B | all | Apache Kafka 4.0.2 (Java) | 435,811 | 425.60 | 723,729 | 706.77 | 183 | - | - | - | - |

### Nomak Round 2 Before vs After (`aa62828` -> `21b715d`)

Comparing Nomak's median three-way numbers against the previous Round 1
(`aa62828`) three-way baseline (same host, harness, limits, and client versions;
note higher host background load ~4.0–4.9 during the Round 2 run vs ~2.6–2.8
during Round 1, which also shifted Jocko and Kafka lower on 100 B `acks=1` and
1024 B consume):

| Phase | Record size | acks | Round 1 (`aa62828`) | Round 2 (`21b715d`) | Delta |
| --- | ---: | --- | ---: | ---: | ---: |
| produce | 100 B | 1 | 625,000 rec/s (0.68 ms avg, 4 ms p95) | 578,035 rec/s (0.55 ms avg, 1 ms p95) | -7.5% rps, -19.1% avg ms |
| produce | 100 B | all | 472,813 rec/s (0.38 ms avg, 7 ms p99) | 547,945 rec/s (0.34 ms avg, 5 ms p99) | +15.9% rps, -10.5% avg ms |
| produce | 1024 B | 1 | 291,121 rec/s (2.09 ms avg, 20 ms p99) | 289,017 rec/s (2.30 ms avg, 19 ms p99) | -0.7% rps |
| produce | 1024 B | all | 266,312 rec/s (260.07 MB/s) | 281,690 rec/s (275.09 MB/s) | +5.8% rps |
| consume (Fetch) | 100 B | 1 | 1,299,273 rec/s (123.91 MB/s) | 1,334,533 rec/s (127.27 MB/s) | +2.7% |
| consume (Fetch) | 100 B | all | 1,342,416 rec/s (128.02 MB/s) | 1,283,558 rec/s (122.41 MB/s) | -4.4% |
| consume (Fetch) | 1024 B | 1 | 810,409 rec/s (791.41 MB/s) | 800,704 rec/s (781.94 MB/s) | -1.2% |
| consume (Fetch) | 1024 B | all | 885,513 rec/s (864.76 MB/s) | 785,322 rec/s (766.92 MB/s) | -11.3% |

In a matched back-to-back 5-repeat A/B comparison on the same host (`0bac7b8`
vs `21b715d` under identical load), `21b715d` improved `100 B acks=1` produce
from `595,238` (`0.57 ms` avg / `12 ms` p99) to `607,903` (`0.33 ms` avg /
`3 ms` p99, `+2.1%`), `100 B acks=all` produce from `516,796` (`0.65 ms` /
`13 ms`) to `527,704` (`0.41 ms` / `8 ms`, `+2.1%`), `1024 B acks=1` consume
fetch from `803,984` to `878,070` (`+9.2%`), and `1024 B acks=all` consume
fetch from `800,596` to `858,884` (`+7.3%`).

## Multi-client scaling benchmark (2026-12-31)

The single-client harness above drives each broker with one
`kafka-producer-perf-test.sh` process, and that one Java process is the
busiest part of the system. This preset keeps Apache's stock client tools but
runs **N copies of them at the same time**, so the measurement is less about
one client process.

### How to run

```sh
# Build Nomak and the Jocko image first (or reuse bench/run.py's builds), then:
BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --skip-build

# Short smoke run (smaller record counts, 1 repeat)
BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --skip-build --smoke
```

`BENCH_CPUS=32` lifts the compose file's default 4-CPU quota so that CPU
pinning, not the quota, decides where processes run. Results land in
`bench/results-multi/<timestamp>/` as `results.json`, `results.md`, and the
raw output of every client process.

### Method

- **Stock clients only:** N copies of `kafka-producer-perf-test.sh` (produce)
  or `kafka-consumer-perf-test.sh` (consume) from the pinned Apache Kafka
  4.0.2 image, N = 1, 2, 4, 8. No custom load generator.
- **Topic:** 16 partitions, replication factor 1, for every N and every broker.
- **Pinning:** the broker container is pinned with `taskset` to CCD 0
  (CPUs 0-7 and SMT siblings 16-23); every load-generator process is pinned to
  CCD 1 (CPUs 8-15 and 24-31). Each client wrapper waits on a barrier until it
  has been pinned, and the harness fails the run if any process is not pinned
  as intended. Pinning is identical for Nomak, Jocko, and Kafka. Rootless
  Podman cannot use cpuset cgroups here, and processes started by
  `docker exec` do not inherit the container init's affinity, hence the
  barrier.
- **Run size:** each producer process sends 6,000,000 records at 100 B or
  2,000,000 at 1024 B (the steady-state sizes), after a discarded warmup of
  200,000 records per producer on the same topic. Producer settings match the
  single-client harness: `batch.size=16384`, `compression.type=none`,
  `--throughput -1`.
- **Fresh topic per produce repeat:** each measured produce repeat gets a new
  topic, deleted afterwards. Letting repeats accumulate in one topic filled the
  tmpfs data directory (31 GiB, half of host RAM) at N=8, 1024 B, and the
  producers then retried storage errors indefinitely.
- **Consume:** one producer fills the topic with 6,000,000 (100 B) or
  2,000,000 (1024 B) records. Then N consumers read it at the same time, each
  in **its own consumer group**, and each reads the whole topic, so total
  records read = N x topic records. Three repeats, fresh group names each time.
- **Why not one shared consumer group:** with two
  `kafka-consumer-perf-test.sh` processes in the same group, started together
  behind the barrier, one Nomak member failed to join with
  `IllegalStateException: ... insufficient bytes available to read assignment
  from the sync-group response (actual byte size 0)`. On Jocko and Kafka both
  members finished and each read about half the records, but one of the two
  took about 20-23 s (fetch phase), against about 0.3 s for the other. Those
  runs would measure group-join behaviour, not broker read throughput, so the
  consume sweep uses separate groups. The Nomak shared-group failure is worth
  investigating separately.
- **Metrics:**
  - *rec/s* is the sum of the per-process records/sec printed by the Kafka
    tools (end-to-end `nMsg.sec` for consume).
  - *wall rec/s* (produce) is total records divided by the span from the first
    client's start to the last client's finish, timestamped inside the
    container immediately before and after each tool, so it includes JVM
    startup and shutdown.
  - *Fetch rec/s* (consume) is the sum of per-process `fetch.nMsg.sec`.
  - *Broker CPU%* and *load-gen CPU%* come from each container's cgroup
    `cpu.stat` `usage_usec` over the run; 100% = one logical CPU.
  - Every figure is the median of 3 repeats.
- **Host:** AMD Ryzen 9 7950X, 16 cores / 32 threads, two CCDs, 61 GiB RAM;
  Nomak built from `4c8e8d1` (Round 3) with `blood 0.0.22`; Jocko image
  `nomak-bench-jocko:latest`; `apache/kafka:4.0.2`. Data directories are
  tmpfs. The desktop was otherwise in normal desktop use; load average at the
  start of cells ranged from about 2 to 21, mostly from the benchmark itself.

### 4-Way Multi-Core Scaling Results (2026-12-31, Nomak 4-Shard vs 1-Shard vs Jocko vs Kafka)

After implementing the thread-per-core sharded reactor (`--shards <n>`, see
[docs/design/multicore.md](design/multicore.md)) with zero-copy cross-shard
`sendfile` via reference-counted `Shared<Fd>`, we ran a matched 4-way
multi-client sweep comparing **Nomak 4-shard** (`--shards 4`), **Nomak 1-shard**
(`--shards 1`, default), **Jocko**, and **Apache Kafka 4.0.2**:

- **Command:** `BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --skip-build --systems nomak-multi,nomak-single,jocko,kafka --nomak-shards 4 --clients 1,2,4,8 --record-sizes 100,1024 --acks 1,all --repeats 3`
- **Host:** AMD Ryzen 9 7950X, 16 cores / 32 threads, two CCDs (broker pinned to CCD 0: CPUs `0-7,16-23`; loadgen pinned to CCD 1: CPUs `8-15,24-31`), 61 GiB RAM; `tmpfs` data directories; 16 partitions, `RF=1`, `6,000,000` records/client at 100 B, `2,000,000` records/client at 1024 B, fresh topic per produce repeat, median of 3 repeats.
- **Versions:** Nomak built with `blood build nomak.main --release --opt 3 --lto full` (`blood 0.0.22`); Jocko image `nomak-bench-jocko:latest`; pinned `apache/kafka:4.0.2`.

#### Produce: 100 B, acks=1

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Wall rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,532,714 | 2,514,669 | 2,514,669 | 2,261,591 | 1,888,357 / 1,876,765 / 1,872,924 / 1,721,465 | 28 / 15 / 15 / 59 | 262 / 264 / 260 / 256 |
| 2 | 4,476,890 | 4,461,814 | 4,499,514 | 3,413,803 | 3,384,505 / 3,374,399 / 3,393,602 / 2,718,632 | 49 / 27 / 28 / 63 | 577 / 568 / 568 / 552 |
| 4 | 6,718,475 | 6,800,482 | 6,615,258 | 5,118,262 | 5,266,954 / 5,219,810 / 5,174,110 / 4,208,783 | 64 / 35 / 41 / 81 | 1037 / 1024 / 1025 / 1018 |
| 8 | 7,450,602 | 7,596,521 | 7,357,780 | 3,243,971 | 6,064,270 / 6,149,548 / 6,058,243 / 2,764,339 | 69 / 36 / 47 / 62 | 1358 / 1353 / 1368 / 852 |

#### Produce: 100 B, acks=all

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Wall rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,449,980 | 2,438,033 | 2,425,222 | 2,058,319 | 1,837,951 / 1,830,109 / 1,821,938 / 1,605,471 | 28 / 15 / 15 / 42 | 291 / 284 / 291 / 278 |
| 2 | 4,239,534 | 4,212,106 | 4,208,508 | 3,816,319 | 3,262,362 / 3,222,305 / 3,215,406 / 2,984,805 | 48 / 26 / 26 / 77 | 608 / 634 / 635 / 606 |
| 4 | 6,148,829 | 5,885,647 | 6,061,170 | 4,545,788 | 4,884,031 / 4,609,996 / 4,792,234 / 3,766,497 | 63 / 33 / 38 / 81 | 1063 / 1053 / 1052 / 1007 |
| 8 | 6,732,027 | 6,716,692 | 6,662,212 | 2,256,648 | 5,606,740 / 5,554,078 / 5,553,480 / 2,068,592 | 68 / 35 / 46 / 53 | 1372 / 1365 / 1369 / 634 |

#### Produce: 1024 B, acks=1

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Wall rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 465,766 | 469,153 | 466,418 | 317,410 | 392,124 / 394,684 / 393,112 / 280,827 | 52 / 29 / 30 / 37 | 231 / 236 / 234 / 198 |
| 2 | 854,706 | 858,928 | 862,908 | 314,676 | 722,080 / 724,743 / 727,271 / 294,266 | 91 / 49 / 52 / 41 | 500 / 498 / 508 / 234 |
| 4 | 1,349,153 | 1,361,330 | 1,376,050 | 365,346 | 1,147,383 / 1,159,883 / 1,170,527 / 346,434 | 131 / 57 / 90 / 55 | 873 / 896 / 894 / 313 |
| 8 | 1,672,240 | 1,542,017 | 1,670,023 | 402,194 | 1,444,782 / 1,357,623 / 1,432,942 / 387,388 | 146 / 61 / 116 / 73 | 1323 / 1375 / 1307 / 433 |

#### Produce: 1024 B, acks=all

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Wall rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 456,413 | 452,386 | 463,499 | 343,761 | 385,730 / 382,087 / 389,845 / 301,254 | 54 / 30 / 30 / 47 | 245 / 246 / 247 / 219 |
| 2 | 839,367 | 812,172 | 838,313 | 589,624 | 710,864 / 680,688 / 710,034 / 522,346 | 94 / 49 / 52 / 76 | 538 / 530 / 543 / 469 |
| 4 | 1,320,170 | 1,308,388 | 1,327,709 | 329,847 | 1,129,820 / 1,114,542 / 1,132,109 / 313,272 | 133 / 57 / 90 / 48 | 930 / 912 / 924 / 287 |
| 8 | 1,570,943 | 1,471,666 | 1,600,731 | 523,418 | 1,381,132 / 1,298,049 / 1,393,286 / 497,873 | 141 / 61 / 114 / 94 | 1347 / 1398 / 1341 / 608 |

#### Consume: 100 B, acks=1

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Fetch rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6,952,491 | 6,637,168 | 6,841,505 | 6,696,429 | 8,474,576 / 7,989,348 / 8,321,775 / 8,130,081 | 3 / 2 / 2 / 9 | 225 / 225 / 177 / 183 |
| 2 | 11,455,913 | 11,484,305 | 11,533,687 | 11,566,719 | 13,559,478 / 13,607,559 / 13,691,818 / 13,754,598 | 4 / 4 / 4 / 12 | 479 / 485 / 378 / 377 |
| 4 | 14,276,152 | 14,036,537 | 14,369,834 | 14,273,492 | 16,105,668 / 15,787,135 / 16,216,212 / 16,111,934 | 7 / 6 / 6 / 17 | 949 / 938 / 802 / 830 |
| 8 | 14,583,480 | 14,633,521 | 14,305,556 | 14,573,900 | 15,897,834 / 15,909,125 / 15,603,981 / 15,934,791 | 8 / 8 / 8 / 14 | 1307 / 1317 / 1189 / 1169 |

#### Consume: 100 B, acks=all

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Fetch rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 7,050,529 | 6,976,744 | 6,968,641 | 6,810,443 | 8,595,989 / 8,450,704 / 8,474,576 / 8,298,755 | 3 / 2 / 2 / 5 | 216 / 219 / 175 / 183 |
| 2 | 11,529,771 | 11,690,345 | 11,157,796 | 11,204,492 | 13,648,355 / 13,889,559 / 13,172,592 / 13,325,934 | 4 / 4 / 4 / 7 | 465 / 456 / 381 / 401 |
| 4 | 14,232,852 | 14,230,456 | 14,312,942 | 14,652,931 | 16,022,835 / 16,047,959 / 16,104,010 / 16,612,388 | 7 / 6 / 6 / 11 | 945 / 910 / 782 / 757 |
| 8 | 13,959,696 | 14,278,995 | 14,598,059 | 14,789,263 | 15,184,602 / 15,557,891 / 15,964,450 / 16,266,381 | 9 / 8 / 8 / 14 | 1311 / 1310 / 1192 / 1143 |

#### Consume: 1024 B, acks=1

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Fetch rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,677,852 | 1,629,992 | 1,644,737 | 1,596,169 | 1,919,386 / 1,858,736 / 1,890,359 / 1,828,154 | 6 / 6 / 5 / 9 | 179 / 185 / 150 / 171 |
| 2 | 2,722,400 | 2,714,650 | 2,723,529 | 2,723,921 | 3,062,164 / 3,048,894 / 3,059,224 / 3,074,647 | 11 / 11 / 10 / 15 | 372 / 363 / 310 / 344 |
| 4 | 3,542,681 | 3,555,508 | 3,501,221 | 3,500,842 | 3,861,183 / 3,880,618 / 3,823,353 / 3,822,039 | 17 / 18 / 15 / 24 | 734 / 731 / 663 / 730 |
| 8 | 3,610,740 | 3,574,765 | 3,628,389 | 3,628,836 | 3,851,574 / 3,809,006 / 3,888,505 / 3,883,458 | 22 / 22 / 20 / 31 | 1220 / 1209 / 1135 / 1196 |

#### Consume: 1024 B, acks=all

| N | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Kafka rec/s | Fetch rec/s (4s / 1s / Jocko / Kafka) | Broker CPU% (4s / 1s / Jocko / Kafka) | Load-gen CPU% (4s / 1s / Jocko / Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,702,128 | 1,702,128 | 1,687,764 | 1,655,629 | 1,964,637 / 1,964,637 / 1,939,864 / 1,902,950 | 7 / 6 / 6 / 9 | 180 / 182 / 151 / 168 |
| 2 | 2,747,507 | 2,664,891 | 2,714,625 | 2,689,100 | 3,098,641 / 2,998,502 / 3,053,435 / 3,030,331 | 11 / 10 / 10 / 16 | 376 / 373 / 311 / 347 |
| 4 | 3,588,493 | 3,542,736 | 3,545,887 | 3,501,147 | 3,921,086 / 3,871,348 / 3,883,426 / 3,831,568 | 17 / 17 / 15 / 23 | 751 / 717 / 652 / 715 |
| 8 | 3,553,592 | 3,559,936 | 3,670,973 | 3,539,000 | 3,783,940 / 3,791,973 / 3,929,102 / 3,776,276 | 21 / 21 / 20 / 30 | 1223 / 1202 / 1144 / 1228 |

#### N=16 Scaling Check (Nomak 4-Shard vs 1-Shard vs Jocko)

To test beyond `N=8` (matching the 16-partition topic geometry), we also ran
`N=16` (`100 B`: `6,000,000` records/client; `1024 B`: `1,000,000` records/client
so a single repeat + warmup fits inside the 30.5 GiB `tmpfs` ceiling; 3 repeats,
same CCD pinning):

| Phase | Size | acks | Nomak 4-shard rec/s | Nomak 1-shard rec/s | Jocko rec/s | Wall rec/s (4s / 1s / Jocko) | Broker CPU% (4s / 1s / Jocko) | Load-gen CPU% (4s / 1s / Jocko) |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| produce | 100 B | 1 | 7,178,885 | 7,159,582 | 7,289,923 | 6,005,617 / 6,038,703 / 6,081,227 | 68 / 37 / 47 | 1500 / 1514 / 1512 |
| produce | 100 B | all | 6,684,257 | 6,685,312 | 6,702,123 | 5,718,468 / 5,705,454 / 5,693,413 | 66 / 36 / 44 | 1512 / 1511 / 1512 |
| produce | 1024 B | 1 | 1,184,057 | 1,146,054 | 1,225,380 | 999,452 / 979,047 / 1,033,190 | 98 / 48 / 75 | 1501 / 1507 / 1486 |
| produce | 1024 B | all | 1,075,346 | 1,056,812 | 1,106,444 | 926,773 / 909,912 / 944,764 | 90 / 46 / 66 | 1513 / 1515 / 1509 |
| consume | 100 B | 1 | 13,863,614 | 13,499,907 | 13,887,923 | 10,099,008 / 9,956,705 / 9,467,414 | 8 / 8 / 8 | 1487 / 1486 / 1420 |
| consume | 100 B | all | 13,997,707 | 13,715,810 | 13,968,822 | 10,009,882 / 9,938,300 / 9,530,346 | 9 / 8 / 9 | 1478 / 1480 / 1414 |
| consume | 1024 B | 1 | 2,964,556 | 3,017,928 | 2,969,714 | 2,032,558 / 2,045,627 / 1,896,146 | 18 / 17 / 16 | 1440 / 1427 / 1402 |
| consume | 1024 B | all | 2,977,510 | 2,944,619 | 2,915,388 | 2,042,099 / 2,024,687 / 1,878,041 | 17 / 16 / 16 | 1435 / 1438 / 1406 |

#### Key Multi-Core Takeaways

- **Multi-core closes and overtakes the `N=8, 1024 B` produce gap:** At `1024 B, acks=1, N=8`, Nomak 4-shard reaches **1,672,240 rec/s** (`1,444,782` wall rec/s, `146%` broker CPU) — **+8.4% over Nomak 1-shard** (`1,542,017` rec/s at `61%` CPU), slightly ahead of **Jocko** (`1,670,023` rec/s, `1,432,942` wall rec/s), and **4.16× Apache Kafka 4.0.2** (`402,194` rec/s). At `1024 B, acks=all, N=8`, Nomak 4-shard reaches **1,570,943 rec/s** (**+6.7% over 1-shard** `1,471,666`) while still executing batched per-partition `fdatasync` syscalls.
- **Zero single-shard regression:** Default `--shards 1` matches the Round 3 single-shard baseline across produce and consume (`100 B acks=1 N=8`: `7,596,521` vs `7,437,097`; `1024 B acks=1 N=8` consume: `3,574,765` vs `3,574,510`).
- **Zero-copy cross-shard `sendfile` keeps consume parity:** Sharing reference-counted segment FDs (`std.sync.Shared<std.os.Fd>`) across shards eliminates `pread` + userspace copies on cross-shard `Fetch` (earlier `pread` cross-shard prototypes regressed `1024 B N=8` consume to `~2.0M rec/s` at `200%+` broker CPU; with `Shared<Fd>` `sendfile`, Nomak 4-shard reaches **3,610,740 rec/s** at `22%` broker CPU on `1024 B acks=1 N=8` and **14,583,480 rec/s** at `8%` broker CPU on `100 B acks=1 N=8`).
- **`N=16` is client-CCD-bound:** Sixteen JVM client processes saturate all 16 logical CPUs on CCD 1 (`1,420–1,515%` CPU out of `1,600%`), reducing throughput below `N=8` for all three brokers; Nomak 4-shard remains ahead of 1-shard on `1024 B` produce (`+3.3%` at `acks=1`, `+1.8%` at `acks=all`) and `100 B` consume (`+2.1–2.7%`).

### Two-Machine Split Benchmarking & 1 GbE Wire Bottleneck

`bench/run_multi.py` supports split two-machine runs via `bench/compose.split.yml`:
- `--broker-only` publishes one broker (`nomak-multi`, `nomak-single`, `jocko`, or `kafka`) on `${BROKER_BIND_IP}:${BROKER_PORT}` with `--advertised-host <LAN_IP>` and optionally samples broker container cgroup CPU to `--broker-cpu-out <path>`.
- `--client-only --bootstrap <LAN_IP>:<PORT> --system-label <label>` runs `loadgen` with `network_mode: host` (avoiding Docker bridge NAT overhead) using the exact same stock Kafka 4.0.2 perf tools and matrix.

**Measured network ceiling on the two-machine testbed (desktop `192.168.4.106` / Tailscale `100.78.70.17` ↔ homelab server `192.168.4.32` / Tailscale `100.99.110.105`):**
- Both NICs are **1000 Mb/s (1 GbE) full duplex** on `192.168.4.0/24` with `0.09–0.10 ms` RTT.
- Direct LAN `iperf3 -P 4`: **939 / 932 Mbps** (server→desktop) and **943 / 941 Mbps** (desktop→server), i.e. **~117 MB/s** line ceiling (note: desktop `ufw` blocks inbound traffic on `enp13s0` unless the broker port is explicitly allowed).
- Tailscale direct peer-to-peer `iperf3 -P 4`: **733 / 722 Mbps** (server→desktop) and **887 / 884 Mbps** (desktop→server), i.e. **~90–110 MB/s**.
- **Implication:** At 1 GbE (`~117 MB/s`), cross-machine load generation is **wire-capped at ~1.0–1.1M rec/s (100 B)** and **~0.11M rec/s (1024 B)** — far below single-machine loopback throughput (**7.60M rec/s** at 100 B and **1.67M rec/s** at 1024 B). A 10 GbE (or faster) link is required before two-machine runs can saturate multi-core Nomak instead of the NIC.

### Previous Single-Shard Multi-Client Baseline (2026-12-31, Round 3)

The tables below preserve the earlier 3-way single-shard baseline before multi-core sharding:

#### Produce: 100 B, acks=1

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak wall rec/s | Jocko wall rec/s | Kafka wall rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,532,714 | 2,502,085 | 2,315,708 | 1,882,493 | 1,869,296 | 1,752,687 | 16 / 16 / 67 | 264 / 262 / 270 |
| 2 | 4,447,010 | 4,457,674 | 3,906,999 | 3,367,049 | 3,356,312 | 3,031,690 | 26 / 28 / 74 | 577 / 563 / 551 |
| 4 | 6,609,871 | 6,559,170 | 5,412,022 | 5,157,615 | 5,153,093 | 4,401,900 | 35 / 41 / 86 | 1012 / 1026 / 1017 |
| 8 | 7,437,097 | 7,511,912 | 2,387,922 | 5,993,766 | 6,076,765 | 2,141,079 | 37 / 48 / 48 | 1348 / 1360 / 594 |

#### Produce: 100 B, acks=all

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak wall rec/s | Jocko wall rec/s | Kafka wall rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,443,992 | 2,445,984 | 2,314,815 | 1,833,028 | 1,832,045 | 1,752,996 | 16 / 15 / 52 | 295 / 292 / 288 |
| 2 | 4,186,305 | 4,217,926 | 3,870,013 | 3,212,049 | 3,229,081 | 3,001,776 | 26 / 27 / 82 | 643 / 623 / 598 |
| 4 | 5,887,509 | 6,032,614 | 5,218,754 | 4,700,283 | 4,778,303 | 4,271,399 | 33 / 39 / 98 | 1064 / 1049 / 1055 |
| 8 | 6,663,305 | 6,680,902 | 3,009,953 | 5,574,634 | 5,561,040 | 2,736,175 | 36 / 46 / 61 | 1361 / 1379 / 874 |

#### Produce: 1024 B, acks=1

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak wall rec/s | Jocko wall rec/s | Kafka wall rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 469,484 | 470,367 | 409,836 | 394,603 | 394,957 | 350,637 | 30 / 30 / 59 | 233 / 230 / 230 |
| 2 | 865,146 | 859,154 | 394,599 | 728,906 | 718,431 | 362,799 | 50 / 52 / 52 | 497 / 493 / 293 |
| 4 | 1,345,713 | 1,356,429 | 229,487 | 1,143,297 | 1,152,722 | 222,551 | 58 / 90 / 36 | 893 / 890 / 195 |
| 8 | 1,563,205 | 1,683,318 | 301,135 | 1,378,237 | 1,454,402 | 292,203 | 60 / 120 / 58 | 1383 / 1320 / 320 |

#### Produce: 1024 B, acks=all

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak wall rec/s | Jocko wall rec/s | Kafka wall rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 464,468 | 461,680 | 275,103 | 391,563 | 389,231 | 246,911 | 30 / 29 / 33 | 243 / 249 / 198 |
| 2 | 838,760 | 841,574 | 254,226 | 709,766 | 712,451 | 240,794 | 50 / 52 / 41 | 548 / 537 / 205 |
| 4 | 1,328,495 | 1,325,044 | 250,808 | 1,108,227 | 1,114,609 | 241,785 | 57 / 86 / 44 | 895 / 905 / 231 |
| 8 | 1,478,862 | 1,604,839 | 388,721 | 1,292,363 | 1,402,712 | 374,033 | 60 / 115 / 75 | 1385 / 1338 / 425 |

#### Consume: 100 B, acks=1

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak fetch rec/s | Jocko fetch rec/s | Kafka fetch rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6,976,744 | 6,849,315 | 6,550,218 | 8,510,638 | 8,287,293 | 8,086,253 | 2 / 2 / 9 | 224 / 178 / 173 |
| 2 | 11,430,324 | 11,421,258 | 11,257,283 | 13,524,256 | 13,522,906 | 13,333,481 | 4 / 4 / 11 | 487 / 381 / 402 |
| 4 | 13,984,107 | 14,332,529 | 14,365,351 | 15,725,500 | 16,160,438 | 16,233,975 | 6 / 7 / 18 | 937 / 784 / 762 |
| 8 | 14,117,724 | 14,879,319 | 14,526,680 | 15,386,587 | 16,274,597 | 15,924,807 | 8 / 8 / 17 | 1306 / 1190 / 1176 |

#### Consume: 100 B, acks=all

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak fetch rec/s | Jocko fetch rec/s | Kafka fetch rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6,726,457 | 6,936,416 | 6,696,429 | 8,130,081 | 8,415,147 | 8,141,113 | 2 / 2 / 5 | 217 / 173 / 182 |
| 2 | 11,461,579 | 11,375,430 | 11,472,286 | 13,575,286 | 13,463,107 | 13,690,927 | 4 / 4 / 8 | 479 / 380 / 391 |
| 4 | 13,920,550 | 14,261,060 | 14,350,879 | 15,657,116 | 16,070,520 | 16,248,171 | 6 / 7 / 11 | 923 / 758 / 790 |
| 8 | 13,625,322 | 14,296,918 | 13,945,929 | 14,801,194 | 15,633,174 | 15,217,319 | 9 / 8 / 15 | 1304 / 1167 / 1117 |

#### Consume: 1024 B, acks=1

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak fetch rec/s | Jocko fetch rec/s | Kafka fetch rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,654,260 | 1,715,266 | 1,627,339 | 1,902,950 | 1,970,443 | 1,867,414 | 6 / 5 / 10 | 180 / 151 / 166 |
| 2 | 2,709,490 | 2,649,908 | 2,668,589 | 3,043,522 | 2,971,809 | 3,005,413 | 11 / 9 / 17 | 363 / 304 / 329 |
| 4 | 3,429,839 | 3,524,975 | 3,463,018 | 3,736,719 | 3,851,452 | 3,782,427 | 18 / 16 / 33 | 725 / 658 / 727 |
| 8 | 3,574,510 | 3,647,613 | 3,529,809 | 3,818,009 | 3,898,534 | 3,764,750 | 22 / 21 / 33 | 1230 / 1137 / 1232 |

#### Consume: 1024 B, acks=all

| N | Nomak rec/s | Jocko rec/s | Kafka rec/s | Nomak fetch rec/s | Jocko fetch rec/s | Kafka fetch rec/s | Broker CPU% (Nomak/Jocko/Kafka) | Load-gen CPU% (Nomak/Jocko/Kafka) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,665,279 | 1,710,864 | 1,643,385 | 1,904,762 | 1,968,504 | 1,886,792 | 6 / 6 / 9 | 190 / 153 / 171 |
| 2 | 2,772,164 | 2,771,043 | 2,716,852 | 3,122,791 | 3,122,568 | 3,071,398 | 10 / 9 / 15 | 361 / 306 / 338 |
| 4 | 3,564,566 | 3,545,480 | 3,474,190 | 3,893,478 | 3,871,490 | 3,786,944 | 17 / 16 / 25 | 703 / 628 / 757 |
| 8 | 3,557,949 | 3,619,954 | 3,575,180 | 3,794,041 | 3,870,202 | 3,819,029 | 22 / 21 / 33 | 1222 / 1150 / 1243 |

Consume aggregate wall-clock throughput (total records read by all consumers /
first-start-to-last-finish span), median of 3, Nomak / Jocko / Kafka:

| Size | acks | N=1 | N=2 | N=4 | N=8 |
|---:|---|---|---|---|---|
| 100 B | 1 | 3,530,770 / 2,723,144 / 2,665,216 | 6,211,005 / 4,915,614 / 4,923,411 | 8,797,129 / 7,528,373 / 7,540,465 | 9,837,188 / 9,205,816 / 8,886,802 |
| 100 B | all | 3,485,634 / 2,724,623 / 2,694,004 | 6,200,156 / 4,938,907 / 4,952,704 | 8,739,027 / 7,504,846 / 7,543,218 | 9,620,358 / 9,103,632 / 8,976,092 |
| 1024 B | 1 | 977,353 / 797,998 / 779,000 | 1,693,096 / 1,388,091 / 1,381,354 | 2,382,372 / 2,106,335 / 2,091,202 | 2,718,856 / 2,550,113 / 2,473,064 |
| 1024 B | all | 985,179 / 798,160 / 786,609 | 1,725,074 / 1,419,729 / 1,407,607 | 2,448,679 / 2,124,410 / 2,108,623 | 2,707,606 / 2,534,087 / 2,509,622 |

### Which side saturates

- **Produce, Nomak and Jocko:** the load generators are the busiest side in
  every cell. At N=8 their combined CPU is about 1,320-1,385% (of 1,600%
  available on the client CCD). Nomak's single broker thread peaks at 60% of
  one core (1024 B, N=8); Jocko's broker reaches 115-120%. Nomak and Jocko are
  within about 2.5% of each other through N=4. At N=8, 1024 B, Jocko is ahead:
  1,683,318 vs 1,563,205 rec/s at acks=1 (+7.7%) and 1,604,839 vs 1,478,862 at
  acks=all (+8.5%). At N=8, 100 B, they are within about 1%.
- **Produce, Kafka:** Kafka trails at every N and collapses at high N. At
  1024 B its aggregate throughput does not grow with N (for example 409,836 at
  N=1 and 301,135 at N=8, acks=1). Its clients slow down together, with average
  produce latency of 670-1,150 ms per client at N=8, 1024 B, while Kafka's
  broker CPU stays at 36-75% and its load generators at 195-425%. So neither
  side is CPU-saturated; the limit shows up as broker-side latency. Kafka's
  high-N produce repeats also vary widely (for example 1,994,200-3,314,672 at
  100 B, acks=1, N=8), so treat its medians as rough.
- **Consume:** all three brokers are close at every N, and throughput stops
  growing between N=4 and N=8 (100 B: about 14M rec/s summed; 1024 B: about
  3.5M). Broker CPU stays low (at most 33%), while load-generator CPU reaches
  about 1,100-1,300% at N=8, so the consumers are the busy side. At N=8, 100 B,
  Nomak is slightly behind Jocko (14,117,724 vs 14,879,319 at acks=1;
  13,625,322 vs 14,296,918 at acks=all).

## Core-limited benchmark (2027-01-01, broker capped at 1, 2 and 4 cores)

The multi-client runs above gave every broker a whole CCD (8 cores, 16
threads), and the load generators were the busy side. This run instead caps
the **broker** at 1, 2 or 4 physical cores and gives the load generators every
other CPU, so the broker's core count is the variable and the clients have
room to push it.

### Method

- **Broker caps (cpusets):** each cap is a set of physical cores on CCD 0
  together with their SMT siblings, so a cap of N cores allows up to N x 200%
  CPU (100% = one logical CPU):
  - cap 1: CPUs `0,16`
  - cap 2: CPUs `0-1,16-17`
  - cap 4: CPUs `0-3,16-19`
- **Load generators:** `--client-cpus rest` pins them to every online CPU
  outside the broker cpuset: 30 logical CPUs at cap 1, 28 at cap 2, 24 at
  cap 4.
- **Runs:** 11 runs, all exited 0. At each cap: Nomak `--shards 1`, Jocko,
  and Apache Kafka 4.0.2; plus Nomak `--shards 2` at cap 2 and
  `--shards 4` at cap 4. There is no cap-1 sharded Nomak run, because one
  core cannot show sharding.
- **Workload:** same as the multi-client preset. N=8 stock Kafka 4.0.2 perf
  clients, 16 partitions, RF=1, 6,000,000 records per producer at 100 B and
  2,000,000 at 1024 B, 200,000 warmup records, `batch.size=16384`,
  `compression.type=none`, linger left at the tool default. Produce and
  consume, 100 B and 1024 B, acks=1 and acks=all, median of 3 repeats.
- **CPU measurement:** broker and load-generator CPU come from cgroup
  `cpu.stat`, sampled every 0.25 s. *avg* is usage over the whole run.
  *peak* is the highest usage over any sliding window of at least 1 s, which
  catches a broker that saturates during the steady part of a run even when
  startup and shutdown pull the average down.
- **Bound labels:**
  - **broker-bound**: broker peak is near its ceiling. The ceiling is ~100%
    for single-threaded Nomak `--shards 1`, and cap x 200% for everything
    else (Jocko, Kafka, sharded Nomak).
  - **client-bound**: broker peak is clearly under its ceiling. For Nomak and
    Jocko the load generators are busy (avg ~1,600-2,100%).
  - **latency-bound** (Kafka produce only): broker peak is under its ceiling,
    but the load generators are not busy either (avg ~250-1,700%). Producers
    sit in 180-1,100 ms average latency, the same pattern as the multi-client
    section.
- **Why this setup:** a first pass (v1) kept the load generators on the other
  CCD only (16 logical CPUs). At cap 1 the broker reached only 36-60% CPU
  while the load generators sat around 1,350%, so that pass measured the
  clients, not the broker. v1 is not reported as scaling data. Giving the
  load generators every remaining CPU is what let the cap-1 brokers reach
  their ceilings on 1024 B produce.
- **Host:** AMD Ryzen 9 7950X, 16 cores / 32 threads, 61 GiB RAM, tmpfs data
  directories. Nomak built from `72cca10` plus the harness changes in this
  PR (`results.json` records `72cca10...-dirty` for that reason). The
  desktop was in normal use; 1-minute load average before cells was about
  6-25, mostly the benchmark itself.
- **Command shape:** `BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --skip-build --broker-cpus <cpuset> --client-cpus rest --clients 8 --repeats 3 ...`

### Results

rec/s is the sum of per-client records/sec (same metric as the multi-client
tables). Spread is (max - min) / median across the 3 repeats. CPU figures are
medians of the 3 repeats.

#### Core-limited Produce: 1024 B, acks=1

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 1,744,087 | 77 | 96 | 96/100 | 1721 / 2790 | 2.8 | **broker-bound** |
| 1 | jocko | 2,115,830 | 121 | 187 | 187/200 | 1796 / 2825 | 0.5 | **broker-bound** |
| 1 | kafka | 422,919 | 75 | 129 | 129/200 | 414 / 2500 | 29.7 | latency-bound |
| 2 | nomak-s1 | 1,778,160 | 74 | 96 | 96/100 | 1748 / 2743 | 0.3 | **broker-bound** |
| 2 | nomak-s2 | 2,178,148 | 121 | 184 | 184/400 | 1756 / 2719 | 3.6 | client-bound |
| 2 | jocko | 2,168,460 | 152 | 259 | 259/400 | 1763 / 2739 | 2.5 | client-bound |
| 2 | kafka | 288,930 | 52 | 88 | 88/400 | 254 / 2414 | 171.3 | latency-bound |
| 4 | nomak-s1 | 1,746,714 | 71 | 96 | 96/100 | 1679 / 2363 | 0.9 | **broker-bound** |
| 4 | nomak-s4 | 2,148,765 | 186 | 322 | 322/800 | 1618 / 2354 | 1.9 | client-bound |
| 4 | jocko | 2,107,463 | 153 | 285 | 285/800 | 1608 / 2347 | 0.7 | client-bound |
| 4 | kafka | 396,336 | 79 | 158 | 158/800 | 364 / 2313 | 30.4 | latency-bound |

#### Core-limited Produce: 1024 B, acks=all

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 1,645,820 | 76 | 96 | 96/100 | 1753 / 2791 | 4.3 | **broker-bound** |
| 1 | jocko | 2,005,026 | 119 | 187 | 187/200 | 1856 / 2860 | 1.7 | **broker-bound** |
| 1 | kafka | 364,339 | 66 | 114 | 114/200 | 344 / 2463 | 19.3 | latency-bound |
| 2 | nomak-s1 | 1,685,433 | 74 | 96 | 96/100 | 1745 / 2738 | 1.4 | **broker-bound** |
| 2 | nomak-s2 | 2,079,654 | 120 | 184 | 184/400 | 1801 / 2762 | 0.9 | client-bound |
| 2 | jocko | 2,088,912 | 141 | 252 | 252/400 | 1816 / 2732 | 4.6 | client-bound |
| 2 | kafka | 314,018 | 63 | 96 | 96/400 | 321 / 2417 | 96.6 | latency-bound |
| 4 | nomak-s1 | 1,676,027 | 71 | 96 | 96/100 | 1680 / 2369 | 1.1 | **broker-bound** |
| 4 | nomak-s4 | 2,028,086 | 177 | 320 | 320/800 | 1673 / 2378 | 3.9 | client-bound |
| 4 | jocko | 1,982,050 | 149 | 283 | 283/800 | 1681 / 2363 | 1.3 | client-bound |
| 4 | kafka | 353,771 | 69 | 98 | 98/800 | 339 / 2095 | 36.3 | latency-bound |

#### Core-limited Produce: 100 B, acks=1

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 10,521,671 | 52 | 90 | 90/100 | 2041 / 2831 | 3.5 | client-bound (peak near ceiling) |
| 1 | jocko | 9,988,343 | 74 | 160 | 160/200 | 2069 / 2753 | 2.6 | client-bound |
| 1 | kafka | 4,126,735 | 113 | 160 | 160/200 | 1228 / 2650 | 20.4 | latency-bound |
| 2 | nomak-s1 | 10,312,944 | 51 | 87 | 87/100 | 2015 / 2710 | 1.3 | client-bound (peak near ceiling) |
| 2 | nomak-s2 | 10,303,416 | 80 | 156 | 156/400 | 2019 / 2733 | 0.8 | client-bound |
| 2 | jocko | 10,143,979 | 76 | 160 | 160/400 | 2026 / 2687 | 5.4 | client-bound |
| 2 | kafka | 4,935,499 | 128 | 228 | 228/400 | 1482 / 2512 | 26.0 | latency-bound |
| 4 | nomak-s1 | 9,607,387 | 47 | 91 | 91/100 | 1817 / 2364 | 3.3 | client-bound (peak near ceiling) |
| 4 | nomak-s4 | 9,838,448 | 98 | 226 | 226/800 | 1856 / 2343 | 1.1 | client-bound |
| 4 | jocko | 9,895,653 | 72 | 159 | 159/800 | 1842 / 2357 | 3.0 | client-bound |
| 4 | kafka | 6,102,238 | 165 | 277 | 277/800 | 1728 / 2295 | 35.7 | latency-bound |

#### Core-limited Produce: 100 B, acks=all

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 9,228,658 | 50 | 91 | 91/100 | 2138 / 2904 | 1.5 | client-bound (peak near ceiling) |
| 1 | jocko | 9,075,194 | 72 | 168 | 168/200 | 2092 / 2828 | 5.7 | client-bound |
| 1 | kafka | 2,425,854 | 58 | 87 | 87/200 | 819 / 2660 | 40.6 | latency-bound |
| 2 | nomak-s1 | 9,049,396 | 50 | 91 | 91/100 | 2043 / 2758 | 1.1 | client-bound (peak near ceiling) |
| 2 | nomak-s2 | 9,261,802 | 76 | 163 | 163/400 | 2029 / 2733 | 2.1 | client-bound |
| 2 | jocko | 9,312,098 | 72 | 170 | 170/400 | 2061 / 2727 | 4.5 | client-bound |
| 2 | kafka | 3,099,690 | 76 | 110 | 110/400 | 1055 / 2569 | 71.7 | latency-bound |
| 4 | nomak-s1 | 8,596,477 | 45 | 92 | 92/100 | 1819 / 2371 | 0.4 | client-bound (peak near ceiling) |
| 4 | nomak-s4 | 8,606,491 | 94 | 241 | 241/800 | 1855 / 2359 | 2.2 | client-bound |
| 4 | jocko | 8,448,342 | 65 | 177 | 177/800 | 1852 / 2356 | 2.2 | client-bound |
| 4 | kafka | 3,169,803 | 83 | 125 | 125/800 | 1044 / 2314 | 67.5 | latency-bound |

#### Core-limited Consume: 1024 B, acks=1

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 4,163,685 | 41 | 68 | 68/100 | 1368 / 2156 | 5.9 | client-bound |
| 1 | jocko | 4,254,367 | 39 | 70 | 70/200 | 1256 / 2155 | 2.0 | client-bound |
| 1 | kafka | 4,138,024 | 64 | 114 | 114/200 | 1398 / 2260 | 1.0 | client-bound |
| 2 | nomak-s1 | 4,247,007 | 39 | 67 | 67/100 | 1357 / 2120 | 0.9 | client-bound |
| 2 | nomak-s2 | 4,282,022 | 43 | 74 | 74/400 | 1345 / 2006 | 1.5 | client-bound |
| 2 | jocko | 4,236,065 | 40 | 74 | 74/400 | 1267 / 2114 | 1.2 | client-bound |
| 2 | kafka | 4,197,495 | 64 | 119 | 119/400 | 1508 / 2361 | 0.8 | client-bound |
| 4 | nomak-s1 | 4,223,472 | 38 | 63 | 63/100 | 1309 / 1965 | 6.5 | client-bound |
| 4 | nomak-s4 | 4,280,342 | 41 | 68 | 68/800 | 1357 / 1960 | 1.2 | client-bound |
| 4 | jocko | 4,298,484 | 37 | 68 | 68/800 | 1230 / 1995 | 7.3 | client-bound |
| 4 | kafka | 4,169,767 | 52 | 98 | 98/800 | 1464 / 2214 | 0.4 | client-bound |

#### Core-limited Consume: 1024 B, acks=all

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 3,836,011 | 40 | 66 | 66/100 | 1337 / 2241 | 2.8 | client-bound |
| 1 | jocko | 4,246,755 | 41 | 73 | 73/200 | 1258 / 2081 | 0.9 | client-bound |
| 1 | kafka | 4,180,400 | 66 | 126 | 126/200 | 1407 / 2291 | 2.4 | client-bound |
| 2 | nomak-s1 | 4,229,800 | 39 | 67 | 67/100 | 1322 / 2362 | 0.6 | client-bound |
| 2 | nomak-s2 | 4,179,751 | 43 | 72 | 72/400 | 1360 / 2193 | 3.4 | client-bound |
| 2 | jocko | 4,207,644 | 42 | 76 | 76/400 | 1268 / 2209 | 0.1 | client-bound |
| 2 | kafka | 4,152,127 | 67 | 123 | 123/400 | 1519 / 2366 | 2.8 | client-bound |
| 4 | nomak-s1 | 4,317,045 | 34 | 61 | 61/100 | 1241 / 1968 | 3.4 | client-bound |
| 4 | nomak-s4 | 4,188,409 | 41 | 69 | 69/800 | 1343 / 1975 | 3.7 | client-bound |
| 4 | jocko | 4,147,886 | 38 | 68 | 68/800 | 1238 / 1969 | 3.6 | client-bound |
| 4 | kafka | 4,228,524 | 55 | 106 | 106/800 | 1437 / 2143 | 1.5 | client-bound |

#### Core-limited Consume: 100 B, acks=1

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 18,619,110 | 16 | 30 | 30/100 | 1725 / 2443 | 5.5 | client-bound |
| 1 | jocko | 19,025,449 | 16 | 35 | 35/200 | 1505 / 2379 | 1.1 | client-bound |
| 1 | kafka | 18,177,565 | 54 | 113 | 113/200 | 1461 / 2487 | 38.5 | client-bound |
| 2 | nomak-s1 | 18,439,257 | 15 | 29 | 29/100 | 1706 / 2368 | 3.7 | client-bound |
| 2 | nomak-s2 | 18,617,350 | 16 | 30 | 30/400 | 1716 / 2461 | 3.7 | client-bound |
| 2 | jocko | 18,890,300 | 15 | 32 | 32/400 | 1507 / 2452 | 3.0 | client-bound |
| 2 | kafka | 18,479,617 | 47 | 89 | 89/400 | 1514 / 2482 | 36.8 | client-bound |
| 4 | nomak-s1 | 18,109,680 | 14 | 27 | 27/100 | 1654 / 2239 | 6.1 | client-bound |
| 4 | nomak-s4 | 17,904,929 | 15 | 28 | 28/800 | 1665 / 2249 | 2.5 | client-bound |
| 4 | jocko | 18,624,863 | 14 | 30 | 30/800 | 1428 / 2233 | 1.1 | client-bound |
| 4 | kafka | 17,742,239 | 39 | 80 | 80/800 | 1456 / 2323 | 32.9 | client-bound |

#### Core-limited Consume: 100 B, acks=all

| Cap | System | Median rec/s | Broker avg CPU% | Broker peak CPU% | Peak / ceiling | Load-gen CPU% (avg / peak) | Spread % | Bound |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | nomak-s1 | 18,673,284 | 16 | 31 | 31/100 | 1680 / 2434 | 2.3 | client-bound |
| 1 | jocko | 18,790,074 | 16 | 33 | 33/200 | 1484 / 2406 | 0.6 | client-bound |
| 1 | kafka | 18,402,204 | 27 | 59 | 59/200 | 1464 / 2405 | 3.5 | client-bound |
| 2 | nomak-s1 | 18,464,836 | 15 | 30 | 30/100 | 1687 / 2403 | 2.8 | client-bound |
| 2 | nomak-s2 | 19,280,824 | 16 | 32 | 32/400 | 1702 / 2416 | 4.7 | client-bound |
| 2 | jocko | 19,229,278 | 15 | 32 | 32/400 | 1485 / 2408 | 0.7 | client-bound |
| 2 | kafka | 19,470,310 | 26 | 54 | 54/400 | 1458 / 2455 | 2.7 | client-bound |
| 4 | nomak-s1 | 18,405,571 | 14 | 27 | 27/100 | 1648 / 2246 | 2.8 | client-bound |
| 4 | nomak-s4 | 18,378,068 | 15 | 28 | 28/800 | 1619 / 2219 | 6.2 | client-bound |
| 4 | jocko | 18,237,277 | 13 | 27 | 27/800 | 1460 / 2269 | 1.9 | client-bound |
| 4 | kafka | 18,243,689 | 22 | 47 | 47/800 | 1413 / 2315 | 2.0 | client-bound |

### Read

- **1024 B produce is the only workload where the broker cap binds, and only
  at 1 core.** At cap 1, Nomak 1-shard peaks at 96% of its single thread and
  Jocko at 187% of its 200% ceiling. Nomak 1-shard reaches 1,744,087 rec/s at
  acks=1, 18% behind Jocko (2,115,830). At acks=all it is 1,645,820 vs
  2,005,026 (18% behind). One Nomak thread does less 1024 B produce work per
  core than Jocko spread over a core's two SMT threads.
- **Sharding recovers that gap, then plateaus.** At cap 2, Nomak 2-shard does
  2,178,148 rec/s at acks=1, **+22% over Nomak 1-shard** at the same cap
  (1,778,160) and level with Jocko (2,168,460). At cap 4, Nomak 4-shard does
  2,148,765, **+23% over 1-shard** (1,746,714) and 2% over Jocko (2,107,463).
  acks=all shows the same shape: +23% over 1-shard at cap 2 and +21% at cap 4.
- **The plateau is the Java clients, not the cores.** From cap 2 to cap 4,
  Nomak 2/4-shard and Jocko stay at about 2.0-2.2M rec/s on 1024 B produce
  while their broker peaks stay far under the ceiling (Nomak 4-shard 322% of
  800%, Jocko 285% of 800%). Nomak 1-shard stays at ~1.75M at every cap with
  its thread at 96%. So past 2 cores, more broker cores buy nothing on this
  host with 8 stock Java producers; the producers top out around 2.1M rec/s.
- **100 B produce does not scale with cores.** Nomak 1-shard, Nomak
  2/4-shard and Jocko are all within about 10% of each other at every cap
  (acks=1: 9.6-10.5M rec/s), and throughput drifts slightly down from cap 1 to
  cap 4 as the load generators lose CPUs (30 -> 24). Nomak 1-shard's thread
  peaks at 87-91%, close to its ceiling, but it matches the sharded runs and
  producer latency stays at 3-7 ms (vs 75-100 ms on 1024 B), so the clients
  set the rate. These rows are marked client-bound.
- **Consume is client-bound everywhere.** Broker peaks are at most 74% for
  Nomak and Jocko and 126% for Kafka, and no system changes with the cap.
  All systems land within a few percent of each other, except one outlier:
  Nomak 1-shard at cap 1, 1024 B, acks=all reads 3,836,011 rec/s, about 9%
  under Jocko, while the same Nomak 1-shard at caps 2 and 4 is level with
  Jocko. Treat that one cell as noise or a one-off, not a cap effect.
- **Kafka produce is latency-bound at every cap** and its repeats vary by
  19-171%, so its produce medians are rough. It does improve with cores on
  100 B acks=1 (4.1M -> 4.9M -> 6.1M rec/s), still well behind Nomak and
  Jocko.
- **Which comparisons are valid:**
  - Valid broker comparison: cap 1, 1024 B produce, where Nomak 1-shard and
    Jocko are both at their CPU ceiling.
  - Valid sharding comparison: Nomak 2/4-shard vs Nomak 1-shard at the same
    cap on 1024 B produce. It shows sharding lifts the single-thread limit,
    up to the client ceiling.
  - Not a core-scaling measurement: cap 2 vs cap 4 for Nomak sharded, Jocko,
    and every 100 B produce and consume row. Those are limited by the
    clients, so they say nothing about how the brokers scale past 2 cores.
    Measuring that needs faster or more efficient clients, or a second
    machine on a faster link than 1 GbE.

## Interpretation

- **Produce:** Nomak (Blood) leads both Jocko (Rust) and Apache Kafka 4.0.2
  (Java) across all four produce cells in the same three-way run:
  - `100 B acks=1`: **578,035 rec/s** (`0.55 ms` avg, `1 ms` p95) vs Jocko
    `563,380` (`+2.6%`) and Kafka `488,998` (`+18.2%`, `13.86 ms` avg).
  - `100 B acks=all`: **547,945 rec/s** (`0.34 ms` avg, `5 ms` p99) — recovering
    and beating both `6d0b7af` (`511,509`, `+7.1%`) and `aa62828` (`472,813`,
    `+15.9%`), ahead of Jocko `452,489` (`+21.1%`) and Kafka `421,941`
    (`+29.9%`).
  - `1024 B acks=1`: **289,017 rec/s** (`282.24 MB/s`, `2.30 ms` avg, `19 ms`
    p99) vs Jocko `287,770` and Kafka `64,809` (under host load).
  - `1024 B acks=all`: **281,690 rec/s** (`275.09 MB/s`, `+5.8%` over
    `aa62828`) vs Jocko `258,064` (`+9.2%`) and Kafka `217,155` (`+29.7%`).
  Key Round 2 wins: eliminating per-append `fcntl(F_GETFL)` syscalls via
  sequential `std.sys.Fs.write_all` on fresh/rolled partition segments,
  switching `acks=all` log durability syncs from `fsync` (`SyncMode.Stable`) to
  `fdatasync` (`SyncMode.Ordered`), aligning default `segment_max_bytes` to
  1 GiB (matching Kafka's `log.segment.bytes`), keeping connection `rx` buffers
  L1/L2-hot (64 KiB read chunks with 32 KiB compaction, draining until
  `WouldBlock`, reusing `dirty_sync`, batching `total_requests` atomic updates),
  and building the release binary with `--release --opt 3 --lto full`.
- **Consume:** Nomak continues to outpace Apache Kafka 4.0.2 across all four
  consume cells (`1.28–1.33M rec/s` steady-state at 100 B vs Kafka's
  `1.26–1.28M`, and `767–782 MB/s` steady-state at 1024 B vs Kafka's
  `707–717 MB/s`) and tracks closely behind Jocko (`1.34–1.35M` at 100 B,
  `811–839 MB/s` at 1024 B) in this run.

## Caveats

- **Single node, replication factor 1:** This measures a single broker's hot
  path, not multi-broker Raft/KRaft replication, failover, cross-rack traffic,
  or horizontal scaling. With one replica, `acks=all` only waits for the leader.
- **`tmpfs` storage and `fdatasync` semantics:** All three brokers run with
  `tmpfs` data directories, which removes physical disk I/O and real
  `fdatasync` latency. On `acks=1`, all three write to the OS page cache
  without per-batch sync (Nomak is launched without `--sync-on-append`,
  matching Jocko and Kafka's default `flush.messages = MAX`). On `acks=all`,
  Nomak's single-broker produce path still invokes `fdatasync`
  (`std.os.SyncMode.Ordered`) on modified partition `.log` files before sending
  any response bytes (coalescing syncs across pipelined `acks=all` frames
  drained in the same receive batch), whereas Jocko and Kafka rely on OS
  page-cache writes unless configured to flush every batch. On `tmpfs`,
  `fdatasync` does not hit physical storage (adding only syscall overhead); on
  real NVMe/SSD/HDD disks, throughput and latency will change
  substantially—especially for `acks=all`—unless all three brokers use
  identical flush settings.
- **Consumer latency percentiles are not reported:** `kafka-consumer-perf-test.sh`
  outputs throughput and rebalance/fetch timing only and does not measure
  per-record latency percentiles. Consume rows therefore show `-` for `Avg ms`,
  `p50 ms`, `p95 ms`, and `p99 ms` rather than fabricated values.
- **Rebalance overhead on short 200,000-record consume runs:** One-time group
  rebalance (`162–183 ms` across all three brokers once warm with `0 ms` initial
  rebalance delay, and longer on Kafka's first cold consumer group join while
  `__consumer_offsets` initializes) is comparable to the `150–275 ms` fetch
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
  in this run (host load average ~4.02–4.94):
  - 100 B `acks=1` produce ranged from `576k–612k` rec/s (Nomak), `538k–576k`
    (Jocko), and `475k–560k` (Kafka).
  - 100 B `acks=all` produce ranged from `445k–559k` rec/s (Nomak), `444k–546k`
    (Jocko), and `417k–485k` (Kafka).
  - 1024 B `acks=1` produce ranged from `269k–295k` rec/s (Nomak), `281k–289k`
    (Jocko), and `64k–166k` (Kafka, impacted by host load / GC pauses).
  - 1024 B `acks=all` produce ranged from `276k–289k` rec/s (Nomak),
    `256k–258k` (Jocko), and `181k–220k` (Kafka).
  - 1024 B steady-state fetch ranged from `782–835` MB/s (`acks=1`) and
    `744–776` MB/s (`acks=all`) for Nomak, `785–877` MB/s (`acks=1`) and
    `801–821` MB/s (`acks=all`) for Jocko, and `712–771` MB/s (`acks=1`) and
    `707–739` MB/s (`acks=all`) for Kafka.
  - Medians of three filter isolated outliers but do not eliminate host noise;
    run on an idle, dedicated host with more repeats for tighter bounds.
- **Compatibility suite perf checks are not benchmarks:** The 1,000-record
  `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` cases in
  `compat/kafka-cli/` are correctness checks only; no benchmark number comes
  from them.
