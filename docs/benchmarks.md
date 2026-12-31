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
