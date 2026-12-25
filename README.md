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

# Run static lints
blood lint

# Run all unit tests, verify.spec model checks, conformance checks, and property tests
blood test

# Run the CLI (runs the self-contained Milestone 1 commit log demo with no arguments)
blood run nomak.main

# Run CLI commands against an on-disk commit log directory
blood run nomak.main -- append /tmp/nomak-demo "hello nomak"
blood run nomak.main -- info /tmp/nomak-demo
blood run nomak.main -- read /tmp/nomak-demo 0
blood run nomak.main -- range /tmp/nomak-demo 0 10
blood run nomak.main -- truncate /tmp/nomak-demo 0

# Build a native executable
blood build nomak.main -o ./nomak
./nomak help
```

## Workspace Layout

```text
├── workspace.blood                 Blood workspace manifest (toolchain 0.0.22)
├── package.lock                    Pinned dependency lockfile (pkg/verify)
├── app/
│   ├── package.blood               CLI & broker binary package (entry: nomak.main)
│   └── src/
│       ├── main.blood              CLI entrypoint (demo, info, append, read, range, truncate)
│       └── main_tests.blood        CLI unit tests
└── pkg/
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

## Roadmap

- [x] **M1 — Segmented commit log:** append-only segments, sparse offset index, CRC-32C framing, crash recovery with torn-tail truncation, suffix truncation, unit tests, and `verify.spec` model & conformance checks.
- [ ] **M2 — Kafka binary wire protocol codec (`pkg/protocol`):** big-endian primitives, varints, compact strings/arrays, tagged fields, and request/response framing for core Kafka APIs (`ApiVersions`, `Metadata`, `Produce`, `Fetch`, `ListOffsets`, `CreateTopics`).
- [ ] **M3 — Single-broker TCP server (`pkg/broker`):** async TCP server, topic/partition management backed by `pkg/storage`, and end-to-end compatibility with standard Kafka clients (`kcat`, `franz-go`, `sarama`).
- [ ] **M4 — Multi-broker Raft clustering (`pkg/raft`):** replicated cluster metadata and partition leadership via Raft consensus with `pkg/verify` model-checked safety and liveness invariants.
