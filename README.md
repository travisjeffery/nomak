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
blood lint pkg/storage pkg/protocol pkg/broker app

# Run all unit tests, loopback TCP tests, verify.spec model checks, conformance checks, and property tests
blood test

# Run the CLI (runs the self-contained Milestone 1 commit log demo with no arguments)
blood run nomak.main

# Start the single-broker Kafka-compatible TCP server
blood run nomak.main -- serve --listen 127.0.0.1:9092 --data-dir /tmp/nomak-data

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
```

## Workspace Layout

```text
├── workspace.blood                 Blood workspace manifest (toolchain 0.0.22)
├── package.lock                    Pinned dependency lockfile (pkg/verify)
├── app/
│   ├── package.blood               CLI & broker binary package (entry: nomak.main)
│   └── src/
│       ├── main.blood              CLI entrypoint (demo, serve, info, append, read, range, truncate)
│       └── main_tests.blood        CLI and serve option/signal unit tests
└── pkg/
    ├── broker/
    │   ├── package.blood           Single-broker TCP server & topic manager (caps: [.Fs, .Net])
    │   └── src/
    │       ├── error.blood         Typed broker errors (InvalidConfig, Storage, Protocol, CorruptMetadata, Io)
    │       ├── config.blood        Broker & server configuration (listen/advertised addr, broker ID, data dir, auto-create)
    │       ├── metadata_store.blood Persistent JSON topic metadata, topic name validation, deterministic BLAKE3 UUIDv8
    │       ├── partition.blood     Linear Partition wrapping CommitLog with RecordBatch v2 offset index & recovery
    │       ├── broker.blood        Linear Broker state machine & dispatch for all 6 core Kafka APIs + KIP-511 fallback
    │       ├── server.blood        Non-blocking std.sys.Poll TCP reactor, fail-closed framing, ServerHandle shutdown
    │       ├── broker_tests.blood  Unit tests for all 6 APIs, KIP-511 fallback, error codes, and restart persistence
    │       ├── server_tests.blood  Real loopback TCP integration tests (e2e, pipelining, malformed peers, restart)
    │       └── broker_spec_tests.blood pkg/verify Spec.explore, verify.breaks, Spec.conform, and property tests
    ├── protocol/
    │   ├── package.blood           Pure Kafka wire protocol codec package (caps: [])
    │   └── src/
    │       ├── error.blood         Typed protocol errors (UnexpectedEof, FrameTooLarge, CrcMismatch, ...)
    │       ├── wire.blood          Big-endian primitives, varint/varlong, compact strings/arrays, UUID, TAG_BUFFER
    │       ├── frame.blood         Size-prefixed TCP frame codec (`[size: i32 BE][payload]`) with fail-closed cap
    │       ├── types.blood         ApiKey, ErrorCode, RequestHeader (v0–v2), ResponseHeader (v0–v1)
    │       ├── record_batch.blood  Kafka RecordBatch v2 + Record v2 framing with CRC-32C validation
    │       ├── api_versions.blood  ApiVersions (key 18, v0–v3 flexible + KIP-511 v0 fallback)
    │       ├── metadata.blood      Metadata (key 3, v0–v12 flexible + topic UUIDs)
    │       ├── produce.blood       Produce (key 0, v0–v9 flexible)
    │       ├── fetch.blood         Fetch (key 1, v4–v13 flexible + topic UUIDs)
    │       ├── list_offsets.blood  ListOffsets (key 2, v1–v7 flexible)
    │       ├── create_topics.blood CreateTopics (key 19, v2–v7 flexible + topic UUIDs)
    │       ├── dispatch.blood      Top-level request decode / response encode dispatch helpers
    │       ├── wire_tests.blood    Primitive, varint/zigzag, compact, nullable, and tagged-field unit tests
    │       ├── frame_tests.blood   Framing, partial chunk, oversized, and negative-length unit tests
    │       ├── record_batch_tests.blood RecordBatch v2 golden vector, CRC-32C tamper, and offset-patch tests
    │       ├── protocol_tests.blood Golden Kafka wire vectors and all 6 API request/response round-trip tests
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

## Roadmap

- [x] **M1 — Segmented commit log:** append-only segments, sparse offset index, CRC-32C framing, crash recovery with torn-tail truncation, suffix truncation, unit tests, and `verify.spec` model & conformance checks.
- [x] **M2 — Kafka binary wire protocol codec (`pkg/protocol`):** big-endian primitives, varints, compact strings/arrays, tagged fields, RecordBatch v2 with CRC-32C, fail-closed framing, and request/response codecs for core Kafka APIs (`ApiVersions`, `Metadata`, `Produce`, `Fetch`, `ListOffsets`, `CreateTopics`).
- [x] **M3 — Single-broker TCP server (`pkg/broker`):** non-blocking `std.sys.Poll` TCP server, persistent topic/partition management backed by `pkg/storage`, full 6-API request dispatch, `nomak serve` CLI, `pkg/verify` model/conformance/property checks, and end-to-end compatibility with standard Kafka clients (`franz-go`).
- [ ] **M4 — Multi-broker Raft clustering (`pkg/raft`):** replicated cluster metadata and partition leadership via Raft consensus with `pkg/verify` model-checked safety and liveness invariants.
