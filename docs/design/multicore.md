# Multi-Core Broker Design (`--shards`)

## Problem & Motivation

Today `nomak` executes all broker TCP I/O, Kafka wire framing, CRC-32C validation,
commit-log appends, `fdatasync` calls, zero-copy `sendfile` fetches, metadata
mutations, and consumer-group coordination on a single `std.sys.Poll` event loop
(`pkg/broker/src/server.blood`) with linear ownership of `Broker`.

In multi-client scaling benchmarks (`bench/run_multi.py`, `docs/benchmarks.md`)
at `N=8` parallel producers writing `1024 B` records to a 16-partition topic,
single-threaded `nomak` peaked at ~60% of one core while Jocko used ~115–120% CPU
across multiple cores and finished ~8% faster (`1,683k` vs `1,563k` rec/s at
`acks=1`; `1,605k` vs `1,479k` rec/s at `acks=all`). Even before hitting 100%
average CPU on one core, concurrent bursts from 8 clients queue behind one reactor
thread for TCP `recv`, CRC-32C, `write_all`, and `fdatasync`.

Blood `v0.0.22` provides native OS-thread structured concurrency (`std.tasks.PoolTasks`,
`scope`, `fork`), MPMC channels (`std.sync.Channel<T>`), atomics (`std.sync.Atomic<T>`),
reference-counted shared state (`std.sync.Shared<T>`), `std.sys.Waker`, and
`shareable` services (`std.sys.Fs`, `std.sys.Net`, `std.sys.Poll`, `std.sys.Clock`).

## Goals & Non-Goals

- **Goals:**
  - Thread-per-core shared-nothing partition shards (`--shards <N>`), each running
    its own `std.sys.Poll` event loop and linearly owning its subset of
    `Partition`s and client TCP `std.os.Fd`s.
  - Zero single-shard regression: `--shards 1` (the default) executes the existing
    single-reactor `Server` loop directly with no channel, locking, or allocation
    overhead.
  - Strict Kafka wire semantics: per-connection FIFO response ordering under
    pipelining (`max.in.flight.requests.per.connection > 1`), `acks=0` ordering,
    `acks=all` durability before response transmission, and linearizable topic
    creation/expansion/deletion visibility across shards.
  - Clean, deterministic shutdown draining channels and closing every linear
    `std.os.Fd`, `std.sys.Poller`, and `Partition` log handle.
- **Non-Goals (this milestone):**
  - Multi-Raft sharding inside `ClusterServer` (see [Raft ClusterServer Interaction](#raft-clusterserver-interaction)).
  - Thread CPU pinning inside the binary (handled externally via `taskset`/cgroup).

## Configuration & CLI

- `nomak.broker.Config` gains `pub shards: u64 = 1` (`MAX_SHARDS = 64`), with
  builder `Config.with_shards(shards: u64)` and validation `1 <= shards <= 64`.
- `nomak serve` accepts `--shards <n>` (positive integer, default `1`).
- Default remains `1` until multi-core benchmarks demonstrate clear wins without
  regressing single-shard latency or throughput.
- `NativeCrc` (`pkg/broker/src/crc32c.blood`) becomes `pub shareable extern service NativeCrc`
  because `nomak_crc32c_u32` is stateless (with atomic-relaxed CPU feature cache)
  and safe to invoke concurrently from every shard thread.

## Shard Topology & Ownership

When `config.shards == S > 1`, `Server.run_until` runs **Shard 0** on the calling
thread and forks **Shards `1..S-1`** as OS worker threads via `std.tasks.scope` +
`fork` (requiring `std.tasks.Tasks`, provided as `std.tasks.PoolTasks` in `main`
and tests):

```
                    +-------------------------------------------+
  TCP listener ---->| Shard 0 (calling thread)                  |
  Signal wake_fd -->|  - Poller + accept() -> round-robin FDs   |
                    |  - Authoritative Metadata + GroupCoord    |
                    |  - Local Conns + Partitions (owner == 0)  |
                    +------+---------------------+--------------+
                           | accept_ch[s] (Fd)   | inbox[s] (ShardMsg)
                           | ctrl_ch[s]          | + Waker + Atomic<bool>
              +------------+----------+----------+------------+
              v                       v                       v
   +---------------------+ +---------------------+ +---------------------+
   | Shard 1 (OS thread) | | Shard 2 (OS thread) | | Shard S-1 (thread)  |
   |  - Own Poller       | |  - Own Poller       | |  - Own Poller       |
   |  - Own Conns        | |  - Own Conns        | |  - Own Conns        |
   |  - Own Partitions   | |  - Own Partitions   | |  - Own Partitions   |
   |  - Local RouteTable | |  - Local RouteTable | |  - Local RouteTable |
   +---------------------+ +---------------------+ +---------------------+
```

### Why Shard 0 Runs on the Calling Thread
1. `std.sys.Signals` is a non-shareable service, and `Server.run_until` accepts a
   caller closure `should_stop` + `wake_fd: Option<BorrowedFd>`. Running Shard 0
   on the calling thread keeps signal handling local to the main thread with zero
   API breakage.
2. `S` shards occupy exactly `S` OS threads (no idle dedicated acceptor thread).

### Connection Distribution: Round-Robin Acceptor Handoff vs `SO_REUSEPORT`
We use **round-robin FD handoff from Shard 0** over per-shard `Channel<std.os.Fd>`
rather than `SO_REUSEPORT`:
- `SO_REUSEPORT` hashes the 4-tuple `(src_ip, src_port, dst_ip, dst_port)` in the
  kernel. With small client counts (`N=2, 4, 8`), hash collisions frequently
  leave some shards overloaded and others idle.
- Round-robin handoff (`target = next_accept % S`) guarantees exact balance
  (e.g., 8 clients across 4 shards = 2 per shard; 8 across 8 = 1 per shard).
- It works seamlessly with ephemeral port `0` (`Server.bind` binds one listener
  and returns `ServerHandle.port()`) and existing test layers.
- `accept()` runs only once per client connection, completely off the steady-state
  hot path.

### Partition Ownership
Each topic has a dense monotonic `topic_slot: u64` assigned by Shard 0. Partition
`(topic_slot, partition_index)` is owned exclusively by:

```
owner_shard(topic_slot, partition_index, S) = (topic_slot + partition_index.to_u64()) % S
```

- Within any multi-partition topic (e.g., 16 partitions across 4 or 8 shards),
  consecutive partitions spread evenly (`16 / S` per shard).
- Across many 1-partition topics, adding `topic_slot` prevents all single-partition
  topics from piling onto Shard 0.
- Each `Partition` (and its linear segment `log_fd` / `index_fd` handles) is owned
  linearly by exactly one shard — zero mutexes on the partition log hot path.

## Metadata, Group Coordinator & Synchronization

All mutable broker metadata and consumer-group state live exclusively on **Shard 0**:
- Topic catalog (`name`, `topic_id`, partition counts, dynamic topic configs)
- Broker dynamic configs, `next_producer_id`, `transactional_producers`
- `GroupCoordinator` (classic consumer groups, generation monotonicity,
  `JoinGroup`/`SyncGroup`/`Heartbeat`/`LeaveGroup`, committed offsets, 25 ms
  session-expiry timer)
- Durable `metadata.json` persistence

Each worker shard `1..S-1` holds a read-only local **Topic Route Table**
(`name -> TopicRoute`, `topic_id -> topic_slot`, `num_partitions`) queried with
zero locks on the `Produce`/`Fetch`/`ListOffsets` hot path.

### Linearizable Control-Plane Synchronization (Deadlock-Free)
When Shard 0 handles a topic-topology mutation (`CreateTopics`, `CreatePartitions`,
`DeleteTopics`, or `Metadata` auto-create):
1. **Create / Expand:** Shard 0 opens the new `Partition` logs on disk, persists
   `metadata.json`, sends `ControlMsg.InstallPartitions` (transferring the linear
   `Partition` handles + updated route metadata) to each worker shard `1..S-1`,
   and waits for `ControlAck` from every worker before replying to the client.
2. **Delete:** Shard 0 sends `ControlMsg.RemoveTopic` to all worker shards
   `1..S-1`. Each worker removes the route entry, releases its owned `Partition`
   handles (dropping its reference to each segment's `Shared<std.os.Fd>` so any
   in-flight cross-shard `sendfile` completes safely without closing an active FD),
   and replies `ControlAck`.
   Only after every worker acknowledges does Shard 0 remove the on-disk topic
   directory, persist `metadata.json`, and reply `DeleteTopicsResponse(OK)`.

**Deadlock freedom:**
- All shard-to-shard channels are unbounded (`Channel.unbounded`), so sends never
  block.
- Worker shards `1..S-1` **never** block waiting for another shard; every
  cross-shard request they issue is asynchronous via `PendingReq` + `Poll`.
- Only Shard 0 awaits `ControlAck` from `1..S-1` on rare DDL operations, while
  workers process `ControlMsg` with top priority on every poll turn (and exit
  cleanly closing their ack sender on shutdown). No wait cycle can exist.

## Request Routing, Pipelining & Per-Connection Ordering

| API Category | APIs | Execution Path |
| --- | --- | --- |
| Connection-local immutable | `ApiVersions`, `FindCoordinator`, `DescribeCluster` | Handled directly on receiving shard (0 hops) |
| Data plane | `Produce`, `Fetch`, `ListOffsets` | Local partitions executed in-place on receiving shard; remote partitions grouped **1 message per target shard** (at most `S-1` hops) and reassembled in original `(topic, partition)` order |
| Coordinator / metadata / groups | `Metadata`, `CreateTopics`, `DeleteTopics`, `CreatePartitions`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `InitProducerId`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `OffsetDelete`, `DescribeGroups`, `ListGroups`, `DeleteGroups` | Handled locally on Shard 0; forwarded as raw payload bytes to Shard 0 from worker shards `1..S-1` |

### Fast Path vs In-Flight Ordering Queue (`PendingReq`)
Kafka requires responses on a TCP connection to be transmitted in the exact FIFO
order requests were received, even when pipelined across multiple shards.

Each `ShardConn` maintains a FIFO `pending: Vec<PendingReq>` (with head cursor
`pending_head`):
1. **Zero-overhead local fast path:** If `pending` is empty AND the incoming
   request touches only local partitions (or is connection-local immutable), the
   shard processes it synchronously in-place (reusing zero-copy `append_batches_in_place_hw`
   for `Produce` and zero-copy `sendfile` `ShardTxChunk.SharedFile` for `Fetch`) and writes
   directly into `conn.tx_buf` / `conn.tx_items`.
2. **Async / pipelined path:** Otherwise, the shard allocates a `PendingShardReq` slot
   with a per-connection monotonic `req_seq`:
   - `Ready { frame }` — already encoded locally, waiting behind an earlier
     in-flight request.
   - `ReadyFetch { topics }` — all partition fetch extents gathered, waiting behind
     an earlier in-flight request before streaming headers + `ShardTxChunk.SharedFile`
     extents into `conn.tx_buf` / `conn.tx_items`.
   - `Produce { ... }` — stores local partition outcomes + pre-allocated slots for
     each `(topic, partition)` and `remaining_shards: u64`. Remote partitions are
     packed into **one contiguous `std.bytes.Bytes` buffer per target shard** so
     each remote shard performs at most one allocation/send per request and runs
     `append_batches_in_place_hw` directly on that buffer.
   - `Fetch { ... }` — **zero-copy cross-shard `sendfile`**: each partition
     segment's `.log` file descriptor is held in a reference-counted
     `std.sync.Shared<std.os.Fd>`. Instead of reading megabytes of record data
     with `pread` and copying them across channels, owning shards plan coalesced
     `SharedFileExtent { fd: Shared<Fd>, file_pos, len }` descriptors (merely
     bumping the FD refcount) and return them over per-shard
     `fetch_resp_chs: Vec<Channel<SharedFetchRespMsg>>`. When the requesting
     connection's shard reassembles the response, it writes only the small
     `FetchResponse` framing headers into `conn.tx_buf` and queues each extent as
     `ShardTxChunk.SharedFile` for kernel `sendfile(sock, fd, pos, len)`,
     releasing `Shared<Fd>` immediately once sent. For requests where
     `sum(partition_max_bytes) <= req.max_bytes` (the standard Kafka case:
     `16 * 1 MiB <= 50 MiB`), this fans out 1 message per remote shard in
     parallel; for tight `req.max_bytes` budgets (`sum > max_bytes`), `FetchSeq`
     steps sequentially across partitions so Kafka's exact byte-budget and "at
     least one batch" rules are preserved identically.
   - `ListOffsets { ... }` — fans out 1 message per remote shard and reassembles.
   - `Forwarded` — awaiting `CoordResp` bytes from Shard 0.
3. **Completion & FIFO flush:** When a reply arrives on `inbox` (or
   `fetch_resp_chs`), the shard matches `(conn_token, req_seq)`, fills the slot,
   and once `remaining == 0` transitions the slot to `Ready` (or `ReadyFetch`).
   It then drains all contiguous ready slots from `pending_head` into
   `conn.tx_buf` / `conn.tx_items` and flushes the socket with `send_from` /
   `sendfile`.
4. **`acks=0` and DDL causal barriers:**
   - Because each `(src_shard, dst_shard)` channel is FIFO, a fire-and-forget
     `Produce(acks=0)` followed on the same TCP stream by `ListOffsets` or `Fetch`
     to the same owner shard is guaranteed to execute on the owner shard in order.
   - If a connection receives a metadata-mutating request (`CreateTopics`,
     `DeleteTopics`, `CreatePartitions`) while `conn.has_pending_reqs()`, frame
     draining pauses on that connection until its prior in-flight requests finish,
     preserving strict per-connection causal order across shards.

## `acks=all` `fdatasync` Batching & Coalesced Wakeups

On every shard `s`, one poll iteration drains:
1. All pending `ControlMsg`s (and new accepted FDs from `accept_ch`),
2. All pending cross-shard requests/replies from `inbox[s]`, and
3. Ready socket events from `Poll.wait`.

For `acks=all` (`acks == -1`) `Produce` writes touching shard `s`'s owned
partitions (both local connections and remote `ProduceBatchReq`s):
- Appends execute with `sync = false`, recording unique dirty `(topic_slot, part_idx)`
  pairs in `shard.dirty_sync`.
- Local `acks=all` connections defer `flush_conn_tx`, and remote `acks=all`
  `ProduceBatchResp` messages are buffered in `shard.deferred_replies`.
- At the end of the drain batch (and before any non-Produce operation on a dirty
  partition or topic removal), shard `s` executes **one `fdatasync` (`SyncMode.Ordered`)
  per unique dirty partition**, amortizing `fdatasync` across all concurrent
  producers writing to that partition in the same batch.
- Only after every `fdatasync` succeeds are `deferred_replies` sent to peer shards
  and local `conn.tx` flushed. If `fdatasync` fails, affected remote replies
  return `KafkaStorageError` and affected local connections fail closed.

### Lost-Wakeup-Free Coalesced Waker Protocol
Each shard `s` pairs its `inbox[s]` with an `Atomic<bool>` `notified[s]` and a
`std.sys.Waker` `waker[s]`:
- **Sender:** pushes to `inbox[dst]`, then calls
  `notified[dst].compare_exchange(false, true, SeqCst, SeqCst)`; only if it
  transitions `false -> true` does it call `waker[dst].wake()`.
- **Receiver:** at the top of each drain pass, stores `notified[s].store(false, SeqCst)`
  and drains `inbox[s]` until `TryRecvError.Empty` before entering `Poll.wait`.
- **Correctness:** Any send whose item is not observed by the final `try_recv()`
  executes its `CAS(false -> true)` strictly after the receiver's `store(false, SeqCst)`
  and after the previous `Poll.wait` returned, guaranteeing an armed `Waker` for
  the next `Poll.wait` with zero lost wakeups and avoiding redundant `eventfd`
  writes under load.

## Raft `ClusterServer` Interaction

In multi-broker Raft mode (`pkg/broker/src/cluster_server.blood`), every write
(`CreateTopic`, `ProduceBatch`) must commit through the single Raft consensus log
(`nomak.raft.Node` + `nomak.raft.Store`) and apply in strict Raft index order.
Therefore:
- In this milestone, `Config.validate()` rejects `shards > 1` when `is_clustered()`
  is true with a clear `InvalidConfig` error.
- Future clustered multi-core evolution can either:
  1. Partition Raft into **Multi-Raft groups** (one Raft group per shard owning a
     disjoint partition set), or
  2. Keep a Raft consensus shard for writes while front-end I/O shards handle TCP
     framing, CRC-32C validation, and follower/leader `Fetch` reads locally.

## Clean Shutdown

1. `ServerHandle.shutdown()` (or `should_stop()` on Shard 0 via `SIGINT`/`SIGTERM`)
   sets `stopped = true` (`Ordering.Release`) and wakes Shard 0.
2. Shard 0 wakes all worker shards `1..S-1` via their `Waker`s.
3. Each worker shard exits its poll loop, closes all its linear `ShardConn` FDs,
   deregisters and closes its `Poller`, closes its linear `Partition` logs, drains
   any unread `std.os.Fd`s from `accept_ch` and linear `Partition`s from `ctrl_ch`,
   and returns its close result to `scope`.
4. Shard 0 closes the listener FD, its own `ShardConn`s, `Poller`, and `Partition`s,
   joins all worker `Task`s via `scope`, drains remaining channel resources, and
   releases all `Shared` atomics and `Waker`s.

## Verification & Benchmarking Plan

- **Correctness:**
  - Dedicated multi-shard concurrency tests (`pkg/broker/src/sharded_tests.blood`):
    per-connection response ordering under mixed local/remote pipelining,
    `acks=0` followed by `ListOffsets` across shards, multi-partition `Produce` +
    `Fetch` across shards, concurrent clients hitting multiple shards, `CreateTopics`/
    `CreatePartitions`/`DeleteTopics` synchronization, restart durability, and
    clean shutdown with in-flight work.
  - Full existing suites: `blood test`, `compat/kafka-cli/run.py`,
    `compat/franz-go` (`go test -count=1 ./...`), and `bench/tests`.
- **Performance:**
  - 4-way local multi-client benchmark (`bench/run_multi.py`) comparing
    `nomak --shards <N>`, `nomak --shards 1`, Jocko, and Apache Kafka 4.0.2
    across `N = 1, 2, 4, 8` (and `16`), `100 B` & `1024 B`, `acks=1` & `acks=all`,
    16 partitions, median of 3.
  - Two-machine split harness (`--broker-only` / `--client-only --bootstrap <host:port>`)
    with explicit documentation of the 1 GbE LAN wire cap (~117 MB/s).
