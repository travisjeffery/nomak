# Multi-Raft Per-Partition Replication Design

## Problem & Motivation

Today `nomak`'s multi-broker cluster mode (`pkg/broker/src/cluster_server.blood`,
`pkg/broker/src/cluster_cmd.blood`, `pkg/raft/src/*`) replicates all cluster
mutations through **one cluster-wide Raft log**:

- `ClusterServer` instantiates a single `nomak.raft.Node` backed by a single
  `nomak.raft.Store` under `<data_dir>/raft/` (`hard_state.json` + `log/`).
- Both control-plane `ClusterCommand.CreateTopic` entries and data-plane
  `ClusterCommand.ProduceBatch` entries for every topic and partition serialize
  through that single Raft leader and are replicated to and applied on **every**
  broker in the cluster (`Broker.apply_cluster_command`).
- `Broker.handle_metadata_clustered` advertises the single Raft leader as
  `controller_id` and as `leader_id` for every partition, with
  `replica_nodes = isr_nodes = all cluster brokers` and `offline_replicas = []`.
- Followers reject `Produce`, `Fetch`, and `ListOffsets` with
  `ErrorCode.NotLeaderOrFollower` (6), and `CreateTopics` / `DeleteTopics` /
  `CreatePartitions` / `AlterConfigs` with `ErrorCode.NotController` (41).

This single-log design leaves four structural bottlenecks and gaps:

1. **Zero horizontal scaling:** Adding brokers adds copies, not throughput. One
   broker leads every partition, validates every CRC-32C, proposes every batch,
   and serves every `Fetch`.
2. **Write amplification and per-batch metadata rewrites:** Every `ProduceBatch`
   is persisted into `<data_dir>/raft/log/` (`CommitLog` with `SyncMode.Stable`),
   then decoded and persisted a second time into
   `<data_dir>/topics/<topic>/<partition>/<base>.log`, and
   `Broker.apply_cluster_command` calls `Broker.persist_metadata()` (rewriting
   all of `metadata.json`) on every single applied Raft entry.
3. **Unreplicated M5 control-plane mutations & unbounded Raft log:** In
   `cluster_server.blood` (`dispatch_clustered_payload`), `DeleteTopics`,
   `CreatePartitions`, `AlterConfigs`, `IncrementalAlterConfigs`,
   `InitProducerId`, and `GroupCoordinator` writes execute only locally on the
   leader rather than through Raft. Meanwhile, `nomak.raft.Node` keeps its
   entire `log: Vec<LogEntry>` in heap memory from index 1 with no snapshotting
   or prefix compaction, and `ClusterServer` uses `Broker.handle_fetch` (copying
   bytes) instead of single-broker `Server`'s zero-copy `sendfile` path
   (`Partition.plan_fetch_range` + `TxChunk.File`).
4. **Incompatibility with thread-per-core shards:** The in-progress multi-core
   design (`docs/design/multicore.md` on `feat/multicore`) introduces
   shared-nothing partition shards (`--shards N`), where partition
   `(topic_slot, partition_index)` is owned by
   `(topic_slot + partition_index) % S` and Shard 0 owns metadata and
   `GroupCoordinator`. Because a single global Raft log requires strict total
   application order across all partitions, `Config.validate()` rejects
   `shards > 1` when `is_clustered()` is true.

This document specifies **Multi-Raft per-partition replication** for `nomak`:
separating cluster metadata into its own Raft group (**Group 0**), running an
independent Raft group per topic-partition with leaders spread across brokers,
batching heartbeats and disk `fdatasync`s across groups, tying Raft log
truncation to Kafka retention, and composing cleanly with `--shards N`.

## Goals & Non-Goals

- **Goals:**
  - Separate **Metadata Raft group (Group 0)** from **per-partition Raft
    groups** (`group_id >= 1`), scaling write and read throughput across both
    brokers and CPU shards.
  - Rack-aware replica and leader placement across brokers, with online leader
    rebalancing (`TimeoutNow`) and safe replica moves (`AddLearner` ->
    `PromoteVoter` -> `RemoveNode`).
  - Accurate Kafka `MetadataResponse` (`leader_id`, monotonic `leader_epoch`,
    `replica_nodes`, dynamic `isr_nodes`, `offline_replicas`), `acks=0/1/all`
    semantics, high watermark (`HW`) safety, and `min.insync.replicas`
    enforcement.
  - Coalesced heartbeats, quiescence, and per-shard batched WAL `fdatasync` so
    hundreds to thousands of partition groups do not overwhelm CPU, sockets, or
    disk IOPS.
  - Bounded Raft memory and disk via Group 0 snapshots and partition log
    truncation tied directly to `retention.ms`, `retention.bytes`,
    `log_start_offset`, and `DeleteRecords`.
  - Clean composition with `--shards N` (`multicore.md`) and `--shards 1`
    single-reactor operation, preserving zero-copy `sendfile` fetches.
  - Formal verification via Blood's `verify.spec` / `verify.property` and live
    multi-node loopback tests.
- **Non-Goals (initial Multi-Raft milestone):**
  - Cross-partition atomic transactions (`AddPartitionsToTxn` / `EndTxn` 2PC).
  - Log compaction (`cleanup.policy=compact`).
  - Online zero-downtime rolling upgrade from the v1 single-log format (an
    offline migration tool is specified instead).
  - Dynamic cluster-wide Raft membership join without `--peers` (deferred to a
    follow-up phase; see [Open questions for Travis](#14-open-questions-for-travis)).

## Design References (Prior Art)

Three production Multi-Raft systems inform specific mechanisms in this design:

- **CockroachDB (Multi-Raft over Ranges):** Multiplexes thousands of Raft groups
  ("Ranges") per store over a single peer transport; uses **coalesced
  heartbeats** (`CoalescedHeartbeatRequest`/`Response`) to pack periodic ticks
  across all groups sharing a `(src, dst)` broker pair into one RPC; uses
  **quiescence** so idle groups stop ticking until woken by traffic or node
  liveness failure; batches `Ready` writes across all groups into one shared
  per-store WAL `fsync`; separates pure consensus (`raft.RawNode`) from I/O,
  matching `nomak.raft.Node`.
- **TiKV (Multi-Raft over Regions):** Maps Regions to Raft groups processed by
  thread-pinned FSM workers (`StoreFsm` + `PeerFsm`) that batch `Ready` writes
  to a shared per-store Raft WAL (`raft-engine` / RocksDB); separates placement
  and leader balancing decisions into a controller plane (PD) driven by leader
  status reports; uses **leader leases** / `ReadIndex` for linearizable reads
  without per-read Raft log appends; uses non-voting **learners** during
  replica moves so catch-up cannot shrink quorum availability.
- **Redpanda (Thread-per-Core + Per-Partition Raft):** Closest structural match
  to `nomak` + `--shards`. Runs a dedicated **controller Raft group (Group 0)**
  for cluster metadata alongside **one Raft group per Kafka partition**; pins
  each partition Raft group and its storage exclusively to one thread-per-core
  shard (shared-nothing, no locks on the partition hot path); maps Kafka
  `RecordBatch v2` directly to partition segments; balances partition leadership
  using Raft `TimeoutNow` leadership transfers; runs leader-driven deterministic
  retention so all replicas agree on `log_start_offset`.

---

## 1. Architecture: Metadata Raft Group vs. Per-Partition Raft Groups

`nomak` partitions consensus into two tiers keyed by `pub type GroupId = u64`:

```
Cluster (Brokers 0, 1, 2, ... N-1)
│
├── Group 0 (Metadata / Controller Raft Group)
│     Voters: controller quorum (all peers when N <= 5, or configured voters)
│     Hosted on: Shard 0 of each voter broker (replicated read cache on all)
│     Log contents: MetadataCommand (topics, partition assignments, configs,
│                   producer ID blocks, broker registry, group metadata)
│     Leader = Kafka controller_id
│
└── Partition Raft Groups (group_id = 1, 2, 3, ...)
      One group per (topic_id, partition_index)
      Voters: PartitionSpec.replicas (size = replication_factor <= N)
      Hosted on: owner_shard(topic_slot, partition_index, S) on replica brokers
      Log contents: PartitionCommand (ProduceBatch, DeleteRecords,
                    RetentionAdvance, ConfChange, NoOp)
      Leader = Kafka MetadataPartition.leader_id
```

### 1.1 Group 0 — Metadata / Controller Raft Group (`METADATA_GROUP_ID = 0`)

- **Membership:** Every broker in `--peers` when `peers.len() <= 5`, or an
  explicit `--controller-peers` subset (odd size 3 or 5) for larger clusters so
  controller consensus latency stays bounded as data brokers scale out.
  Non-voter brokers follow Group 0 as **Raft Learners** (receiving committed
  metadata without voting) so every broker maintains an up-to-date local
  `MetadataState` and can answer `MetadataRequest` and `DescribeClusterRequest`.
- **Shard Placement:** Pinned exclusively to **Shard 0** on every broker,
  directly matching `docs/design/multicore.md` where Shard 0 owns authoritative
  metadata, `GroupCoordinator`, and DDL control synchronization.
- **State Machine (`MetadataCommand`):** Replaces `ClusterCommand` for all
  control-plane mutations (fixing the current gap where M5 admin/group writes
  bypass Raft in `cluster_server.blood`):

  | `MetadataCommand` variant | Purpose |
  | --- | --- |
  | `NoOp` | Raft election commit barrier |
  | `RegisterBroker { broker_id, raft_addr, client_host, client_port, rack, shard_count, incarnation_id }` | Broker endpoint, rack, and shard topology registration |
  | `SetBrokerFenced { broker_id, fenced }` | Controller liveness fencing / unfencing for placement and `offline_replicas` |
  | `CreateTopic { name, topic_id, topic_slot, configs, partitions: Vec<PartitionSpec> }` | Allocates monotonic `topic_slot: u64` and unique `group_id: u64` per partition |
  | `DeleteTopic { topic_id, name }` | Marks topic deleted and triggers shard-local group/log teardown |
  | `CreatePartitions { topic_id, new_partitions: Vec<PartitionSpec> }` | Online partition expansion with fresh `group_id`s and replica sets |
  | `UpdatePartitionReassignment { group_id, assignment_epoch, phase, replicas, preferred_leader }` | Durable reassignment state machine for replica moves |
  | `AlterConfigs { resource_type, resource_name, configs }` / `IncrementalAlterConfigs` | Cluster-wide topic and broker dynamic configs (`retention.ms`, `min.insync.replicas`, etc.) |
  | `AllocateProducerIdBlock { broker_id, block_start, block_size }` | KRaft-style block allocation so `InitProducerId` avoids a Raft round-trip per call |
  | `UpsertTransactionalProducer { transactional_id, producer_id, producer_epoch }` | Durable transactional producer ID/epoch allocation |
  | `GroupStateOp { ... }` | Replicated `GroupCoordinator` mutations (`generation_id`, committed offsets, group/offset deletes) in initial Multi-Raft phase |

- **Monotonic `group_id` and `topic_slot` Allocation:** Group 0 persists
  `next_group_id: u64` (starting at `1`) and `next_topic_slot: u64` (starting at
  `0`). Deleting a topic **never** reuses its `group_id` or `topic_slot`, so
  delayed network frames from a deleted partition cannot collide with a
  recreated topic of the same name.
- **No Data-Plane Traffic:** Group 0 never carries `ProduceBatch` payloads. Its
  log stays small and snapshots cleanly.

### 1.2 Per-Partition Raft Groups (`group_id >= 1`)

Each partition is described in Group 0 by:

```blood
pub struct PartitionSpec {
    pub partition_index: i32
    pub group_id: u64
    pub replicas: Vec<i32>         // length == replication_factor; replicas[0] == preferred_leader
    pub preferred_leader: i32
    pub assignment_epoch: u64
}
```

- **Replica Instantiation:** Only brokers listed in `spec.replicas` instantiate
  a `PartitionRaftGroup` (owning one `nomak.raft.Node` + one linear `Partition`
  under `<data_dir>/topics/<topic>/<partition>/`). Non-replica brokers keep only
  a lightweight route entry in `MetadataState` / `LocalClusterRouteTable` and
  reject data-plane requests for that partition with
  `ErrorCode.NotLeaderOrFollower` (6).
- **State Machine (`PartitionCommand`):**
  - `NoOp` — Raft election barrier.
  - `ProduceBatch { leader_epoch: i32, base_offset: i64, next_offset: i64, records: Vec<u8> }` —
    One or more validated Kafka `RecordBatch v2` frames spanning
    `[base_offset, next_offset)`. The leader validates framing and CRC-32C
    (`fast_crc32c` via `shareable NativeCrc`), assigns `base_offset`
    monotonically from `proposed_next_offset`, patches each batch's
    `base_offset` and `partition_leader_epoch = current_term.to_i32()` in place
    (outside the CRC-32C covered region starting at
    `RECORD_BATCH_ATTRIBUTES_OFFSET = 21`), and proposes the entry. On commit,
    every replica applies the batch(es) to its local `Partition` at exact
    `base_offset`.
  - `DeleteRecords { new_log_start_offset: i64 }` — Replicated low-watermark
    advancement from Kafka `DeleteRecords` (API key 21).
  - `RetentionAdvance { new_log_start_offset: i64 }` — Leader-driven
    deterministic retention advancement (`retention.ms` / `retention.bytes`).
  - `ConfChange { kind: ConfChangeKind, node_id: i32, assignment_epoch: u64 }` —
    Single-server membership change (`AddLearner`, `PromoteVoter`, `RemoveNode`)
    for replica rebalancing.

### 1.3 Required `pkg/raft` Extensions

`nomak.raft.Node` (`pkg/raft/src/node.blood`) stays pure (`needs {}`) and
deterministic, gaining five targeted extensions:

1. **Group-scoped RPCs & `PreVote`:** Add `group_id: u64` to `Message` (or the
   multiplexed transport envelope) and `pre_vote: bool` to `RequestVoteRequest`
   / `RequestVoteResponse` (Ongaro thesis §9.6) so isolated brokers do not bump
   terms across hundreds of groups and cause election storms upon heal.
2. **Bounded Log / Prefix Compaction + `InstallSnapshot`:** Replace unbounded
   `log: Vec<LogEntry>` (1-based forever) with a `snapshot_index: u64` /
   `snapshot_term: u64` floor plus a bounded in-memory tail window backed by a
   disk reader callback/interface for lagging followers, and add
   `InstallSnapshotReq` / `InstallSnapshotResp` to `MessagePayload`.
3. **Leadership Transfer (`TimeoutNow`):** Add `Node.transfer_leadership(target: i32)`
   and `MessagePayload.TimeoutNow { term: u64 }` (Ongaro thesis §3.10) for
   zero-timeout preferred-leader rebalancing.
4. **Single-Step `ConfChange` with Non-Voting Learners:** Track `voters: Vec<i32>`
   and `learners: Vec<i32>` in `Node` (`quorum_size(voters.len())` counts only
   voters; `learners` receive `AppendEntries` and `InstallSnapshot` without
   affecting quorum or starting elections). Allow at most one uncommitted
   `ConfChange` in flight at a time (Ongaro thesis §4.1).
5. **Replica Liveness & Leader Lease Metadata:** Expose per-peer
   `last_ack_tick: Map<i32, u64>` and quorum-verified `lease_valid_until_tick: u64`
   on `Node` so `Broker` can compute Kafka `isr_nodes` and serve linearizable
   leader reads without extra Raft RPCs.

---

## 2. Partition Placement, Leader Placement, and Rebalancing

### 2.1 Initial Replica Placement (`CreateTopic` / `CreatePartitions`)

Group 0's active controller computes `PartitionSpec.replicas` deterministically
before proposing `MetadataCommand.CreateTopic` or `CreatePartitions`:

1. **Manual Assignment:** If `CreatableTopic.assignments` (or
   `CreatePartitionsTopic.assignments`) is non-empty, validate that partition
   indices are contiguous, broker IDs are distinct members of the cluster, and
   honor the exact broker order (`replicas[0]` becomes `preferred_leader`).
2. **Automatic Rack-Aware Round-Robin Placement:**
   - Collect all live, unfenced brokers (adding optional `--rack <name>` CLI
     flag on `nomak serve`, propagated into `MetadataBroker.rack`, which already
     exists as `Option<str>` in `pkg/protocol/src/metadata.blood`).
   - Order brokers by interleaving distinct racks (standard Kafka rack-aware
     alternation), or by `broker_id` when no racks are configured, giving
     ordered ring `B[0..N)`.
   - Choose starting index `start` deterministically by picking the broker with
     the fewest existing `preferred_leader` assignments (tie-breaking by
     `blake3(topic_id) % N`), preventing single-partition topics from piling
     onto broker `0`.
   - For each partition `p` (`0..P-1`) and replica slot `r` (`0..RF-1`):
     - `r == 0` (`preferred_leader`): `B[(start + p) % N]`
     - `r >= 1` (followers): `B[(start + p + r + shift(p, N)) % N]`, where
       `shift(p, N) = (p / N) % (N - 1)` when `N > 1` (ensuring consecutive
       partitions do not pair the same leader with the same follower set, so
       one broker failure spreads failover load evenly across all survivors).
   - Validate `1 <= RF <= N`; reject `RF > N` with
     `ErrorCode.InvalidReplicationFactor` (38), matching existing
     `validate_create_topic_clustered`.

### 2.2 Preferred Leader Election & Leader Rebalancing

After broker crashes and restarts, Raft elections naturally leave leaders
clustered on whichever brokers stayed online. To restore even leader spread:

- **Initial Election Bias:** When a newly created partition group boots on its
  replica brokers, `preferred_leader` uses the lower half of the election
  timeout window (or starts an election immediately once peers are reachable)
  while non-preferred replicas wait a slightly longer initial timeout, so
  initial leadership almost always lands on `preferred_leader` on the first
  election.
- **Periodic Leader Balancer (Group 0 Controller):**
  - Every `leader_rebalance_interval_ms` (default configurable on `Config`,
    e.g., 30 s), the active controller compares each live broker's current
    leader count against its preferred leader count.
  - Whenever a broker's leader imbalance exceeds a configurable threshold (e.g.,
    `leader_imbalance_percent`) and a partition's `preferred_leader` is online
    and in `isr_nodes`, the controller sends a rate-limited
    `TransferLeaderDirective { group_id, target_id: preferred_leader }` to the
    partition's current leader over the peer mesh.
  - The current leader calls `node.transfer_leadership(preferred_leader)`:
    1. Rejects/queues new client `Produce` proposals briefly (bounded by
       `transfer_timeout_ticks`),
    2. Flushes any trailing `AppendEntries` so
       `match_index[preferred_leader] == last_log_index`,
    3. Sends `MessagePayload.TimeoutNow` to `preferred_leader`,
    4. `preferred_leader` immediately calls `start_election()` (skipping
       PreVote), wins in 1 RTT, appends a `NoOp`, and assumes leadership with
       no election-timeout stall.
  - Transfers are rate-limited per broker (`max_concurrent_leader_transfers`) so
    rebalancing never triggers a client metadata refresh storm.

### 2.3 Replica Rebalancing (Moving Replicas Across Brokers)

Moving a replica of `group_id` from broker `A` to broker `D` (e.g., when adding
a new broker or draining a failed broker) executes a four-stage state machine
persisted in Group 0 (`UpdatePartitionReassignment`):

1. **`AddingLearner`:** Controller directs partition leader to propose
   `ConfChange.AddLearner(D)`. Leader streams missing history to `D` via
   `InstallSnapshot` (if behind `log_start_offset`) and `AppendEntries`. Quorum
   size is unchanged, so availability is unaffected during bulk copy.
2. **`PromotingVoter`:** Once `D` catches up within a small lag threshold of
   `last_log_index`, leader proposes `ConfChange.PromoteVoter(D)`. The group
   briefly has `RF + 1` voters.
3. **`TransferringLeader` (if `A` is current leader):** Leader transfers
   leadership off `A` via `TimeoutNow` to `preferred_leader` (or another
   surviving voter).
4. **`RemovingOldVoter`:** New leader proposes `ConfChange.RemoveNode(A)`. Once
   committed, Group 0 marks the reassignment complete; broker `A` tears down its
   local `PartitionRaftGroup` and deletes its local partition segment files.

Because every transition is a single-server Raft `ConfChange` persisted in both
the partition log and Group 0, a crash of the partition leader or controller at
any step resumes safely without ever forming disjoint quorums.

---

## 3. Mapping Partition Leadership to Kafka `MetadataResponse`

`nomak.protocol.MetadataPartition` (`pkg/protocol/src/metadata.blood`) already
exposes every Kafka metadata field needed for Multi-Raft:

```blood
pub struct MetadataPartition {
    pub error_code: i16 = 0
    pub partition_index: i32
    pub leader_id: i32
    pub leader_epoch: i32 = -1
    pub replica_nodes: Vec<i32> = []
    pub isr_nodes: Vec<i32> = []
    pub offline_replicas: Vec<i32> = []
}
```

### 3.1 Field-by-Field Mapping

| Kafka Field | Multi-Raft Source | Notes |
| --- | --- | --- |
| `MetadataResponse.controller_id` | Group 0 Raft leader ID (`-1` if none) | Also returned in `DescribeClusterResponse.controller_id` |
| `MetadataPartition.replica_nodes` | `PartitionSpec.replicas` from Group 0 | Ordered with `preferred_leader` first |
| `MetadataPartition.leader_id` | Partition Raft group `leader_id` (`-1` if none) | Sets `error_code = LeaderNotAvailable` (5) when `-1` |
| `MetadataPartition.leader_epoch` | Partition Raft group `current_term.to_i32()` | Strictly monotonic per partition across all elections; written into `RecordBatchHeader.partition_leader_epoch` and returned by `ListOffsetsResponse` |
| `MetadataPartition.isr_nodes` | Leader-computed in-sync subset of `replica_nodes` | Always contains `leader_id` when a leader exists; see §3.2 |
| `MetadataPartition.offline_replicas` | Subset of `replica_nodes` currently fenced/unreachable | Derived from Group 0 broker liveness + leader peer status |

> **Updating `ListOffsets` leader epoch:** Today `Partition.list_offset`
> (`pkg/broker/src/partition.blood`) returns a hardcoded `leader_epoch: 0`.
> Under Multi-Raft, `BatchIndexEntry` stores `leader_epoch: i32` from
> `RecordBatchHeader.partition_leader_epoch` (already parsed in
> `PartitionSegment.open_and_recover`), so `ListOffsets` returns the true batch
> leader epoch for timestamp/max-timestamp queries and the partition's current
> `leader_epoch` for `LATEST`.

> **Leader epoch fencing on `Fetch` / `ListOffsets`:** `pkg/protocol/src/types.blood`
> already defines `ErrorCode.FencedLeaderEpoch` (74) and
> `ErrorCode.UnknownLeaderEpoch` (75). When a client supplies a non-negative
> `current_leader_epoch`, the partition leader compares it against its Raft
> `current_term.to_i32()` and rejects stale epochs with `FencedLeaderEpoch` or
> future epochs with `UnknownLeaderEpoch`.

### 3.2 Computing `isr_nodes` from Raft State

Raft consensus commits on any majority quorum (`floor(RF / 2) + 1`) rather than
maintaining an explicit ZooKeeper/KRaft ISR list. To provide accurate Kafka ISR
semantics for `MetadataResponse`, `kafka-topics.sh --describe`, and
`min.insync.replicas`:

- On the partition Raft leader, a voter replica `r` is in **`isr_nodes`** iff:
  1. `r == leader_id`, **OR**
  2. `r` is a current voter in `PartitionSpec.replicas`, **AND** `r` has
     acknowledged `AppendEntries` / `CoalescedHeartbeat` within
     `replica_lag_time_max_ms` (default 30,000 ms, matching Kafka's
     `replica.lag.time.max.ms`), **AND** `r` has either reached the leader's
     `commit_index` within the last `replica_lag_time_max_ms` or lags by at most
     `replica_lag_max_entries` entries.
- A non-voting `Learner` during replica reassignment is **excluded** from
  `isr_nodes` until promoted to voter.

### 3.3 Propagating Dynamic Leadership & ISR Across Brokers

Any broker must be able to answer `MetadataRequest` for all topics, including
partitions it does not replicate. Writing every transient partition leader or
ISR change into Group 0's durable Raft log would create write storms during
rolling restarts. Instead, `nomak` splits metadata into two consistency tiers:

1. **Durable structural topology (Group 0 Raft log):** `topics`, `topic_id`,
   `topic_slot`, `group_id`, `replicas`, `preferred_leader`, `configs`,
   `broker_registry`. Strongly consistent on every broker.
2. **Soft-state leadership & ISR table (`LeaderStatusCache`):** Each partition
   leader broadcasts lightweight `PartitionLeaderUpdate { group_id, leader_id, leader_term, isr_version, isr_nodes }`
   messages over the peer mesh (piggybacked on `PeerBatchFrame` to the
   controller and peers) whenever leadership, term, or ISR membership changes,
   plus periodic reconciliation. Receivers merge updates using monotonic ordering
   `(leader_term, isr_version)` so stale gossip can never overwrite a newer term.
   If a client hits a broker with a briefly stale `leader_id`, that broker
   returns `NotLeaderOrFollower` (6) and the client refreshes `Metadata` — standard
   Kafka client retry behavior.

---

## 4. `acks=0/1/all` Semantics & High Watermark vs. Raft Commit Index

### 4.1 High Watermark (`HW`) vs. Log End Offset (`LEO`)

Each `PartitionCommand.ProduceBatch` at Raft index `i` carries a contiguous
Kafka offset interval `[base_offset, last_offset]`, with
`next_offset = last_offset + 1`. Control entries (`NoOp`, `ConfChange`,
`RetentionAdvance`, `DeleteRecords`) do **not** consume Kafka offsets.

```
Raft index:    ...  10 (Data: 100..109)  11 (NoOp)  12 (Data: 110..114)  13 (Data: 115..119)
                                                            ^                     ^
                                                      commit_index          last_log_index
Kafka offset:                                            HW = 115              LEO = 120
```

- **High Watermark (`HW`):** `next_offset` of the highest **committed and
  applied** `ProduceBatch` entry (`raft_index <= commit_index`).
- **Log End Offset (`LEO`):** `next_offset` of the highest locally proposed
  `ProduceBatch` entry on the leader (including any uncommitted tail).
- **Strict Consumer Visibility Invariant:** `Fetch` and `ListOffsets(LATEST)`
  **never read past `HW`**. Even if `acks=1` acknowledged an uncommitted batch
  at offset `115..119`, consumers cannot observe it until Raft index `13`
  commits on a quorum and advances `HW` to `120`. This guarantees consumers
  never see rolled-back records after a leader crash.

### 4.2 Mapping `acks` Values onto Per-Partition Raft

| `ProduceRequest.acks` | Leader Execution Path | When Client Reply Is Sent | Durability / Failure Contract |
| --- | --- | --- | --- |
| `acks = -1` (`all`) | Validate CRC-32C & `min.insync.replicas` -> assign `base_offset` -> `node.propose()` -> persist to `ShardRaftWal` (`fdatasync`) -> replicate via `AppendEntries` | After Raft `commit_index >= idx` **and** `acked_voters >= max(Q, min_isr)` **and** applied to `Partition` (advancing `HW`) | Zero acknowledged data loss across up to `floor((RF-1)/2)` broker failures |
| `acks = 1` | Validate CRC-32C & active leader lease -> assign `base_offset` -> `node.propose()` -> append to local `ShardRaftWal` (synced if `--sync-on-append`, else page-cache append) | Immediately after leader local WAL append, **before** waiting for follower `AppendEntriesResp` RTT | Matches Kafka `acks=1`: lower latency, but an un-replicated tail may be lost if the leader crashes before quorum ack; consumers only see it once committed |
| `acks = 0` | Validate CRC-32C & active leader lease -> assign `base_offset` -> `node.propose()` asynchronously (or drop silently if not leader) | **No reply** (`FrameOutcome.NoReply`), connection does not block | Fire-and-forget; best-effort replication in FIFO order per connection |

**Offset Assignment Determinism on Leader Step-Down:** The leader tracks
`proposed_next_offset: i64`. On election (`become_leader`), the leader
initializes `proposed_next_offset` from the last `ProduceBatch` in its Raft log
(committed + any uncommitted entries it inherited). If a leader steps down
before an `acks=1` proposal commits, the newly elected leader starts from its
own log tail — so committed offsets remain strictly contiguous with zero gaps.

### 4.3 Linearizable Leader Reads via Monotonic Leader Leases

Serving `Fetch` or `ListOffsets` directly from a partitioned old leader before
it discovers a higher term would serve stale `HW` values (or stale offsets).
Running a full Raft `ReadIndex` quorum round-trip on every `Fetch` would add
unnecessary latency to the hot path.

Instead (following TiKV and Redpanda), each partition leader maintains a
**monotonic-clock leader lease** using `std.sys.Clock.now()`:

- Whenever a majority quorum of voters acknowledges `AppendEntries` or
  `CoalescedHeartbeat` for the current term (recorded with the send timestamp
  `sent_ns` of the oldest quorum-forming round), the leader extends:
  ```
  lease_expiry_ns = quorum_sent_ns + (election_timeout_min_ticks * tick_interval_ms * 1_000_000) - lease_safety_margin_ns
  ```
- Because no follower can start an election before `election_timeout_min_ticks`
  elapses since resetting its election timer on that RPC, no other leader can be
  elected before `lease_expiry_ns` (assuming bounded monotonic clock drift,
  covered by `lease_safety_margin_ns`).
- **Fast path:** While `now_ns < lease_expiry_ns`, `Fetch` and `ListOffsets`
  execute locally against `Partition` up to `HW` with **zero Raft RPCs** and
  full zero-copy `sendfile` (`Partition.plan_fetch_range` + `TxChunk.File`).
- **Expired lease:** If `now_ns >= lease_expiry_ns` (e.g., leader is isolated),
  the leader refuses `acks=1` writes and holds/fences `Fetch` until a fresh
  heartbeat quorum renews the lease (or returns `NotLeaderOrFollower` once the
  request deadline expires).

---

## 5. `min.insync.replicas` Equivalents

`pkg/broker/src/broker.blood` (`default_topic_configs`) already advertises
`min.insync.replicas` (default `"1"`) and supports per-topic dynamic overrides
via `CreateTopics`, `AlterConfigs`, and `IncrementalAlterConfigs`.
`pkg/protocol/src/types.blood` already defines `ErrorCode.NotEnoughReplicas`
(19) and `ErrorCode.NotEnoughReplicasAfterAppend` (20).

In a Raft-replicated partition with replication factor `RF`, majority quorum is
`Q = floor(RF / 2) + 1`. For `acks = -1` (`all`), `min.insync.replicas = M`
interacts with `Q` in two regimes:

| Configuration | Effective Commit / Ack Requirement (`acks=all`) | Behavior When Live ISR Drops |
| --- | --- | --- |
| `M <= Q` (e.g. `RF=3, Q=2, M=1` or `M=2`) | Raft quorum `Q` is already required to commit. Pre-check requires `live_voters >= Q` and `isr.len() >= M`. | If `isr.len() < M` or `live_voters < Q`, fail fast with `NotEnoughReplicas` (19) instead of waiting for `raft_request_timeout_ms`. Note: unlike Kafka ISR-shrink with `M=1`, Raft **cannot** commit with 1 of 3 brokers alive (`Q=2`); `nomak` chooses CP safety over single-replica split-brain writes. |
| `M > Q` (e.g. `RF=3, Q=2, M=3`, or `RF=5, Q=3, M=4`) | Pre-check requires `isr.len() >= M`. Raft commits normally at `Q` (preserving Raft safety invariants unchanged), while the leader holds the client `PendingProduceOp` until `count(match_index[r] >= idx) >= M`. | If `isr.len() < M` before propose -> `NotEnoughReplicas` (19). If `isr.len()` shrinks below `M` after propose (or request times out before `M` acks) -> `NotEnoughReplicasAfterAppend` (20). |

For `acks = 0` and `acks = 1`, `min.insync.replicas` is **not** enforced
(matching Apache Kafka's exact specification: `min.insync.replicas` applies only
when `acks = -1`).

---

## 6. Heartbeat & Tick Coalescing Across Many Groups

In current `ClusterServer`, a single Raft group ticks every `raft_tick_interval_ms`
(default 50 ms) and emits `AppendEntries` every `raft_heartbeat_ticks` (default
3 ticks = 150 ms). Running that naively across hundreds or thousands of
partition groups would generate thousands of small TCP frames and `send`/`recv`
syscalls per second even on an idle cluster.

### 6.1 Multiplexed Peer Wire Format (`RPC_WIRE_VERSION = 2`)

Extend `pkg/raft/src/rpc.blood` from single-message v1 frames to a batched,
group-tagged v2 transport frame (`PeerBatchFrame`), retaining fail-closed length
checking (`inspect_rpc_frame`) and Castagnoli CRC-32C integrity over the full
batch body:

```text
[body_len: u32 BE]
[crc32c: u32 BE]                  // CRC-32C over bytes [8..4+body_len]
[wire_version: u8 = 2]
[frame_kind: u8]                  // 1 = PeerHello, 2 = CoalescedHeartbeatReq,
                                  // 3 = CoalescedHeartbeatResp, 4 = RaftMessageBatch,
                                  // 5 = LeaderStatusBatch
[from_broker: i32 BE]
[to_broker: i32 BE]
[dst_shard_hint: u16 BE]          // 0xFFFF = route by group_id on receiver
[item_count: u32 BE]
[items...]
```

- **`CoalescedHeartbeatReq` item (25 bytes fixed):**
  `[group_id: u64][term: u64][commit_index: u64][flags: u8]`
  (`flags` bit 0 = `quiesce_hint`). Packing 1,000 partition groups takes ~25 KiB
  in **one** frame, **one** CRC-32C, and **one** `send_from` syscall.
- **`CoalescedHeartbeatResp` item (17 bytes fixed):**
  `[group_id: u64][term: u64][flags: u8]`
  (`flags` bit 0 = `accepted`, bit 1 = `need_entries` so a lagging follower
  immediately prompts the leader to send full `AppendEntries`!).
- **`RaftMessageBatch` item:**
  `[group_id: u64][kind: u8][payload...]` carrying non-heartbeat RPCs
  (`AppendEntriesReq` with entries, `AppendEntriesResp`, `RequestVoteReq/Resp`
  with `pre_vote`, `TimeoutNow`, `InstallSnapshotReq/Resp`). All outbound
  messages produced during one shard poll turn for the same destination peer are
  flushed together in a single `RaftMessageBatch`.

### 6.2 Shared Per-Shard Tick Loop & Quiescence

- **Single Tick Timer per Shard:** Each shard maintains **one** monotonic
  `next_tick_ns` deadline inside its `std.sys.Poll` loop (reusing the existing
  4-tick catch-up cap from `cluster_server.blood:2395`). No per-group OS timers
  exist.
- **Coalesced Heartbeat Pass:** On each tick, the shard iterates only its
  **active (non-quiescent)** groups. Leader groups whose heartbeat interval
  elapsed append a 25-byte entry into a per-peer `CoalescedHeartbeatReq` scratch
  buffer instead of allocating a `Message`. After the loop, one frame per peer
  is queued onto `raft_out_conns`.
- **Quiescence (CockroachDB-inspired):**
  - A partition Raft group with no pending client proposals, no un-replicated
    follower lag (`match_index[p] == last_log_index` for all peers), and no
    activity for `quiesce_ticks` (default `2 * election_timeout_max_ticks`)
    enters `Quiescent` state.
  - The leader sets `quiesce_hint = 1` on one final `CoalescedHeartbeatReq`;
    followers pause their election timers for that group.
  - While quiescent, the group is skipped on ticks and emits **zero**
    heartbeats.
  - **Wakeup triggers:**
    1. Any local `Produce` / `DeleteRecords` / `RetentionAdvance` / `ConfChange`
       / `TransferLeader` wakes the leader group immediately.
    2. A `Fetch` / `ListOffsets` whose lease has expired wakes the leader to
       run a single heartbeat round (renewing the lease).
    3. **Broker-level failure detector:** Every broker pair exchanges a single
       node-level keepalive (via Group 0 heartbeats + peer socket health). If
       broker `B` becomes unreachable or fenced, every shard immediately wakes
       all quiescent follower groups whose `leader_id == B`, restarting their
       election timers so idle partitions fail over promptly rather than staying
       stuck with a dead leader.

---

## 7. Batching Log Appends and `fdatasync`s Across Groups

### 7.1 The `fsync` Problem at Scale

In current `ClusterServer`, every `Ready` calls `Store.persist_ready(ready, true)`,
which writes `hard_state.json`, appends to `CommitLog`, calls `CommitLog.sync()`
(`SyncMode.Stable` on both `.log` and `.index`), then `apply_cluster_command`
rewrites `metadata.json` and calls `Partition.append_batches(..., sync=true)`.
Doing that independently for `G` active partition groups on a shard would issue
`O(G)` `fdatasync` syscalls per poll turn.

### 7.2 Per-Shard Shared Raft WAL (`ShardRaftWal`)

Following CockroachDB's per-store WAL and TiKV's `raft-engine`, each shard `s`
owns **one** linear `ShardRaftWal` under `<data_dir>/shards/<s_id>/raft-wal/`:

```text
Shard s Poll Iteration:
  1. Drain inbox / Raft peer RPCs / Kafka Produce requests / Tick across all groups on shard s
  2. For every dirty group g on shard s:
       ready = g.node.take_ready()
       serialize (hard_state?, truncate_from?, new_entries[]) into shard.wal_batch_buf
  3. ONE write_all(wal_fd, wal_batch_buf) + ONE fdatasync (SyncMode.Ordered)
  4. Flush outbound PeerBatchFrames to raft_out_conns (strictly AFTER WAL fdatasync!)
  5. Reply to local acks=1 Produce requests
  6. Apply committed entries to local Partitions (append with sync=false) & complete acks=all replies
```

- **WAL Record Layout:** Reuses `nomak.storage.Segment`'s CRC-32C-framed
  segmented log format (`[offset: u64 BE][payload_len: u32 BE][crc32c: u32 BE][payload]`,
  with torn-tail truncation on recovery). Each WAL record payload is a
  `WalBatch` containing tagged sub-records across arbitrary groups on shard `s`:
  - `HardState { group_id, current_term, voted_for, commit_index }` — eliminates
    per-group `hard_state.json` write/rename/fsync storms completely!
  - `AppendEntry { group_id, raft_index, raft_term, cmd_tag, payload }`
  - `TruncateSuffix { group_id, from_raft_index }` (Raft conflict truncation)
  - `CompactPrefix { group_id, snapshot_index, snapshot_term, log_start_offset }`
  - `Checkpoint { group_id, applied_raft_index, applied_kafka_offset }`
- **Why `Partition` Appends Run with `sync = false` on the Hot Path:**
  Once `ShardRaftWal` has completed its single `fdatasync`, every committed
  batch is already crash-durable in the WAL. Appending committed batches to
  `<data_dir>/topics/<topic>/<partition>/<base>.log` with `sync = false` keeps
  them immediately readable from the OS page cache for zero-copy `sendfile`
  `Fetch`es without paying a second `fdatasync` per partition on every turn.
- **Periodic WAL Checkpointing & Segment Recycling:**
  - When the active `ShardRaftWal` segment reaches `wal_segment_max_bytes`
    (default 64 MiB) or a checkpoint timer fires, shard `s`:
    1. Issues one `fdatasync` (`SyncMode.Ordered`) on each `PartitionSegment`
       dirtied since the previous checkpoint (reusing `multicore.md`'s
       `dirty_sync` unique-partition set),
    2. Atomically writes `<data_dir>/shards/<s_id>/checkpoint.json` recording,
       for every group hosted on shard `s`, its latest `HardState`,
       `applied_raft_index`, `snapshot_index`, `snapshot_term`, and
       `log_start_offset`,
    3. Deletes rolled `ShardRaftWal` segments whose entries are all
       `<= applied_raft_index` for every group.
  - **Eliminating `metadata.json` from the Data Path:** `last_applied_raft_index`
    is no longer written to `metadata.json` on `ProduceBatch`. Only Group 0
    control-plane mutations update Group 0's metadata state / snapshot.
  - **Crash Recovery:** On startup, shard `s` loads `checkpoint.json`, opens its
    `Partition`s (which verify CRC-32C and truncate torn tails as today), and
    replays `ShardRaftWal` segments forward from the checkpoint — restoring
    every group's `HardState`, uncommitted Raft suffix, and idempotently
    re-applying any committed entries not yet flushed to `PartitionSegment`.
- **Tradeoff vs. Unified Partition Log (Redpanda-style):**
  `ShardRaftWal` + `PartitionSegment` performs two sequential writes for
  produced payload bytes (once to the WAL, once to the partition `.log`), in
  exchange for **one `fdatasync` across all groups per shard**, zero changes to
  `PartitionSegment`'s contiguous Kafka `RecordBatch v2` format (preserving
  zero-copy `sendfile` unmodified), and clean isolation between uncommitted Raft
  tails and committed partition segments. A future optimization (writing large
  batches directly into `PartitionSegment` with WAL holding only metadata
  pointers + small batches) is noted in
  [Open questions for Travis](#14-open-questions-for-travis).

---

## 8. Snapshot & Log Truncation Tied to Kafka Retention

### 8.1 Bounded Memory in `nomak.raft.Node`

Today `nomak.raft.Node` stores `log: Vec<LogEntry>` in RAM from index `1`
without bound (`pkg/raft/src/node.blood:17`). In Multi-Raft, a broker hosting
many partitions with gigabytes of retained Kafka data cannot hold full
`LogEntry.data` payloads in heap memory.

- `Node` retains in memory only:
  1. Compact entry metadata `(index, term, kafka_base_offset, kafka_last_offset, kind)`
     above `snapshot_index` (or a rolling tail cache of recent `LogEntry`
     payloads sized by `raft_log_cache_bytes` per shard so caught-up followers
     replicate straight from RAM with zero disk reads).
  2. When a lagging follower requests an older `next_index` that has been
     evicted from the RAM tail cache (but is still `> snapshot_index`), the
     leader reads the `RecordBatch v2` bytes directly from `PartitionSegment`
     using `(kafka_base_offset, kafka_last_offset)` (or from `ShardRaftWal` for
     unapplied tail entries) and populates `AppendEntriesRequest`.

### 8.2 Group 0 (Metadata) Snapshots

Group 0's state machine (`MetadataState` + `GroupCoordinator` snapshot) is small
and serializable:

- Trigger: When Group 0's uncompacted Raft log exceeds
  `metadata_snapshot_entries` (e.g., 10,000) or `metadata_snapshot_bytes`
  (e.g., 16 MiB).
- Persistence: Shard 0 writes `<data_dir>/meta/snapshots/<index>-<term>.snap`
  atomically (`std.sys.Fs.write` + CRC-32C footer), calls
  `group0.node.compact_to(index, term)`, and records `CompactPrefix` in Shard
  0's `ShardRaftWal`.
- Catch-up: A follower/learner whose `next_index <= group0.snapshot_index`
  receives the snapshot via chunked `InstallSnapshotReq` frames, replaces its
  in-memory `MetadataState`, syncs worker shard route tables via `ControlMsg`,
  and resumes `AppendEntries` at `snapshot_index + 1`.

### 8.3 Partition Log Truncation Tied to Retention & `DeleteRecords`

A Kafka partition's state is the bounded stream `[log_start_offset, HW)`.
Records below `log_start_offset` are logically gone, so a partition "snapshot"
at `log_start_offset` requires **zero data payload bytes** — only a fixed-size
`PartitionSnapshotMeta`:

```blood
@derive(Copy, Eq)
pub struct PartitionSnapshotMeta {
    pub group_id: u64
    pub last_included_raft_index: u64
    pub last_included_raft_term: u64
    pub log_start_offset: i64
    pub next_offset: i64
    pub last_leader_epoch: i32
}
```

#### Deterministic Retention (`retention.ms` / `retention.bytes`)
If each replica independently deleted segments based on local wall-clock time,
`log_start_offset` and `ListOffsets(EARLIEST)` would diverge across replicas.
Instead, retention is **leader-driven and replicated through Raft**:

1. Periodically (e.g., every `retention_check_interval_ms`), each partition
   **leader** inspects its rolled (non-active) `PartitionSegment`s against the
   topic's effective `retention.ms` and `retention.bytes` (from Group 0 topic
   configs, falling back to broker defaults).
2. A rolled segment `seg` is eligible for deletion iff all its records are
   committed (`seg.next_offset <= HW`) AND either:
   - `seg_max_timestamp < now_ms - retention_ms` (when `retention.ms >= 0`;
     tracked via `BatchIndexEntry.max_timestamp`), or
   - Total partition bytes across segments exceed `retention.bytes` (when
     `retention.bytes >= 0`), deleting oldest rolled segments first.
3. If one or more rolled segments are eligible, the leader computes
   `new_lso = highest_expired_segment.next_offset` and proposes
   `PartitionCommand.RetentionAdvance { new_log_start_offset: new_lso }` through
   the partition's Raft group.
4. Upon Raft commit, **every replica** applies `RetentionAdvance` identically:
   - Advances `partition.log_start_offset = max(partition.log_start_offset, new_lso)`.
   - Drops fully expired `PartitionSegment`s (`seg.next_offset <= log_start_offset`)
     and their `BatchIndexEntry` prefix, closing and removing the `.log` and
     `.index` files (deferring `close_and_remove` for any segment currently
     referenced by an in-flight zero-copy `TxChunk.File` until that transmit
     chunk finishes draining!).
   - Advances the partition Raft group's `snapshot_index` to the highest Raft
     index whose records are strictly below `log_start_offset` (or the index of
     `RetentionAdvance`), permitting `ShardRaftWal` compaction.

#### `DeleteRecords` (Kafka API Key 21)
- Add `DeleteRecords` (key 21, v0–v2) to `pkg/protocol` and advertise it in
  `default_supported_apis()`.
- Partition leader validates `req.offset`:
  - `-1` resolves to `high_watermark`,
  - `offset > high_watermark` returns `ErrorCode.OffsetOutOfRange` (1),
  - `offset <= log_start_offset` succeeds immediately returning current
    `log_start_offset`.
- Leader proposes `PartitionCommand.DeleteRecords { new_log_start_offset: target }`
  through the partition's Raft group and returns `low_watermark = log_start_offset`
  once committed.
- Even when `log_start_offset` advances into the middle of a segment,
  `Partition.fetch_batches` and `Partition.plan_fetch_range` already enforce
  `fetch_offset < p.log_start_offset -> ErrorCode.OffsetOutOfRange`. Physical
  segment deletion occurs as soon as `seg.next_offset <= log_start_offset`.

#### Lagging Follower Catch-Up Past Truncated Prefix
If a follower restarts after retention or `DeleteRecords` has compacted past its
`next_index` (`next_index <= leader.snapshot_index`):

1. Leader sends a single `InstallSnapshotReq` containing `PartitionSnapshotMeta`
   (~48 bytes).
2. Follower persists the snapshot metadata in its `ShardRaftWal`
   (`CompactPrefix`), closes and removes all local segments below
   `snapshot.log_start_offset`, opens a new empty `PartitionSegment` starting at
   `base_offset = snapshot.log_start_offset` (`Partition.open` already supports
   arbitrary non-zero `segments[0].base_offset`!), sets `next_offset` / `HW`,
   and replies `InstallSnapshotResp(success=true)`.
3. Leader resumes normal `AppendEntries` from `snapshot_index + 1`.

> Note: `nomak.raft.Store.open` (`pkg/raft/src/store.blood:128`) currently fails
> with `Error.CorruptState` if `log.earliest_offset() != 0`. Under Multi-Raft,
> `ShardRaftWal` and `Node.restore` accept any `snapshot_index >= 0` as the
> valid log floor.

---

## 9. Hosting Multi-Raft Groups on Thread-per-Core Shards (`--shards N`)

This design composes directly with `docs/design/multicore.md` (`--shards N`,
`MAX_SHARDS = 64`), lifting `Config.validate()`'s current restriction that
rejects `shards > 1` when `is_clustered()` is true.

### 9.1 Topology & Linear Ownership

```
                   +----------------------------------------------------+
 Kafka listener -->| Shard 0 (calling thread)                           |
 Raft listener --->|  - Poller + round-robin Kafka FD handoff           |
 Signal wake_fd -->|  - Group 0 (Metadata Raft) + GroupCoordinator      |
                   |  - Local Conns + Partition Raft Groups (owner==0)  |
                   |  - ShardRaftWal[0] + RaftOutConns[0]               |
                   +-------+-----------------------+--------------------+
                           | accept_ch[s], ctrl[s] | inbox[s] (ShardMsg)
                           | raft_inbox[s]         | + Atomic<bool> + Waker
             +-------------+-----------+-----------+-------------+
             v                         v                         v
  +-----------------------+ +-----------------------+ +-----------------------+
  | Shard 1 (OS thread)   | | Shard 2 (OS thread)   | | Shard S-1 (OS thread) |
  |  - Own Poller         | |  - Own Poller         | |  - Own Poller         |
  |  - Own Kafka Conns    | |  - Own Kafka Conns    | |  - Own Kafka Conns    |
  |  - Own Raft Groups    | |  - Own Raft Groups    | |  - Own Raft Groups    |
  |    & linear Partitions| |    & linear Partitions| |    & linear Partitions|
  |  - ShardRaftWal[1]    | |  - ShardRaftWal[2]    | |  - ShardRaftWal[S-1]  |
  |  - RaftOutConns[1]    | |  - RaftOutConns[2]    | |  - RaftOutConns[S-1]  |
  |  - LocalClusterRoutes | |  - LocalClusterRoutes | |  - LocalClusterRoutes |
  +-----------------------+ +-----------------------+ +-----------------------+
```

- **Group-to-Shard Mapping:**
  - **Group 0:** Exclusively owned by **Shard 0**.
  - **Partition Raft Group `(topic_slot, partition_index)`:** Exclusively owned
    by the exact same formula as `multicore.md`:
    ```
    owner_shard(topic_slot, partition_index, S) = (topic_slot + partition_index.to_u64()) % S
    ```
  - Because `topic_slot` is allocated deterministically by Group 0, a partition's
    `nomak.raft.Node`, its linear `Partition` (and segment `Fd`s), its
    `PendingProduceOp` waiters, its ISR/lease state, and its `ShardRaftWal` all
    live on **one OS thread** with zero mutexes.
- **`--shards 1` Zero-Overhead Path:** When `config.shards == 1` (default),
  `ClusterServer` runs Shard 0 directly on the calling thread with no
  cross-shard channels or worker threads.

### 9.2 Peer Raft Transport Across Shards

- **Outbound (zero cross-shard hops):** Each shard `s` owns its own
  `RaftOutConns[s]` (one non-blocking TCP socket per remote broker). When shard
  `s` flushes `Ready` batches after its `ShardRaftWal` `fdatasync`, it encodes
  one `PeerBatchFrame` per remote broker directly from shard `s` — never
  funnelling data-plane replication traffic back through Shard 0.
- **Inbound:**
  - `raft_listener` on Shard 0 accepts incoming peer TCP connections.
  - Because each broker registers its `shard_count` in Group 0 (and exchanges
    `PeerHello` on connect), a sender can optionally open one outbound socket
    per `(local_shard, dst_broker)` with `dst_shard_hint` set when targeting a
    single destination shard, OR send mixed-group `PeerBatchFrame`s on one
    socket per `(local_shard, dst_broker)`:
    - If a socket is dedicated to destination shard `d`, Shard 0 hands the
      accepted `std.os.Fd` directly to shard `d`'s `Poller` (zero-hop inbound
      receive!).
    - Otherwise (including when brokers run heterogeneous `--shards` counts),
      Shard 0 reads `PeerBatchFrame`, slices entries by local
      `group_id -> owner_shard`, and pushes one `InboundRaftBatch` per target
      shard over `raft_inbox[d]` using `multicore.md`'s coalesced
      `Atomic<bool>` + `std.sys.Waker` protocol.

### 9.3 Client Request Routing & Pipelining Across Shards

Reuses `multicore.md`'s `ShardConn` + FIFO `PendingReq` queue directly:

- **Local fast path (0 hops):** Connection on shard `s` receives `Produce` /
  `Fetch` / `ListOffsets` touching only partitions where `owner_shard == s`:
  - `Fetch` / `ListOffsets`: Verify `group.is_leader()` and active leader lease
    (else return `NotLeaderOrFollower`), then execute in-place with zero-copy
    `sendfile` (`TxChunk.File`) up to `HW`.
  - `Produce`: Validate CRC-32C via `shareable NativeCrc`, propose directly into
    `raft_groups[g]`, park `PendingReq` on `ShardConn` until WAL append
    (`acks=1`) or Raft commit + `min.insync.replicas` (`acks=all`).
- **Cross-shard data path (`<= S - 1` hops):** Remote partitions are grouped
  into **one `ShardMsg` per target shard** (packed contiguous `std.bytes.Bytes`
  for `Produce` batches), executed on each owning shard's Raft group, and
  reassembled on the connection's shard in original `(topic, partition)` and
  FIFO request order.
- **Control plane & `GroupCoordinator`:** `Metadata`, `DescribeCluster`, and
  `FindCoordinator` are served from each shard's lock-free
  `LocalClusterRouteTable` (0 hops when `allow_auto_topic_creation == false` or
  topic already exists). Mutating DDL (`CreateTopics`, `DeleteTopics`,
  `CreatePartitions`, `AlterConfigs`, `IncrementalAlterConfigs`,
  `InitProducerId`, and `GroupCoordinator` APIs) forward to Shard 0, which
  proposes to Group 0 if it is the active controller (or returns `NotController`
  / `NotCoordinator` immediately).
- **Deadlock-Free DDL Sync:** When Group 0 commits `CreateTopic` /
  `CreatePartitions` / `DeleteTopic` / `UpdatePartitionReassignment`, Shard 0
  sends `ControlMsg.InstallPartitionGroup` / `RemovePartitionGroup` /
  `UpdateRouteTable` to shards `1..S-1` and awaits `ControlAck` before replying
  to the client. Worker shards never block on Shard 0, preserving `multicore.md`'s
  acyclic wait graph.

---

## 10. Migration & Compatibility from the Current Single-Log Format

### 10.1 On-Disk Layout Comparison

**Current v1 single-log layout (`<data_dir>/`):**
```text
metadata.json                         // METADATA_FORMAT_VERSION = 1, last_applied_raft_index
raft/
  hard_state.json                     // HARD_STATE_FORMAT_VERSION = 1
  log/00000000000000000000.{log,index}
topics/<topic>/<partition>/
  00000000000000000000.{log,index}    // Contiguous RecordBatch v2 segments
```

**New v2 Multi-Raft layout (`<data_dir>/`):**
```text
metadata.json                         // METADATA_FORMAT_VERSION = 2 (cluster_mode, broker_id, cluster_id, shard_count)
meta/
  snapshots/<index>-<term>.snap       // Group 0 compacted metadata snapshots
shards/
  0/
    checkpoint.json                   // Per-group HardState, applied_raft_index, snapshot_index/term
    raft-wal/00000000000000000000.{log,index}
  ...
  <S-1>/
    checkpoint.json
    raft-wal/00000000000000000000.{log,index}
topics/<topic>/<partition>/
  00000000000000000000.{log,index}    // Unchanged contiguous RecordBatch v2 segments!
```

### 10.2 Compatibility Rules & Offline Migration

1. **Single-broker mode (`--peers` unset):** Continues to open existing
   `METADATA_FORMAT_VERSION = 1` directories transparently with zero changes.
2. **Fail-closed legacy detection in clustered mode:** If a Multi-Raft broker
   boots with `--peers` against a `<data_dir>` containing legacy
   `raft/hard_state.json` or `metadata.json` (`version == 1`,
   `last_applied_raft_index > 0`), it refuses to start with `Error.InvalidConfig`
   pointing to the migration subcommand — never silently discarding or
   corrupting v1 logs.
3. **Offline migration CLI (`nomak migrate-multiraft --data-dir <dir> --peers <list> [--shards <N>]`):**
   - Run after cleanly stopping all brokers in the legacy v1 cluster:
   - Reads legacy `metadata.json` and replays any committed-but-unapplied
     `ClusterCommand` entries from `raft/log/` into `topics/<topic>/<partition>/`.
   - Builds an initial Group 0 snapshot at `(index=1, term=1)` preserving all
     existing topics, BLAKE3 `topic_id`s, dynamic configs, `next_producer_id`,
     `transactional_producers`, and `GroupCoordinator` groups/offsets.
   - Assigns deterministic `topic_slot`s and `group_id`s (sorted by topic name)
     with `replicas = sorted legacy peer IDs` and round-robin `preferred_leader`s
     (safe because every v1 broker already holds a full copy of every
     partition's `.log` files!).
   - Writes initial `PartitionSnapshotMeta` entries into each shard's
     `checkpoint.json` at `(snapshot_index=1, snapshot_term=1, log_start_offset, next_offset)`
     so existing `topics/<topic>/<partition>/*.log` files are reused **in place
     with zero byte copying**.
   - Moves `<data_dir>/raft/` to `<data_dir>/raft.v1.bak/` (preserving a backup)
     and writes `metadata.json` v2.
4. **Changing `--shards` across restarts (`S_old -> S_new`):**
   - Because `topics/<topic>/<partition>/` sits outside `shards/`, partition
     segment files do not move when `--shards` changes.
   - On startup, if `metadata.json`'s recorded `shard_count != config.shards`,
     Shard 0 performs an automatic startup WAL re-bucketing: replays all old
     `shards/*/raft-wal/` against `checkpoint.json` into per-group state, writes
     fresh `checkpoint.json` + uncheckpointed Raft entries into the new
     `owner_shard(topic_slot, partition_index, S_new)` directories, syncs, and
     updates `shard_count`.
5. **Wire Compatibility:**
   - **Kafka client wire (`pkg/protocol`):** Fully backward-compatible with
     existing `compat/kafka-cli` (Apache Kafka 4.0.2) and `compat/franz-go`
     clients; adds `DeleteRecords` (key 21) to `ApiVersions`.
   - **Raft peer wire (`pkg/raft/src/rpc.blood`):** Bumps `RPC_WIRE_VERSION`
     from `1` to `2` (`PeerBatchFrame`); v1 and v2 peers fail closed on version
     mismatch.

---

## 11. Failure & Rebalance Behavior

| Scenario | System Behavior | Invariants Preserved |
| --- | --- | --- |
| **Single broker crash (`RF=3`)** | Partitions led by the crashed broker detect missed coalesced heartbeats (or peer socket reset waking quiescent groups), elect a new leader from the 2/3 majority in a higher term (`leader_epoch`), commit a `NoOp`, and broadcast `PartitionLeaderUpdate`. Partitions led by the two surviving brokers continue serving reads/writes with **zero interruption** and shrink `isr_nodes` to 2 after `replica_lag_time_max_ms`. If the crashed node was Group 0 leader, Group 0 fails over independently without interrupting data-plane partitions. | No acknowledged `acks=all` data lost; `HW <= commit_index`; unaffected partitions experience zero stall. |
| **Crashed broker restarts & rejoins** | Replays per-shard `ShardRaftWal` + recovers `PartitionSegment`s. Conflicting uncommitted tails are truncated via `conflict_term`/`conflict_index` fast backtracking. If retention or `DeleteRecords` ran while offline, receives metadata-only `InstallSnapshotReq` to jump to `log_start_offset` and resumes `AppendEntries`. Once back in `isr_nodes`, leader balancer restores preferred leadership via `TimeoutNow`. | Exact log convergence (`Log Matching`); `log_start_offset` agrees across replicas; smooth leader return without election-timeout pause. |
| **Network partition (1 broker isolated from 2)** | Isolated broker's leader leases expire (`< election_timeout_min_ticks * tick_interval_ms`); it stops serving `Fetch`/`ListOffsets` and rejects `Produce` with `NotLeaderOrFollower`/`NotEnoughReplicas`. Majority elects new leaders. Because `PreVote` is enabled, the isolated broker does **not** inflate `current_term` across its groups, preventing an election storm when the partition heals. | No split-brain writes or stale reads; clean heal without leader disruption. |
| **Quorum loss (2 of 3 brokers down)** | Surviving broker's leases expire; `acks=all` fails fast with `NotEnoughReplicas` (19); `Fetch` fences on lease expiry. Cluster resumes automatically once a second broker returns. | CP safety: zero divergent commits or silent data loss. |
| **Crash mid-replica-rebalance** | Reassignment state (`AddingLearner` -> `PromotingVoter` -> `TransferringLeader` -> `RemovingOldVoter`) is persisted in Group 0, and each step is a single-server Raft `ConfChange`. New controller/leader resumes from the persisted phase cleanly. | Never drops below safe quorum; never creates disjoint quorums. |
| **Local disk / `fdatasync` error on one shard** | `ShardRaftWal` write or `SyncMode.Ordered` failure fails closed immediately before sending outbound Raft RPCs or acking clients, shutting down the broker rather than acknowledging unpersisted state. | Raft persistence rule (hard state & log durable before RPC transmission) never violated. |

---

## 12. Verification & Test Plan

`nomak` relies on two complementary verification layers: Blood's `pkg/verify`
exhaustive model checking / conformance / property testing, and live multi-node
loopback TCP tests.

### 12.1 `verify.spec` Model Checking, Mutation Gates, and Conformance

1. **Extended Raft Core Proofs (`pkg/raft/src/raft_spec_tests.blood`):**
   - Extend `RaftSafetyModel`, `RaftConformModel`, and `RealRaftClusterSut` to
     cover **PreVote**, **prefix compaction + `InstallSnapshot`**, **leadership
     transfer (`TimeoutNow`)**, and **single-step `ConfChange` (learner -> voter
     -> remove)**.
   - Prove via `Spec.try_explore` (`verdict.assert_proved()`): Election Safety,
     Log Matching, Leader Completeness, State Machine Safety, and Snapshot
     Consistency (a snapshot never contradicts or rewinds `commit_index`).
   - Add `verify.breaks` mutation gates (`verify.assert_all_break`):
     - `BrokenPreVoteTermBumpModel` (bumps `current_term` on pre-vote -> trips
       disruption invariant),
     - `BrokenMultiVoterConfChangeModel` (swaps two voters in one step -> trips
       `election-safety`),
     - `BrokenStaleSnapshotModel` (installs snapshot below `commit_index` ->
       trips `state-machine-safety`).
2. **Multi-Raft Coalescing & Quiescence Proofs (`pkg/raft/src/multiraft_spec_tests.blood`):**
   - Bounded 3-broker × 2-group model (Group 0 + 1 partition group) sharing
     coalesced heartbeats, quiescence, and broker-level failure detection.
   - Prove cross-group isolation (term bumps/elections in Group 0 never corrupt
     partition group state) and **quiescence wakeup liveness** via
     `Spec.liveness` (`verify.Temporal` with `verify.Fairness.Weak`: if a
     quiescent partition's leader broker crashes, the partition eventually wakes
     and elects a new leader, `<> HasLeader`).
   - Mutation gate (`verify.breaks`): `BrokenSilentQuiesceModel` (omits
     broker-failure wakeup of quiescent followers -> caught by `Spec.liveness`).
3. **Broker Multi-Raft Data-Plane Proofs (`pkg/broker/src/multiraft_broker_spec_tests.blood`):**
   - Extending the pattern in `pkg/broker/src/broker_spec_tests.blood` and
     `group_spec_tests.blood`, model a 3-replica partition with actions
     `Produce(acks=1)`, `Produce(acks=all)`, `Fetch`, `ListOffsets`,
     `RetentionAdvance`, `DeleteRecords`, `CrashLeader`, `RestartReplica`, and
     `Partition`/`Heal`.
   - Prove:
     - `Fetch` never returns offsets `>= HW` (uncommitted `acks=1` tail is
       invisible until quorum commit),
     - Every `acks=all`-acknowledged batch survives any single-replica crash at
       its exact returned `base_offset`,
     - `min.insync.replicas` enforcement (`M=3` on `RF=3` never acks `acks=all`
       when only 2 replicas are in ISR),
     - `log_start_offset <= HW` and monotonic `leader_epoch` across all replicas.
   - Mutation gates (`verify.breaks`):
     - `BrokenReadUncommittedModel` (`Fetch` reads up to `LEO` instead of `HW` ->
       caught after leader crash),
     - `BrokenDivergentRetentionModel` (replicas expire segments locally without
       Raft -> caught as cross-replica `log_start_offset` mismatch).
   - `Spec.conform` SUT driving 3 real `PartitionRaftGroup` + `ShardRaftWal`
     instances over `std.sys.MemFs`.
4. **Randomized `verify.property` Fuzzing:**
   - Multi-group `ShardRaftWal` + `Node` + `Partition` randomized trials over
     `std.sys.MemFs` with random ticks, coalesced heartbeats, packet
     drops/duplication/reordering, broker kills, simulated torn WAL tails, WAL
     checkpoint recycling, and `--shards` count changes across restarts.

### 12.2 Live Multi-Node Loopback Integration Tests (`pkg/broker/src/cluster_tests.blood`)

Keep and update the existing 3-node loopback TCP tests (using
`reserve_ephemeral_ports`, `make_3node_cluster_configs`, `ClusterServerHandle`,
and `std.tasks.PoolTasks` `scope`/`fork`), and add end-to-end Multi-Raft cases:

- **Multi-leader distribution & parallel writes:** Create a multi-partition
  topic (`RF=3`) on 3 loopback brokers; assert `MetadataResponse` distributes
  partition `leader_id`s across all 3 brokers and clients can `Produce` and
  `Fetch` directly against each partition's respective leader concurrently.
- **Subset replication:** On a 3-node cluster with `RF=1` or `RF=2` (and 5-node
  cluster with `RF=3`), verify non-replica brokers do not create local partition
  directories and return `NotLeaderOrFollower`.
- **Selective failover & uninterrupted sibling partitions:** Kill broker 0;
  verify partitions led by brokers 1 and 2 continue accepting `Produce(acks=all)`
  without error while broker 0's partitions fail over with incremented
  `leader_epoch` and shrunk `isr_nodes`.
- **Preferred leader rebalance:** Restart broker 0, wait for catch-up into
  `isr_nodes`, trigger/observe `TimeoutNow` leadership transfer returning
  preferred partitions to broker 0 without interrupting clients.
- **`min.insync.replicas` enforcement:** Configure `min.insync.replicas=3` via
  `AlterConfigs` on `RF=3`, kill 1 broker, verify `Produce(acks=-1)` fails fast
  with `ErrorCode.NotEnoughReplicas` (19) while `Produce(acks=1)` still succeeds
  on healthy leaders.
- **Retention, `DeleteRecords`, and `InstallSnapshot` catch-up:** Stop follower
  2, produce multiple batches, advance `log_start_offset` via `DeleteRecords`
  and tight `retention.bytes`, restart follower 2, and assert follower 2 catches
  up via metadata-only `InstallSnapshot` and reports identical `log_start_offset`
  and `high_watermark`.
- **Sharded Multi-Raft cluster (`--shards > 1`):** Run a 3-node loopback cluster
  with multiple shards per broker, exercising pipelined cross-shard `Produce`,
  zero-copy `Fetch`, and concurrent `CreateTopics`/`CreatePartitions`/`DeleteTopics`.
- **Legacy migration & compat suites:** Verify `nomak migrate-multiraft`
  converts a populated v1 single-log 3-node data directory cleanly, and run both
  `compat/kafka-cli/run.py` and `compat/franz-go` against a live 3-broker
  Multi-Raft cluster.

---

## 13. Benchmark Expectations (Hypotheses Only)

All statements below are **pre-implementation hypotheses** to be tested once
Multi-Raft is implemented; no measured figures are claimed here.

- **Horizontal produce throughput scaling:** For a multi-partition topic whose
  leaders are evenly distributed across brokers, aggregate cluster `Produce`
  throughput is expected to scale approximately proportionally with broker count
  (up to client, network, or disk saturation), whereas the current single-log
  `ClusterServer` plateaus at a single broker's leader throughput regardless of
  cluster size.
- **Per-broker multi-core scaling:** Lifting the `--shards 1` restriction in
  clustered mode is expected to allow each broker to saturate multiple CPU cores
  across its owned partition leaders for CRC-32C validation, TCP I/O, Raft
  encoding, and segment writes, removing the single-reactor ceiling observed in
  multi-client single-broker runs.
- **Fetch throughput parity with single-broker mode:** With leader leases
  eliminating per-fetch Raft round-trips and `ClusterServer` adopting
  `Server`'s zero-copy `sendfile` path (`Partition.plan_fetch_range` +
  `TxChunk.File`), aggregate cluster `Fetch` throughput is expected to scale
  with broker count and approach single-broker `sendfile` efficiency per leader
  core.
- **Latency tradeoff (`acks=all` vs. `acks=1` vs. single-broker):**
  - Under `acks=all`, per-batch produce latency is expected to be higher than
    single-broker `RF=1` by at least one inter-broker network round-trip plus
    follower `ShardRaftWal` persistence, while remaining lower than the current
    single-log `ClusterServer` under multi-partition concurrency because
    independent partition groups no longer serialize behind one global Raft log
    and one `metadata.json` rewrite.
  - Under `acks=1`, leader-local WAL acknowledgment is expected to keep latency
    close to single-broker mode while still replicating asynchronously in the
    background.
- **Group-commit `fdatasync` amortization on real disks:** On real NVMe/SSD
  storage (unlike `tmpfs`), batching all dirty groups on a shard into a single
  `ShardRaftWal` `fdatasync` per poll turn is expected to reduce `fdatasync`
  syscalls from proportional to the number of active partitions down to a
  constant per shard turn, substantially improving `acks=all` throughput and
  tail latency when many partitions receive concurrent writes.
- **Idle group overhead:** Coalesced heartbeats and quiescence are expected to
  keep idle CPU utilization and inter-broker packet rate nearly flat as topic
  and partition counts grow, rather than scaling linearly with partition count.
- **Validation matrix to run post-implementation:** Extend `bench/` with a
  multi-broker harness comparing `nomak` (Multi-Raft, single-shard and
  multi-shard), Jocko, and Apache Kafka across varying broker counts, partition
  counts, replication factors, `acks=1` vs. `acks=all`, and both `tmpfs` (CPU /
  network bound) and real block storage (`fdatasync` bound).

---

## 14. Open questions for Travis

1. **Partition storage architecture — Shared `ShardRaftWal` + `PartitionSegment`
   vs. Unified Partition Log:**
   This design proposes a per-shard `ShardRaftWal` (for single-`fdatasync` group
   commit across all groups on a shard, keeping `PartitionSegment`'s contiguous
   `RecordBatch v2` layout and zero-copy `sendfile` untouched) at the cost of
   writing produced payload bytes twice sequentially (WAL + partition `.log`).
   Should we start with `ShardRaftWal` + `PartitionSegment`, or invest upfront
   in a Redpanda-style unified partition log (single write of payload bytes,
   requiring Raft-to-Kafka offset translation or control-batch framing and
   per-dirty-partition `fdatasync`)?
2. **Consumer groups & committed offsets replication (`GroupCoordinator`):**
   Should `GroupCoordinator` state and committed offsets be replicated through
   Group 0 in the initial Multi-Raft release (simple, fits `multicore.md` where
   Shard 0 owns `GroupCoordinator`), or should we implement Kafka's internal
   `__consumer_offsets` topic as sharded partition Raft groups right away?
3. **`acks=1` durability contract:**
   Should `acks=1` acknowledge immediately after leader local WAL append (true
   Kafka `acks=1` latency, accepting possible loss of un-replicated tail on
   leader crash), or should `acks=1` wait for Raft quorum commit (stronger
   durability at the cost of a follower RTT), or be governed by a broker config
   toggle?
4. **Controller quorum sizing (`--controller-peers`):**
   For initial Multi-Raft, is keeping Group 0's voter set equal to all `--peers`
   (targeting 3- or 5-broker clusters) sufficient, or should we introduce a
   separate `--controller-peers` flag from Phase 1 for larger clusters?
5. **Migration path from v1 single-log clusters:**
   Is the offline `nomak migrate-multiraft` subcommand (stop cluster, convert
   data dirs, restart on v2) acceptable, or is a live rolling upgrade from v1
   single-log to v2 Multi-Raft needed?
6. **Follower fetching (KIP-392 `preferred_read_replica`):**
   Should `Fetch` remain leader-only initially (simplest, matches current
   behavior), or should we plan rack-local follower fetches reading up to the
   follower's committed `HW`?
7. **Dynamic cluster membership (broker join / decommission):**
   Should Phase 1–5 keep static `--peers` configuration for cluster boot (with
   replica rebalancing moving partitions among configured brokers), or should
   dynamic Group 0 broker addition/removal be pulled into the initial scope?
8. **Idempotent producer sequence deduplication:**
   Under Multi-Raft leader failovers, Kafka producers will retry in-flight
   batches more frequently. Should per-partition `(producer_id, producer_epoch,
   base_sequence)` duplicate/out-of-order tracking (`DuplicateSequenceNumber` /
   `OutOfOrderSequenceNumber`) be bundled into the Multi-Raft milestone or
   tracked separately?

---

## 15. Suggested Phased Implementation Plan

Each phase is scoped to land cleanly on `main` with full `blood check`,
`blood lint`, `blood test`, and `verify.spec` coverage before starting the next.

### Phase 1 — `pkg/raft` Multi-Raft Engine Foundations
- Add `PreVote`, `TimeoutNow` leadership transfer, single-step `ConfChange`
  (voters + learners), `snapshot_index`/`snapshot_term` prefix compaction,
  `InstallSnapshotReq`/`Resp`, bounded in-memory log tail with external log
  reader interface, and lease/lag tracking to `nomak.raft.Node`.
- Implement `RPC_WIRE_VERSION = 2` (`PeerBatchFrame`: `CoalescedHeartbeatReq/Resp`,
  `RaftMessageBatch`, `PeerHello`, `LeaderStatusBatch`) in `pkg/raft/src/rpc.blood`.
- Extend `pkg/raft/src/raft_spec_tests.blood` and add
  `pkg/raft/src/multiraft_spec_tests.blood` (`verify.spec` safety, liveness,
  `verify.breaks` mutants, and `verify.property`).

### Phase 2 — Per-Shard `ShardRaftWal`, Storage Prefix Truncation, & `DeleteRecords`
- Implement linear `ShardRaftWal` (multi-group batch append, single `fdatasync`,
  torn-tail recovery, checkpointing, and segment recycling).
- Extend `Partition` (`pkg/broker/src/partition.blood`) with `leader_epoch` in
  `BatchIndexEntry`, deterministic prefix segment deletion (`advance_log_start_offset`),
  deferred unlink for active `TxChunk.File` extents, and non-zero initial
  segment opening after snapshot install.
- Add Kafka `DeleteRecords` (API key 21, v0–v2) to `pkg/protocol` and `Broker`.

### Phase 3 — Group 0 Controller + Per-Partition Raft Groups (`--shards 1`)
- Split `ClusterCommand` into `MetadataCommand` (Group 0) and `PartitionCommand`
  (partition groups); replicate M5 admin and `GroupCoordinator` mutations
  through Group 0; add Group 0 snapshots.
- Implement rack-aware replica placement, `PartitionRaftGroup` lifecycle,
  soft-state `LeaderStatusCache` propagation, accurate `MetadataResponse`
  (`leader_id`, `leader_epoch`, `replica_nodes`, `isr_nodes`, `offline_replicas`),
  `acks=0/1/all` + `min.insync.replicas`, monotonic leader leases, deterministic
  retention, and zero-copy `sendfile` `Fetch` inside `ClusterServer`.
- Add `pkg/broker/src/multiraft_broker_spec_tests.blood` and expand
  `pkg/broker/src/cluster_tests.blood` with multi-leader, selective failover,
  `min.insync.replicas`, and `DeleteRecords`/`InstallSnapshot` loopback tests.

### Phase 4 — Thread-per-Core Composition (`--shards N` in Clustered Mode)
- Lift `Config.validate()`'s `shards > 1` restriction in clustered mode.
- Pin Group 0 to Shard 0 and partition Raft groups to
  `owner_shard(topic_slot, partition_index, S)`, giving each shard its own
  `ShardRaftWal`, `RaftOutConns`, and `LocalClusterRouteTable`.
- Wire cross-shard `PendingReq` pipelining and `ControlMsg` group
  install/remove barriers, plus automatic startup WAL re-bucketing when
  `--shards` changes across restarts.
- Add multi-shard 3-node loopback integration tests.

### Phase 5 — Rebalancing, Quiescence, Migration Tool, & Validation
- Implement Group 0's periodic preferred-leader balancer (`TimeoutNow`) and
  4-stage replica reassignment state machine.
- Enable group quiescence with broker-level failure detector wakeup.
- Implement `nomak migrate-multiraft` CLI and fail-closed v1 detection.
- Run `compat/kafka-cli/run.py` and `compat/franz-go` against a live 3-broker
  Multi-Raft cluster and add a multi-broker benchmark suite to `bench/` to test
  the hypotheses in §13.
