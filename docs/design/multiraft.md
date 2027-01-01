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
4. **Incompatibility with thread-per-core shards:** The multi-core design
   (`docs/design/multicore.md` on `feat/multicore`) introduces shared-nothing
   partition shards (`--shards N`), where partition `(topic_slot, partition_index)`
   is owned by `(topic_slot + partition_index) % S` and Shard 0 owns metadata
   and `GroupCoordinator`. Because a single global Raft log requires strict
   total application order across all partitions, `Config.validate()` rejects
   `shards > 1` when `is_clustered()` is true.

This document specifies **Multi-Raft per-partition replication** for `nomak`:
separating cluster metadata into its own Raft group (**Group 0**, selectable via
`--controller-peers`), running an independent Raft group per topic-partition
whose **Raft log IS the partition's own segment log** (Redpanda-style, zero
double write of produced payloads), coalescing heartbeats and batching per-shard
`fdatasync`s across dirty partitions, tying Raft log truncation to Kafka
retention, and composing cleanly with `--shards N`.

## Goals & Non-Goals

- **Goals:**
  - Separate **Metadata Raft group (Group 0)** (configured via
    `--controller-peers`, defaulting to `--peers`) from **per-partition Raft
    groups** (`group_id >= 1`), scaling write and read throughput across both
    brokers and CPU shards.
  - **Unified Partition Log (no double write):** Produced `RecordBatch v2`
    payload bytes are written once directly into `<data_dir>/topics/<topic>/<partition>/<base>.log`,
    preserving zero-copy `sendfile` fetches while carrying Raft index/term
    metadata alongside in a compact per-partition `raft.idx` sidecar.
  - Replicate `GroupCoordinator` state and committed offsets through Group 0.
  - Rack-aware replica and leader placement across the static `--peers` cluster,
    with online preferred-leader rebalancing (`TimeoutNow`) and safe replica
    reassignment (`AddLearner` -> `PromoteVoter` -> `RemoveNode`) among the
    configured brokers.
  - Accurate Kafka `MetadataResponse` (`leader_id`, monotonic `leader_epoch`,
    `replica_nodes`, dynamic `isr_nodes`, `offline_replicas`), Kafka-matching
    `acks=0/1/all` semantics (`acks=1` replies after leader local write;
    `acks=all` waits for Raft majority + `min.insync.replicas`), high watermark
    (`HW`) safety, and monotonic leader leases.
  - Coalesced heartbeats, quiescence, and per-shard batched appends and
    `fdatasync`s across dirty partition logs and shard hard state.
  - Bounded Raft memory and disk via Group 0 snapshots and partition log
    truncation tied directly to `retention.ms`, `retention.bytes`,
    `log_start_offset`, and `DeleteRecords`.
  - Offline migration CLI (`nomak migrate-multiraft`) from the v1 single-log
    format reusing existing partition `.log` segments in place.
  - Clean composition with `--shards N` (`multicore.md`) and `--shards 1`
    single-reactor operation, verified by Blood's `verify.spec` /
    `verify.property` and live multi-node loopback tests.
- **Non-Goals (out of scope for this milestone):**
  - Follower fetching / rack-local follower reads (KIP-392 `preferred_read_replica`).
  - Dynamic cluster-wide broker membership (adding/removing brokers without
    static `--peers`).
  - Idempotent-producer sequence-number deduplication (`producer_id` +
    `base_sequence` tracking).
  - Cross-partition atomic transactions (`AddPartitionsToTxn` / `EndTxn` 2PC).
  - Log compaction (`cleanup.policy=compact`).
  - Online zero-downtime rolling upgrade from the v1 single-log format.

## Design References (Prior Art)

Three production Multi-Raft systems inform specific mechanisms in this design:

- **Redpanda (Thread-per-Core + Unified Per-Partition Raft Log):** Closest
  structural match to `nomak` + `--shards`. Runs a dedicated **controller Raft
  group (Group 0)** for cluster metadata alongside **one Raft group per Kafka
  partition**; pins each partition Raft group and its storage exclusively to one
  thread-per-core shard (shared-nothing, zero locks on the partition hot path);
  **unifies the Raft log and the Kafka partition log** so `RecordBatch v2`
  payloads are written once with zero double-write amplification; balances
  partition leadership using Raft `TimeoutNow` transfers; and runs leader-driven
  deterministic retention so all replicas agree on `log_start_offset`.
- **CockroachDB (Multi-Raft over Ranges):** Multiplexes thousands of Raft groups
  ("Ranges") per node over a shared peer transport; uses **coalesced
  heartbeats** (`CoalescedHeartbeatRequest`/`Response`) to pack periodic ticks
  across all groups sharing a `(src, dst)` broker pair into one RPC; uses
  **quiescence** so idle groups stop ticking until woken by traffic or node
  liveness failure; separates pure consensus (`raft.RawNode`) from I/O, matching
  `nomak.raft.Node`.
- **TiKV (Multi-Raft over Regions):** Maps Regions to Raft groups processed by
  thread-pinned FSM workers (`StoreFsm` + `PeerFsm`) that batch `Ready` disk
  syncs per worker turn; separates placement and leader balancing into a
  controller plane driven by leader status reports; uses **leader leases** for
  linearizable reads without per-read Raft log appends; uses non-voting
  **learners** during replica moves so catch-up cannot shrink quorum
  availability.

---

## 1. Architecture: Metadata Raft Group vs. Per-Partition Raft Groups

`nomak` partitions consensus into two tiers keyed by `pub type GroupId = u64`:

```
Static Cluster (--peers: Brokers 0, 1, 2, ... N-1)
│
├── Group 0 (Metadata / Controller Raft Group)
│     Voters: --controller-peers (defaults to all --peers when omitted)
│     Learners: any remaining brokers in --peers not listed in --controller-peers
│     Hosted on: Shard 0 of every broker
│     Storage: <data_dir>/meta/raft/ + <data_dir>/meta/snapshots/
│     Log contents: MetadataCommand (topics, partition assignments, configs,
│                   producer ID blocks, broker registry, GroupCoordinator state)
│     Leader = Kafka controller_id
│
└── Partition Raft Groups (group_id = 1, 2, 3, ...)
      One group per (topic_id, partition_index)
      Voters: PartitionSpec.replicas (size = replication_factor <= N)
      Hosted on: owner_shard(topic_slot, partition_index, S) on replica brokers
      Storage: Unified partition log <data_dir>/topics/<topic>/<partition>/
               (<base>.log + <base>.index + raft.idx) + shard hard_state.log
      Log contents: PartitionCommand (ProduceBatch payloads in .log; control
                    entries in raft.idx)
      Leader = Kafka MetadataPartition.leader_id
```

### 1.1 Group 0 — Metadata / Controller Raft Group (`METADATA_GROUP_ID = 0`)

- **Controller Voter Selection (`--controller-peers`):**
  - `nomak serve` adds `--controller-peers <id_list>` (comma-separated subset of
    broker IDs from `--peers`, e.g., `--controller-peers 1,2,3`).
  - When `--controller-peers` is omitted, all brokers in `--peers` are Group 0
    voters (preserving simple 3- and 5-broker setups).
  - When `--controller-peers` is specified, `Config.validate()` requires it to
    be non-empty, duplicate-free, and a subset of `--peers`. Listed brokers run
    Group 0 as Raft **Voters**; any remaining brokers in `--peers` follow Group
    0 as non-voting Raft **Learners** so every broker still receives committed
    metadata updates and answers `MetadataRequest` / `DescribeClusterRequest`.
- **Shard Placement:** Pinned exclusively to **Shard 0** on every broker,
  directly matching `docs/design/multicore.md` where Shard 0 owns authoritative
  metadata, `GroupCoordinator`, and DDL control synchronization.
- **State Machine (`MetadataCommand`):** Replaces `ClusterCommand` for all
  control-plane and consumer-group mutations (fixing the current gap where M5
  admin/group writes bypass Raft in `cluster_server.blood`):

  | `MetadataCommand` variant | Purpose |
  | --- | --- |
  | `NoOp` | Raft election commit barrier |
  | `RegisterBroker { broker_id, raft_addr, client_host, client_port, rack, shard_count, incarnation_id }` | Broker endpoint, rack, and shard topology registration |
  | `SetBrokerFenced { broker_id, fenced }` | Controller liveness fencing / unfencing for placement and `offline_replicas` |
  | `CreateTopic { name, topic_id, topic_slot, configs, partitions: Vec<PartitionSpec> }` | Allocates monotonic `topic_slot: u64` and unique `group_id: u64` per partition |
  | `DeleteTopic { topic_id, name }` | Marks topic deleted and triggers shard-local group/log teardown |
  | `CreatePartitions { topic_id, new_partitions: Vec<PartitionSpec> }` | Online partition expansion with fresh `group_id`s and replica sets |
  | `UpdatePartitionReassignment { group_id, assignment_epoch, phase, replicas, preferred_leader }` | Durable reassignment state machine for replica moves among static peers |
  | `AlterConfigs { resource_type, resource_name, configs }` / `IncrementalAlterConfigs` | Cluster-wide topic and broker dynamic configs (`retention.ms`, `min.insync.replicas`, etc.) |
  | `AllocateProducerIdBlock { broker_id, block_start, block_size }` | KRaft-style block allocation so `InitProducerId` avoids a Raft round-trip per call |
  | `UpsertTransactionalProducer { transactional_id, producer_id, producer_epoch }` | Durable transactional producer ID/epoch allocation |
  | `GroupStateOp { ... }` | Replicated `GroupCoordinator` state and committed offsets (`JoinGroup` generation bumps, `OffsetCommit`, `OffsetDelete`, `DeleteGroups`) |

- **Monotonic `group_id` and `topic_slot` Allocation:** Group 0 persists
  `next_group_id: u64` (starting at `1`) and `next_topic_slot: u64` (starting at
  `0`). Deleting a topic **never** reuses its `group_id` or `topic_slot`, so
  delayed network frames from a deleted partition cannot collide with a
  recreated topic of the same name.
- **No Data-Plane Traffic:** Group 0 never carries `ProduceBatch` payloads. Its
  log lives under `<data_dir>/meta/raft/` and snapshots cleanly to
  `<data_dir>/meta/snapshots/`.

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
- **Unified Log Entries (`PartitionEntry`):**
  - `Data { leader_epoch: i32, base_offset: i64, next_offset: i64, records: Vec<u8> }` —
    One or more validated Kafka `RecordBatch v2` frames spanning
    `[base_offset, next_offset)`. The leader validates framing and CRC-32C
    (`fast_crc32c` via `shareable NativeCrc`), assigns `base_offset`
    monotonically from `proposed_next_offset`, patches each batch's
    `base_offset` and `partition_leader_epoch = current_term.to_i32()` in place
    (outside the CRC-32C covered region starting at
    `RECORD_BATCH_ATTRIBUTES_OFFSET = 21`), and appends the bytes **once**
    directly into the partition's active `<base>.log` segment alongside one
    fixed-size index record in `raft.idx` (see §7).
  - `NoOp` — Raft election barrier (stored in `raft.idx` only; consumes zero
    Kafka offsets and writes zero bytes to `.log`).
  - `DeleteRecords { new_log_start_offset: i64 }` — Replicated low-watermark
    advancement from Kafka `DeleteRecords` (API key 21; stored in `raft.idx`).
  - `RetentionAdvance { new_log_start_offset: i64 }` — Leader-driven
    deterministic retention advancement (`retention.ms` / `retention.bytes`;
    stored in `raft.idx`).
  - `ConfChange { kind: ConfChangeKind, node_id: i32, assignment_epoch: u64 }` —
    Single-server membership change (`AddLearner`, `PromoteVoter`, `RemoveNode`)
    for moving partition replicas among the static `--peers` (stored in
    `raft.idx`).

### 1.3 Required `pkg/raft` Extensions

`nomak.raft.Node` (`pkg/raft/src/node.blood`) stays pure (`needs {}`) and
deterministic, gaining five targeted extensions:

1. **Group-scoped RPCs & `PreVote`:** Add `group_id: u64` to the multiplexed
   peer envelope and `pre_vote: bool` to `RequestVoteRequest` /
   `RequestVoteResponse` (Ongaro thesis §9.6) so isolated brokers do not bump
   terms across hundreds of groups and cause election storms upon heal.
2. **Metadata-Only / Bounded Log + Prefix Compaction + `InstallSnapshot`:**
   Decouple `Node`'s consensus log index from holding unbounded `Vec<u8>`
   payload copies in RAM. `Node` tracks `snapshot_index: u64`,
   `snapshot_term: u64`, and entry headers `(index, term, kind)` (with an
   optional bounded in-memory tail cache for hot replication), while reading
   historical `Data` entry payloads on demand directly from the unified
   partition `.log` segment via a storage callback when building
   `AppendEntriesRequest`. Add `InstallSnapshotReq` / `InstallSnapshotResp` to
   `MessagePayload`.
3. **Leadership Transfer (`TimeoutNow`):** Add `Node.transfer_leadership(target: i32)`
   and `MessagePayload.TimeoutNow { term: u64 }` (Ongaro thesis §3.10) for
   zero-timeout preferred-leader rebalancing.
4. **Single-Step `ConfChange` with Non-Voting Learners:** Track `voters: Vec<i32>`
   and `learners: Vec<i32>` in `Node` (`quorum_size(voters.len())` counts only
   voters; `learners` receive `AppendEntries` and `InstallSnapshot` without
   affecting quorum or starting elections). Allow at most one uncommitted
   `ConfChange` in flight at a time (Ongaro thesis §4.1).
5. **Replica Liveness & Leader Lease Metadata:** Expose per-peer
   `last_ack_tick: Map<i32, u64>` and quorum-verified `lease_valid_until_tick`
   on `Node` so `Broker` can compute Kafka `isr_nodes` and serve linearizable
   leader reads without extra Raft RPCs.

---

## 2. Partition Placement, Leader Placement, and Rebalancing

### 2.1 Initial Replica Placement (`CreateTopic` / `CreatePartitions`)

Group 0's active controller computes `PartitionSpec.replicas` deterministically
across the static `--peers` set before proposing `MetadataCommand.CreateTopic`
or `CreatePartitions`:

1. **Manual Assignment:** If `CreatableTopic.assignments` (or
   `CreatePartitionsTopic.assignments`) is non-empty, validate that partition
   indices are contiguous, broker IDs are distinct members of `--peers`, and
   honor the exact broker order (`replicas[0]` becomes `preferred_leader`).
2. **Automatic Rack-Aware Round-Robin Placement:**
   - Collect all live, unfenced brokers from `--peers` (adding optional
     `--rack <name>` CLI flag on `nomak serve`, propagated into
     `MetadataBroker.rack`, which already exists as `Option<str>` in
     `pkg/protocol/src/metadata.blood`).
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
  timeout window while non-preferred replicas use the upper half, so initial
  leadership typically lands on `preferred_leader` on the first election.
- **Periodic Leader Balancer (Group 0 Controller):**
  - Every `leader_rebalance_interval_ms` (configurable on `Config`), the active
    controller compares each live broker's current leader count against its
    preferred leader count.
  - Whenever a broker's leader imbalance exceeds `leader_imbalance_percent` and
    a partition's `preferred_leader` is online and in `isr_nodes`, the
    controller sends a rate-limited `TransferLeaderDirective { group_id, target_id: preferred_leader }`
    to the partition's current leader over the peer mesh.
  - The current leader calls `node.transfer_leadership(preferred_leader)`:
    1. Pauses new client `Produce` proposals briefly (bounded by
       `transfer_timeout_ticks`),
    2. Flushes any trailing `AppendEntries` so
       `match_index[preferred_leader] == last_log_index`,
    3. Sends `MessagePayload.TimeoutNow` to `preferred_leader`,
    4. `preferred_leader` immediately calls `start_election()` (skipping
       PreVote), wins in 1 RTT, appends a `NoOp`, and assumes leadership with
       no election-timeout stall.
  - Transfers are rate-limited per broker (`max_concurrent_leader_transfers`) so
    rebalancing never triggers a client metadata refresh storm.

### 2.3 Replica Rebalancing (Moving Replicas Among Static Peers)

Moving a replica of `group_id` from broker `A` to broker `D` (within the static
`--peers` cluster, e.g., to rebalance disk/partition load) executes a four-stage
state machine persisted in Group 0 (`UpdatePartitionReassignment`):

1. **`AddingLearner`:** Controller directs partition leader to propose
   `ConfChange.AddLearner(D)`. Leader streams missing history to `D` via
   `InstallSnapshot` (if behind `log_start_offset`) and `AppendEntries` read
   directly from the unified partition `.log`. Quorum size is unchanged, so
   availability is unaffected during bulk copy.
2. **`PromotingVoter`:** Once `D` catches up within a small lag threshold of
   `last_log_index`, leader proposes `ConfChange.PromoteVoter(D)`. The group
   briefly has `RF + 1` voters.
3. **`TransferringLeader` (if `A` is current leader):** Leader transfers
   leadership off `A` via `TimeoutNow` to `preferred_leader` (or another
   surviving voter).
4. **`RemovingOldVoter`:** New leader proposes `ConfChange.RemoveNode(A)`. Once
   committed, Group 0 marks the reassignment complete; broker `A` tears down its
   local `PartitionRaftGroup` and deletes its local partition directory.

Because every transition is a single-server Raft `ConfChange` persisted in both
the partition's `raft.idx` and Group 0, a crash of the partition leader or
controller at any step resumes safely without ever forming disjoint quorums.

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
   `broker_registry`, `GroupCoordinator` state. Strongly consistent on every
   broker (including non-controller learner brokers).
2. **Soft-state leadership & ISR table (`LeaderStatusCache`):** Each partition
   leader broadcasts lightweight `PartitionLeaderUpdate { group_id, leader_id, leader_term, isr_version, isr_nodes }`
   messages over the peer mesh (piggybacked on `PeerBatchFrame` to peers)
   whenever leadership, term, or ISR membership changes, plus periodic
   reconciliation. Receivers merge updates using monotonic ordering
   `(leader_term, isr_version)` so stale gossip can never overwrite a newer term.
   If a client hits a broker with a briefly stale `leader_id`, that broker
   returns `NotLeaderOrFollower` (6) and the client refreshes `Metadata` — standard
   Kafka client retry behavior.

---

## 4. `acks=0/1/all` Semantics & High Watermark vs. Raft Commit Index

### 4.1 High Watermark (`HW`) vs. Log End Offset (`LEO`)

Each `Data` entry at Raft index `i` in the unified partition log owns a
contiguous Kafka offset interval `[base_offset, next_offset)` stored directly
in `<base>.log` and indexed in `raft.idx`. Control entries (`NoOp`,
`ConfChange`, `RetentionAdvance`, `DeleteRecords`) live only in `raft.idx` and
do **not** consume Kafka offsets.

```
raft.idx index: ...  10 (Data: 100..110)  11 (NoOp)  12 (Data: 110..115)  13 (Data: 115..120)
                                                            ^                     ^
                                                      commit_index          last_log_index
.log offsets:                                            HW = 115              LEO = 120
```

- **High Watermark (`HW`):** `committed_next_offset`, equal to `next_offset` of
  the highest **committed** `Data` entry (`raft_index <= commit_index`).
- **Log End Offset (`LEO`):** `next_offset` of the highest locally appended
  `Data` entry in `<base>.log` (including any uncommitted tail).
- **Strict Consumer Visibility Invariant:** `Fetch` and `ListOffsets(LATEST)`
  **never read past `HW`**. Even though an `acks=1` batch at offset `115..120`
  is already written into `<base>.log` on the leader, `Partition.plan_fetch_range`,
  `Partition.fetch_batches`, and `Partition.list_offset(LATEST)` cap strictly at
  `HW` (`115`). Consumers observe offsets `115..120` only after Raft index `13`
  commits on a majority quorum and advances `HW` to `120` — a zero-copy metadata
  update! This guarantees consumers never observe uncommitted records that could
  be truncated on failover.

### 4.2 Mapping `acks` Values onto Per-Partition Raft

| `ProduceRequest.acks` | Leader Execution Path | When Client Reply Is Sent | Durability / Failure Contract |
| --- | --- | --- | --- |
| `acks = -1` (`all`) | Validate CRC-32C & `min.insync.replicas` -> assign `base_offset` -> append once to `<base>.log` + `raft.idx` -> batch `fdatasync` -> replicate via `AppendEntries` | After Raft `commit_index >= idx` **and** `acked_voters >= max(Q, min_isr)` (advancing `HW`) | Zero acknowledged data loss across up to `floor((RF-1)/2)` broker failures |
| `acks = 1` | Validate CRC-32C & active leader lease -> assign `base_offset` -> append once to leader's `<base>.log` + `raft.idx` (synced if `--sync-on-append`, else page-cache append) | Immediately after leader's local write, **before** waiting for follower `AppendEntriesResp` RTT | Matches Kafka `acks=1`: lower latency, but an un-replicated tail may be lost if the leader crashes before quorum ack; consumers only see it once `HW` advances |
| `acks = 0` | Validate CRC-32C & active leader lease -> assign `base_offset` -> propose & append asynchronously (or drop silently if not leader) | **No reply** (`FrameOutcome.NoReply`), connection does not block | Fire-and-forget; best-effort replication in FIFO order per connection |

**Offset Assignment Determinism on Leader Step-Down:** The leader tracks
`proposed_next_offset: i64` (= partition `LEO`). On election (`become_leader`),
the leader initializes `proposed_next_offset` from its recovered unified log's
`LEO`. If an old leader steps down with uncommitted `acks=1` entries that a new
leader does not have, the old leader later truncates those uncommitted entries
from both `raft.idx` and `<base>.log` upon receiving the new leader's
`AppendEntries` (`truncate_from`), keeping committed offsets strictly contiguous
with zero gaps.

### 4.3 Linearizable Leader Reads via Monotonic Leader Leases

Follower reads (KIP-392) are out of scope; all `Fetch` and `ListOffsets`
requests are served by the partition's Raft leader. To prevent a partitioned old
leader from serving stale `HW` values without paying a Raft `ReadIndex`
round-trip per `Fetch`, each partition leader maintains a **monotonic-clock
leader lease** using `std.sys.Clock.now()`:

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
  immediately prompts the leader to send full `AppendEntries`).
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

## 7. Unified Partition Log & Per-Shard Batched `fdatasync`

### 7.1 Eliminating the Double Write (Redpanda-Style Unified Log)

In current `ClusterServer`, every `ProduceBatch` is written twice (once to
`<data_dir>/raft/log/`, then again to `<data_dir>/topics/<topic>/<partition>/<base>.log`)
and rewrites `metadata.json` on every apply. Under Multi-Raft, **a partition's
Raft log IS its partition segment log**:

```text
<data_dir>/topics/<topic>/<partition>/
  00000000000000000000.log      // Raw contiguous Kafka RecordBatch v2 frames (written ONCE!)
  00000000000000000000.index    // Existing sparse 8-byte BE Kafka offset -> file_pos index
  raft.idx                      // Compact CRC-32C Raft index <-> Kafka offset / control sidecar
```

- **Zero Double Write of Payload Bytes:**
  - When a leader proposes a `Produce` batch (or a follower appends a `Data`
    entry from `AppendEntriesReq`), the validated Kafka `RecordBatch v2` bytes
    (with `base_offset` and `partition_leader_epoch = raft_term.to_i32()`
    patched in place) are written **once**, directly into the partition's active
    `<base>.log` segment via `PartitionSegment`.
  - When Raft commits the entry, **zero bytes are copied or rewritten**: commit
    simply advances `Partition.high_watermark` (`committed_next_offset`),
    immediately exposing the already-written `.log` bytes to zero-copy
    `sendfile` (`TxChunk.File`).
- **Raft Index <-> Kafka Offset Mapping (`raft.idx`):**
  - Each partition keeps a compact append-only `raft.idx` file (one linear `Fd`
    owned by `Partition` on its shard) storing one CRC-32C-verified record per
    Raft log index:
    ```text
    [raft_index: u64 BE]          // 1-based monotonic Raft log index
    [raft_term: u64 BE]           // Raft term of this entry
    [entry_kind: u8]              // 0=NoOp, 1=Data, 2=DeleteRecords,
                                  // 3=RetentionAdvance, 4=ConfChange
    [flags: u8]                   // reserved (0)
    [inline_len: u16 BE]          // 0 for Data/NoOp; 8..16B for control entries
    [kafka_base_offset: i64 BE]   // Data: first Kafka offset; Control: current LEO
    [kafka_next_offset: i64 BE]   // Data: last_offset + 1; Control: == kafka_base_offset
    [seg_base_offset: u64 BE]     // Data: segment base offset in <base>.log
    [file_pos: u64 BE]            // Data: byte offset inside <base>.log
    [byte_len: u32 BE]            // Data: byte length inside <base>.log
    [crc32c: u32 BE]              // CRC-32C over the 52-byte header + inline payload
    [inline_payload: [u8; inline_len]]
    ```
  - Every `Data` entry maps bijectively between `raft_index` and
    `(kafka_base_offset, kafka_next_offset, seg_base_offset, file_pos, byte_len)`.
  - Control entries (`NoOp`, `DeleteRecords`, `RetentionAdvance`, `ConfChange`)
    store their tiny payload inline in `raft.idx` without writing anything to
    `.log` or consuming Kafka offsets.
  - Because `BatchIndexEntry` already indexes every batch in RAM, an in-memory
    `Vec<RaftIndexEntry>` (52 bytes/entry above `snapshot_index`, or paged on
    very long logs) provides `O(1)` lookup of `term_at(raft_index)`,
    `kafka_offset_for(raft_index)`, and the `.log` extent to `pread` when
    serving `AppendEntries` to a lagging follower.

### 7.2 Per-Shard Hard-State Batching & Dirty-Partition `fdatasync`

While payload bytes live directly in each partition's own `.log`, two
mechanisms preserve cross-group batching on every shard `s`:

1. **Per-Shard `hard_state.log` (`<data_dir>/shards/<s_id>/hard_state.log`):**
   - Persisting `HardState` (`current_term`, `voted_for`, plus `snapshot_index`,
     `snapshot_term`, `log_start_offset`) as a separate `hard_state.json` per
     partition would cause an `open`/`write`/`rename`/`fsync` storm across
     hundreds of partitions during elections or failovers.
   - Instead, each shard `s` owns **one** linear, append-only CRC-32C-framed
     `hard_state.log` (reusing `nomak.storage.Segment` framing) recording tiny
     fixed records `(group_id, current_term, voted_for, snapshot_index, snapshot_term, log_start_offset)`.
   - All `HardState` and snapshot-floor updates across every group on shard `s`
     in a poll turn are batched into **one `write_all` + one `fdatasync`
     (`SyncMode.Ordered`)** on `hard_state.log`. When `hard_state.log` exceeds a
     small size cap (e.g., 4 MiB), shard `s` compacts it atomically to one live
     record per hosted group.
2. **Per-Shard Turn Batching of Partition Appends & `fdatasync`s:**
   - Within one `std.sys.Poll` iteration on shard `s`:
     ```text
     1. Drain inbox / Raft peer RPCs / Kafka Produce requests / Tick across all groups on shard s.
     2. For every group g with Ready work:
          - If g.ready.hard_state_changed or snapshot floor advanced:
              encode HardState record into shard.hs_batch_buf.
          - If g.ready.truncate_from is Some(from_idx):
              truncate g's raft.idx and uncommitted .log/.index tail; mark g dirty.
          - For each new_entry in g.ready.new_entries:
              append Data bytes directly to g's active <base>.log (sync=false),
              append metadata/control entry to g's buffered raft.idx,
              and add g to shard.dirty_partitions (unique set).
     3. Durability barrier (strictly BEFORE sending Raft RPCs or acking acks=all):
          - If !shard.hs_batch_buf.is_empty():
              write_all + fdatasync (SyncMode.Ordered) shard.hard_state_log ONCE.
          - For each unique partition p in shard.dirty_partitions needing sync
            (any partition with Raft replication, follower AppendEntries, or acks=all):
              flush buffered raft.idx + .index,
              fdatasync (SyncMode.Ordered) p.active_log_fd and p.raft_idx_fd ONCE.
     4. Flush outbound PeerBatchFrames to raft_out_conns.
     5. Reply immediately to local acks=1 Produce requests (whose local append finished).
     6. Advance HW (committed_next_offset) and apply committed control entries for
        all newly committed indices; complete acks=all Produce replies.
     ```
   - Multiple concurrent `Produce` requests and `AppendEntries` targeting the
     same partition in one poll turn coalesce into **one** `write_all` (where
     contiguous) and **one** `fdatasync` per dirty partition — directly
     extending `multicore.md`'s `shard.dirty_sync` batching to Multi-Raft.
   - **Eliminating `metadata.json` from the Data Path:** Partition appends never
     touch `metadata.json`. Only Group 0 control-plane commits update Group 0's
     metadata log / snapshots.

### 7.3 Conflict Truncation & Crash Recovery on the Unified Log

- **Raft Conflict Truncation (`Ready.truncate_from = Some(from_raft_index)`):**
  - Raft guarantees `from_raft_index > commit_index`, so every truncated entry
    is strictly uncommitted (`base_offset >= HW`, never served to any `Fetch`).
  - Look up `from_raft_index` in `raft.idx`:
    1. Truncate `raft.idx` at the byte position of `from_raft_index`.
    2. Find the lowest `kafka_base_offset` among truncated `Data` entries (if
       any), close and remove any rolled `.log`/`.index` segments whose
       `base_offset >= target_kafka_offset`, and truncate the active `.log` and
       `.index` in place to `file_pos` (reusing the exact truncation mechanics
       of `nomak.storage.CommitLog.truncate_to`).
    3. Drop in-memory `BatchIndexEntry` items at/above `target_kafka_offset` and
       reset `LEO = target_kafka_offset`.
- **Crash-Atomic Tail Reconciliation on Startup:**
  - When a broker restarts after a hard crash, shard `s`:
    1. Replays `shards/<s_id>/hard_state.log` (truncating any torn tail) to
       restore each group's `HardState` and `PartitionSnapshotMeta`.
    2. Opens each partition's `.log` segments via `Partition.open` (which
       already verifies every `RecordBatch v2` CRC-32C, rebuilds `.index`, and
       truncates any torn `.log` tail).
    3. Scans `raft.idx` from `snapshot_index + 1` (verifying per-record CRC-32C
       and truncating any torn `raft.idx` tail).
    4. **Reconciles the two tails:**
       - If `.log` has valid bytes *beyond* the last surviving `Data` entry in
         `raft.idx` (crash between `.log` write and `raft.idx` write): truncate
         `.log` and `.index` back to `last_raft_data.file_pos + byte_len`.
       - If `raft.idx` references bytes *beyond* the recovered `.log` length
         (crash between `raft.idx` write and `.log` flush, or torn `.log` tail):
         truncate `raft.idx` back to the last entry whose `.log` extent is
         completely intact.
    5. Because step 3 of the poll loop `fdatasync`s **both** `.log` and
       `raft.idx` before transmitting any `AppendEntries` / `AppendEntriesResp`
       or completing `acks=all`, any tail trimmed during reconciliation was
       strictly uncommitted and never acknowledged to a quorum!
    6. Restores `nomak.raft.Node` from `(HardState, snapshot_meta, raft.idx)`.
       (`HW` initializes to `snapshot.log_start_offset` and advances as soon as
       the leader commits or the follower receives `leader_commit`.)

---

## 8. Snapshot & Log Truncation Tied to Kafka Retention

### 8.1 Bounded Memory in `nomak.raft.Node`

Today `nomak.raft.Node` holds `log: Vec<LogEntry>` (with full `data: Vec<u8>`)
in RAM from index `1` forever (`pkg/raft/src/node.blood:17`). With the unified
partition log:

- `PartitionRaftGroup` keeps **no duplicate payload copies in `Node`**: `Node`
  tracks only lightweight entry headers above `snapshot_index` (plus an optional
  small per-shard ring cache of the newest `Produce` frames for zero-`pread`
  replication to caught-up followers).
- When a lagging follower requests `next_index` that is above `snapshot_index`
  but evicted from the hot cache, the leader reads the `RecordBatch v2` bytes
  directly from `<base>.log` using the `(seg_base_offset, file_pos, byte_len)`
  pointer in `raft.idx`.

### 8.2 Group 0 (Metadata) Snapshots

Group 0's state machine (`MetadataState` + `GroupCoordinator` snapshot) is small
and lives under `<data_dir>/meta/`:

- Trigger: When Group 0's uncompacted Raft log under `<data_dir>/meta/raft/`
  exceeds `metadata_snapshot_entries` (e.g., 10,000) or `metadata_snapshot_bytes`
  (e.g., 16 MiB).
- Persistence: Shard 0 writes `<data_dir>/meta/snapshots/<index>-<term>.snap`
  atomically (`std.sys.Fs.write` + CRC-32C footer), calls
  `group0.node.compact_to(index, term)`, and deletes rolled Group 0 Raft log
  segments strictly below `index`.
- Catch-up: A follower or non-controller learner whose
  `next_index <= group0.snapshot_index` receives the snapshot via chunked
  `InstallSnapshotReq` frames, replaces its `MetadataState`, syncs worker shard
  route tables via `ControlMsg`, and resumes `AppendEntries` at
  `snapshot_index + 1`.

### 8.3 Partition Log Truncation Tied to Retention & `DeleteRecords`

A Kafka partition's state is the bounded stream `[log_start_offset, HW)`.
Records below `log_start_offset` are logically expired/deleted, so a partition
"snapshot" at `log_start_offset` carries **zero data payload bytes** — only a
fixed-size `PartitionSnapshotMeta`:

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
If each replica expired segments independently on local wall-clock time,
`log_start_offset` and `ListOffsets(EARLIEST)` would diverge across replicas.
Instead, retention is **leader-driven and replicated through the partition's
Raft group**:

1. Periodically (every `retention_check_interval_ms`), each partition **leader**
   evaluates its rolled (non-active) `PartitionSegment`s against the topic's
   effective `retention.ms` and `retention.bytes` (from Group 0 topic configs,
   falling back to broker defaults).
2. A rolled segment `seg` is eligible for deletion iff all its records are
   committed (`seg.next_offset <= HW`) AND either:
   - `seg_max_timestamp < now_ms - retention_ms` (when `retention.ms >= 0`;
     tracked via `BatchIndexEntry.max_timestamp`), or
   - Total partition bytes across segments exceed `retention.bytes` (when
     `retention.bytes >= 0`), deleting oldest rolled segments first.
3. If one or more rolled segments are eligible, the leader computes
   `new_lso = highest_expired_segment.next_offset` and proposes
   `PartitionEntry.RetentionAdvance { new_log_start_offset: new_lso }`.
4. Upon Raft commit, **every replica** applies `RetentionAdvance` identically:
   - Advances `partition.log_start_offset = max(partition.log_start_offset, new_lso)`.
   - Closes and unlinks all fully expired `.log` and `.index` segments where
     `seg.next_offset <= log_start_offset` (deferring `close_and_remove` for any
     segment currently referenced by an in-flight zero-copy `TxChunk.File` until
     that transmit chunk finishes draining).
   - Advances `snapshot_index` / `snapshot_term` to the highest Raft index whose
     data lies strictly below `log_start_offset`, persists the new floor to
     `shards/<s_id>/hard_state.log`, and compacts the discarded prefix of
     `raft.idx` (by segmenting `raft.idx` or atomically rewriting its live
     suffix).

#### `DeleteRecords` (Kafka API Key 21)
- Add `DeleteRecords` (key 21, v0–v2) to `pkg/protocol` and advertise it in
  `default_supported_apis()`.
- Partition leader validates `req.offset`:
  - `-1` resolves to `high_watermark`,
  - `offset > high_watermark` returns `ErrorCode.OffsetOutOfRange` (1),
  - `offset <= log_start_offset` succeeds immediately returning current
    `log_start_offset`.
- Leader proposes `PartitionEntry.DeleteRecords { new_log_start_offset: target }`
  through the partition's Raft group and returns `low_watermark = log_start_offset`
  once committed.
- Even when `log_start_offset` lands mid-segment, `Partition.fetch_batches` and
  `Partition.plan_fetch_range` already enforce
  `fetch_offset < p.log_start_offset -> ErrorCode.OffsetOutOfRange`. Physical
  segment deletion happens once `seg.next_offset <= log_start_offset`.

#### Lagging Follower Catch-Up Past Truncated Prefix
If a follower restarts after retention or `DeleteRecords` has compacted past its
`next_index` (`next_index <= leader.snapshot_index`):

1. Leader sends a single `InstallSnapshotReq` containing `PartitionSnapshotMeta`
   (~48 bytes).
2. Follower persists the new snapshot floor in `shards/<s_id>/hard_state.log`,
   closes and removes all local `.log`/`.index` segments below
   `snapshot.log_start_offset`, resets `raft.idx` to start at
   `snapshot_index + 1`, opens a fresh empty `PartitionSegment` at
   `base_offset = snapshot.log_start_offset` (`Partition.open` already supports
   arbitrary non-zero `segments[0].base_offset`), sets `log_start_offset`,
   `HW`, and `LEO`, and replies `InstallSnapshotResp(success=true)`.
3. Leader resumes normal `AppendEntries` from `snapshot_index + 1`.

> Note: `nomak.raft.Store.open` (`pkg/raft/src/store.blood:128`) currently fails
> with `Error.CorruptState` if `log.earliest_offset() != 0`. Under Multi-Raft,
> both Group 0's `Store` and the unified partition log accept any
> `snapshot_index >= 0` as the valid log floor.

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
                   |  - shards/0/hard_state.log + RaftOutConns[0]       |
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
  |    (.log/.index/      | |    (.log/.index/      | |    (.log/.index/      |
  |     raft.idx)         | |     raft.idx)         | |     raft.idx)         |
  |  - hard_state.log[1]  | |  - hard_state.log[2]  | |  - hard_state.log[S-1]|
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
    `nomak.raft.Node`, its unified `Partition` (linear `.log`, `.index`, and
    `raft.idx` `Fd`s), its `PendingProduceOp` waiters, and its ISR/lease state
    all live on **one OS thread** with zero mutexes.
- **`--shards 1` Zero-Overhead Path:** When `config.shards == 1` (default),
  `ClusterServer` runs Shard 0 directly on the calling thread with no
  cross-shard channels or worker threads.

### 9.2 Peer Raft Transport Across Shards

- **Outbound (zero cross-shard hops):** Each shard `s` owns its own
  `RaftOutConns[s]` (one non-blocking TCP socket per remote broker). When shard
  `s` flushes `Ready` batches after its per-shard `fdatasync` barrier, it
  encodes one `PeerBatchFrame` per remote broker directly from shard `s` — never
  funnelling data-plane replication traffic back through Shard 0.
- **Inbound:**
  - `raft_listener` on Shard 0 accepts incoming peer TCP connections.
  - Because each broker registers its `shard_count` in Group 0 (and exchanges
    `PeerHello` on connect), a sender can optionally open one outbound socket
    per destination shard (when `dst_shard_hint != 0xFFFF`, Shard 0 hands the
    accepted `std.os.Fd` straight to that shard's `Poller` for zero-hop
    inbound receive), or send mixed-group `PeerBatchFrame`s that Shard 0 slices
    by local `group_id -> owner_shard` into `raft_inbox[d]` using `multicore.md`'s
    coalesced `Atomic<bool>` + `std.sys.Waker` protocol (supporting
    heterogeneous `--shards` across brokers seamlessly).

### 9.3 Client Request Routing & Pipelining Across Shards

Reuses `multicore.md`'s `ShardConn` + FIFO `PendingReq` queue directly:

- **Local fast path (0 hops):** Connection on shard `s` receives `Produce` /
  `Fetch` / `ListOffsets` touching only partitions where `owner_shard == s`:
  - `Fetch` / `ListOffsets`: Verify `group.is_leader()` and active leader lease
    (else return `NotLeaderOrFollower`), then execute in-place with zero-copy
    `sendfile` (`TxChunk.File`) up to `HW`.
  - `Produce`: Validate CRC-32C via `shareable NativeCrc`, propose directly into
    `raft_groups[g]`, write once to `.log` + `raft.idx`, and reply on local
    write (`acks=1`) or Raft commit + `min.insync.replicas` (`acks=all`).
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
  raft/                               // Group 0 metadata Raft WAL + hard_state.json
  snapshots/<index>-<term>.snap       // Group 0 compacted metadata snapshots
shards/
  0/hard_state.log                    // Batched per-group HardState & PartitionSnapshotMeta for Shard 0
  ...
  <S-1>/hard_state.log                // Batched per-group HardState & PartitionSnapshotMeta for Shard S-1
topics/<topic>/<partition>/
  00000000000000000000.{log,index}    // Unified Raft + Kafka RecordBatch v2 segments (UNCHANGED format!)
  raft.idx                            // Per-partition Raft index <-> Kafka offset / control sidecar
```

### 10.2 Compatibility Rules & Offline Migration

1. **Single-broker mode (`--peers` unset):** Continues to open existing
   `METADATA_FORMAT_VERSION = 1` directories transparently with zero changes.
2. **Fail-closed legacy detection in clustered mode:** If a Multi-Raft broker
   boots with `--peers` against a `<data_dir>` containing legacy
   `raft/hard_state.json` or `metadata.json` (`version == 1`,
   `last_applied_raft_index > 0`), it refuses to start with `Error.InvalidConfig`
   instructing the operator to run `nomak migrate-multiraft` — never silently
   discarding or corrupting v1 logs.
3. **Offline migration CLI (`nomak migrate-multiraft --data-dir <dir> --peers <list> [--controller-peers <ids>] [--shards <N>]`):**
   - Run after cleanly stopping all brokers in the legacy v1 cluster:
   - Reads legacy `metadata.json` and replays any committed-but-unapplied
     `ClusterCommand` entries from `raft/log/` into `topics/<topic>/<partition>/`.
   - Builds an initial Group 0 snapshot under `<data_dir>/meta/snapshots/` at
     `(index=1, term=1)` preserving all existing topics, BLAKE3 `topic_id`s,
     dynamic configs, `next_producer_id`, `transactional_producers`, and
     `GroupCoordinator` groups/offsets.
   - Assigns deterministic `topic_slot`s and `group_id`s (sorted by topic name)
     with `replicas = sorted legacy peer IDs` and round-robin `preferred_leader`s
     (safe because every v1 broker already holds a full copy of every
     partition's `.log` files).
   - Writes an initial `PartitionSnapshotMeta` for each partition into
     `shards/<owner_shard>/hard_state.log` at
     `(snapshot_index=1, snapshot_term=1, log_start_offset, next_offset)` and an
     empty `raft.idx` starting at index 2, reusing all existing
     `topics/<topic>/<partition>/*.log` files **in place with zero byte copying**.
   - Moves `<data_dir>/raft/` to `<data_dir>/raft.v1.bak/` (preserving a backup)
     and writes `metadata.json` v2.
4. **Changing `--shards` across restarts (`S_old -> S_new`):**
   - Because `topics/<topic>/<partition>/` (`.log`, `.index`, and `raft.idx`)
     sits outside `shards/`, partition data and Raft index files **never move**
     when `--shards` changes!
   - On startup, if `metadata.json`'s recorded `shard_count != config.shards`,
     Shard 0 reads all existing `shards/*/hard_state.log` files, re-buckets the
     latest per-group `HardState` / `PartitionSnapshotMeta` record into the new
     `shards/<owner_shard(topic_slot, partition_index, S_new)>/hard_state.log`
     files, syncs them, and updates `shard_count`.
5. **CLI & Wire Compatibility:**
   - **New CLI flags on `nomak serve`:** `--controller-peers <id_list>`
     (optional subset of `--peers` running Group 0 voters) and `--rack <name>`
     (optional rack tag for rack-aware placement).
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
| **Crashed broker restarts & rejoins** | Replays `shards/<s_id>/hard_state.log` and reconciles `.log` vs. `raft.idx` tails. Conflicting uncommitted tails are truncated from both `raft.idx` and `.log`/`.index` via `conflict_term`/`conflict_index` fast backtracking. If retention or `DeleteRecords` ran while offline, receives metadata-only `InstallSnapshotReq` to jump to `log_start_offset` and resumes `AppendEntries`. Once back in `isr_nodes`, leader balancer restores preferred leadership via `TimeoutNow`. | Exact log convergence (`Log Matching`); `log_start_offset` agrees across replicas; smooth leader return without election-timeout pause. |
| **Network partition (1 broker isolated from 2)** | Isolated broker's leader leases expire (`< election_timeout_min_ticks * tick_interval_ms`); it stops serving `Fetch`/`ListOffsets` and rejects `Produce` with `NotLeaderOrFollower`/`NotEnoughReplicas`. Majority elects new leaders. Because `PreVote` is enabled, the isolated broker does **not** inflate `current_term` across its groups, preventing an election storm when the partition heals. | No split-brain writes or stale reads; clean heal without leader disruption. |
| **Quorum loss (2 of 3 brokers down)** | Surviving broker's leases expire; `acks=all` fails fast with `NotEnoughReplicas` (19); `Fetch` fences on lease expiry. Cluster resumes automatically once a second broker returns. | CP safety: zero divergent commits or silent data loss. |
| **Crash mid-replica-rebalance** | Reassignment state (`AddingLearner` -> `PromotingVoter` -> `TransferringLeader` -> `RemovingOldVoter`) is persisted in Group 0, and each step is a single-server Raft `ConfChange`. New controller/leader resumes from the persisted phase cleanly. | Never drops below safe quorum; never creates disjoint quorums. |
| **Local disk / `fdatasync` error on one shard** | Any failure writing or `fdatasync`ing `hard_state.log`, `<base>.log`, or `raft.idx` fails closed immediately before sending outbound Raft RPCs or acking `acks=all` clients, shutting down the broker rather than acknowledging unpersisted state. | Raft persistence rule (hard state & unified log durable before RPC transmission) never violated. |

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
3. **Unified Partition Log & Broker Multi-Raft Proofs (`pkg/broker/src/multiraft_broker_spec_tests.blood`):**
   - Extending the pattern in `pkg/broker/src/broker_spec_tests.blood` and
     `group_spec_tests.blood`, model a 3-replica unified-log partition with
     actions `Produce(acks=1)`, `Produce(acks=all)`, `Fetch`, `ListOffsets`,
     `RetentionAdvance`, `DeleteRecords`, `CrashLeader` (including asymmetric
     `.log` vs. `raft.idx` torn-tail crashes), `RestartReplica`, and
     `Partition`/`Heal`.
   - Prove:
     - `Fetch` never returns offsets `>= HW` (uncommitted `acks=1` tail in
       `.log` is invisible until quorum commit),
     - Every `acks=all`-acknowledged batch survives any single-replica crash at
       its exact returned `base_offset`,
     - `min.insync.replicas` enforcement (`M=3` on `RF=3` never acks `acks=all`
       when only 2 replicas are in ISR),
     - `log_start_offset <= HW`, monotonic `leader_epoch`, and exact `.log` <->
       `raft.idx` consistency across conflict truncations and crash recovery.
   - Mutation gates (`verify.breaks`):
     - `BrokenReadUncommittedModel` (`Fetch` reads up to `LEO` instead of `HW` ->
       caught after leader crash),
     - `BrokenDivergentRetentionModel` (replicas expire segments locally without
       Raft -> caught as cross-replica `log_start_offset` mismatch).
   - `Spec.conform` SUT driving 3 real unified-log `PartitionRaftGroup`
     instances over `std.sys.MemFs`.
4. **Randomized `verify.property` Fuzzing:**
   - Multi-group unified partition log + `hard_state.log` randomized trials over
     `std.sys.MemFs` with random ticks, coalesced heartbeats, packet
     drops/duplication/reordering, broker kills, simulated `.log` / `raft.idx`
     asymmetric torn tails, conflict truncations, and `--shards` count changes
     across restarts.

### 12.2 Live Multi-Node Loopback Integration Tests (`pkg/broker/src/cluster_tests.blood`)

Keep and update the existing 3-node loopback TCP tests (using
`reserve_ephemeral_ports`, `make_3node_cluster_configs`, `ClusterServerHandle`,
and `std.tasks.PoolTasks` `scope`/`fork`), and add end-to-end Multi-Raft cases:

- **3-broker leader election & multi-leader spread:** Create a multi-partition
  topic (`RF=3`) on 3 loopback brokers; assert `MetadataResponse` distributes
  partition `leader_id`s across all 3 brokers and clients can `Produce` and
  `Fetch` directly against each partition's respective leader concurrently.
- **`--controller-peers` subset test:** Boot a 3-broker cluster with a subset
  configured in `--controller-peers` (e.g., 1 or 3 voters, or 5 brokers with 3
  controllers), verifying non-controller learner brokers serve accurate
  `MetadataResponse` and lead data partitions normally.
- **Partition leader failover & `acks=all` durability across leader kill:**
  Produce `acks=all` batches across multiple partitions, kill broker 0, verify
  partitions led by brokers 1 and 2 remain writable without interruption while
  broker 0's partitions fail over with incremented `leader_epoch`, shrunk
  `isr_nodes`, and every acknowledged record intact on the new leader.
- **Leader rebalancing:** Restart broker 0, wait for catch-up into `isr_nodes`,
  trigger/verify `TimeoutNow` leadership transfer returning preferred partitions
  to broker 0 without dropping client traffic.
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
- **Offline migration & compat suites:** Verify `nomak migrate-multiraft`
  converts a populated v1 single-log 3-node data directory in place (zero log
  data loss, preserved topic UUIDs and consumer offsets), and run both
  `compat/kafka-cli/run.py` and `compat/franz-go` against a live broker /
  cluster.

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
- **Eliminated write amplification via unified partition log:** Writing produced
  `RecordBatch v2` payloads once directly into `<base>.log` (instead of once to
  a separate Raft WAL and again to the partition segment) is expected to roughly
  halve sequential disk write bandwidth per broker compared to a dual-log design
  and eliminate the copy-on-commit CPU overhead.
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
    follower persistence, while remaining lower than the current single-log
    `ClusterServer` under multi-partition concurrency because independent
    partition groups no longer serialize behind one global Raft log and one
    `metadata.json` rewrite.
  - Under `acks=1`, replying after the leader's local write is expected to keep
    latency close to single-broker mode while still replicating asynchronously
    in the background.
- **Per-shard `fdatasync` batching on real disks:** On real NVMe/SSD storage
  (unlike `tmpfs`), coalescing concurrent writes to each dirty partition into
  one `fdatasync` per dirty partition per shard turn — plus one shared
  `fdatasync` for `hard_state.log` across all groups on the shard — is expected
  to reduce `fdatasync` overhead substantially under high client concurrency.
- **Idle group overhead:** Coalesced heartbeats and quiescence are expected to
  keep idle CPU utilization and inter-broker packet rate nearly flat as topic
  and partition counts grow, rather than scaling linearly with partition count.
- **Validation matrix to run post-implementation:** Extend `bench/` with a
  multi-broker harness comparing `nomak` (Multi-Raft, single-shard and
  multi-shard), Jocko, and Apache Kafka across varying broker counts, partition
  counts, replication factors, `acks=1` vs. `acks=all`, and both `tmpfs` (CPU /
  network bound) and real block storage (`fdatasync` bound).

---

## 14. Decisions

Approved design decisions governing this implementation:

1. **Unified partition log (Redpanda-style, no double write):** The Raft log and
   the partition log are the same log. Produced `RecordBatch v2` payloads are
   written once directly into `<data_dir>/topics/<topic>/<partition>/<base>.log`,
   with Raft index/term/control metadata stored alongside in `raft.idx` and
   per-shard `HardState` batched in `shards/<s_id>/hard_state.log`. Per-shard
   poll turns batch appends and issue at most one `fdatasync` per dirty
   partition log per turn.
2. **Consumer groups and committed offsets in Group 0:** `GroupCoordinator`
   state and committed offsets remain replicated through the Group 0 metadata
   Raft group on Shard 0 for now (rather than separate `__consumer_offsets`
   partition Raft groups).
3. **`acks=1` vs. `acks=all` semantics:** `acks=1` replies immediately after
   the leader's local write (matching Kafka); `acks=all` (`-1`) waits for a Raft
   majority quorum (and `min.insync.replicas` when configured above majority).
   Consumers never read past `HW` (committed Raft index).
4. **Explicit controller selection (`--controller-peers`):** Add a
   `--controller-peers` CLI flag to choose which brokers from `--peers` run
   Group 0 as voters (defaulting to all `--peers` when omitted; remaining peers
   follow Group 0 as learners).
5. **Offline migration (`nomak migrate-multiraft`):** Upgrading from the v1
   single-log format uses an offline migration CLI subcommand; live rolling
   v1-to-v2 upgrade is out of scope.
6. **Follower reads (KIP-392) out of scope:** All `Fetch` and `ListOffsets`
   requests are served by the partition leader; follower fetching comes later.
7. **Static `--peers` membership:** Cluster membership is static via `--peers`;
   dynamic broker join/leave is out of scope. Partition replica rebalancing
   operates among the configured static peers.
8. **Idempotent-producer deduplication out of scope:** Per-partition
   `(producer_id, producer_epoch, base_sequence)` deduplication is deferred to
   separate work.

---

## 15. Suggested Phased Implementation Plan

Each phase is scoped to land cleanly with full `blood check`, `blood lint`,
`blood test`, and `verify.spec` coverage before starting the next.

### Phase 1 — `pkg/raft` Multi-Raft Engine Foundations
- Add `PreVote`, `TimeoutNow` leadership transfer, single-step `ConfChange`
  (voters + learners), `snapshot_index`/`snapshot_term` prefix compaction,
  `InstallSnapshotReq`/`Resp`, metadata-only/bounded log tail with external
  payload reader support, and lease/lag tracking to `nomak.raft.Node`.
- Implement `RPC_WIRE_VERSION = 2` (`PeerBatchFrame`: `CoalescedHeartbeatReq/Resp`,
  `RaftMessageBatch`, `PeerHello`, `LeaderStatusBatch`) in `pkg/raft/src/rpc.blood`.
- Extend `pkg/raft/src/raft_spec_tests.blood` and add
  `pkg/raft/src/multiraft_spec_tests.blood` (`verify.spec` safety, liveness,
  `verify.breaks` mutants, and `verify.property`).

### Phase 2 — Unified Partition Log (`raft.idx`, `HW` vs. `LEO`, `hard_state.log`) & `DeleteRecords`
- Extend `Partition` (`pkg/broker/src/partition.blood`) to serve directly as the
  unified Raft + Kafka log:
  - Per-partition `raft.idx` sidecar mapping `raft_index <-> (kafka_base_offset, kafka_next_offset, seg_base_offset, file_pos, byte_len)` and storing inline control entries,
  - Separate `high_watermark` (`committed_next_offset`) vs. `next_offset` (`LEO`),
    capping `Fetch` and `ListOffsets(LATEST)` strictly at `HW`,
  - `leader_epoch` tracked in `BatchIndexEntry` for accurate `ListOffsets`,
  - Conflict suffix truncation across both `raft.idx` and uncommitted
    `.log`/`.index` tails, plus crash-atomic `.log` <-> `raft.idx` tail
    reconciliation on open,
  - Deterministic prefix segment deletion (`advance_log_start_offset`) with
    deferred unlink for active `TxChunk.File` extents, and snapshot reset to
    arbitrary `log_start_offset`.
- Implement linear per-shard `HardStateLog` (`shards/<s_id>/hard_state.log`)
  with batched `fdatasync` and compaction.
- Add Kafka `DeleteRecords` (API key 21, v0–v2) to `pkg/protocol` and `Broker`.

### Phase 3 — Group 0 Controller (`--controller-peers`) + Per-Partition Raft Groups (`--shards 1`)
- Add `--controller-peers` and `--rack` flags to `nomak.broker.Config` and
  `app/src/main.blood`.
- Split `ClusterCommand` into `MetadataCommand` (Group 0 under
  `<data_dir>/meta/raft/` + snapshots) and `PartitionEntry` (per-partition
  unified logs); replicate M5 admin and `GroupCoordinator` mutations through
  Group 0.
- Implement rack-aware replica placement, `PartitionRaftGroup` lifecycle,
  soft-state `LeaderStatusCache` propagation, accurate `MetadataResponse`
  (`leader_id`, `leader_epoch`, `replica_nodes`, `isr_nodes`, `offline_replicas`),
  `acks=0/1/all` + `min.insync.replicas`, monotonic leader leases, deterministic
  retention, and zero-copy `sendfile` `Fetch` inside `ClusterServer`.
- Add `pkg/broker/src/multiraft_broker_spec_tests.blood` and expand
  `pkg/broker/src/cluster_tests.blood` with multi-leader, selective failover,
  `acks=all` durability across leader kill, `min.insync.replicas`,
  `--controller-peers`, and `DeleteRecords`/`InstallSnapshot` loopback tests.

### Phase 4 — Thread-per-Core Composition (`--shards N` in Clustered Mode)
- Lift `Config.validate()`'s `shards > 1` restriction in clustered mode.
- Pin Group 0 to Shard 0 and partition Raft groups (and their linear unified
  `Partition` handles) to `owner_shard(topic_slot, partition_index, S)`, giving
  each shard its own `HardStateLog`, `dirty_partitions` `fdatasync` batching,
  `RaftOutConns`, and `LocalClusterRouteTable`.
- Wire cross-shard `PendingReq` pipelining and `ControlMsg` group
  install/remove barriers, plus automatic startup `hard_state.log` re-bucketing
  when `--shards` changes across restarts.
- Add multi-shard 3-node loopback integration tests.

### Phase 5 — Rebalancing, Quiescence, Offline Migration Tool, & Validation
- Implement Group 0's periodic preferred-leader balancer (`TimeoutNow`) and
  4-stage replica reassignment state machine (among static `--peers`).
- Enable group quiescence with broker-level failure detector wakeup.
- Implement `nomak migrate-multiraft` CLI and fail-closed v1 detection (reusing
  existing partition `.log` segments in place).
- Run full `blood check`, `blood lint`, `blood test`, `compat/kafka-cli/run.py`,
  and `compat/franz-go` verification, plus multi-broker loopback tests for
  leader rebalancing and migration.
