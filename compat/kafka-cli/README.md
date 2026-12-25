# Apache Kafka 4.0.2 Official CLI Compatibility Suite

Runs the official Apache Kafka 4.0.2 CLI tools inside the pinned upstream container image (`docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`) against a live `nomak` broker binary via Podman/Docker Compose.

## Usage

```sh
# Build ./nomak via `blood build nomak.main -o ./nomak` and run all 12 cases
python3 compat/kafka-cli/run.py

# Reuse an existing ./nomak binary
python3 compat/kafka-cli/run.py --skip-build

# Filter to a single case
python3 compat/kafka-cli/run.py --skip-build --filter kafka_consumer_groups
```

## Covered Official Tools & Scenarios

| Case | Official Kafka 4.0.2 Tool | What It Exercises |
|---|---|---|
| `kafka_broker_api_versions` | `kafka-broker-api-versions.sh` | KIP-511 `ApiVersions` handshake and all 24 advertised APIs |
| `kafka_topics` | `kafka-topics.sh` | `--create` (3p, RF=1, topic config), `--list`, `--describe`, `--alter --partitions 6`, `--delete` |
| `kafka_configs` | `kafka-configs.sh` | Topic and broker `--add-config`, `--describe` / `--describe --all`, `--delete-config` |
| `kafka_console_producer_consumer` | `kafka-console-producer.sh`, `kafka-console-consumer.sh` | Keyed produce (`enable.idempotence=true`, `acks=all`) and group consume (`--from-beginning`) |
| `kafka_compressed_passthrough` | `kafka-console-producer.sh`, `kafka-console-consumer.sh` | End-to-end RecordBatch v2 passthrough for `gzip`, `snappy`, `lz4`, and `zstd` |
| `kafka_verifiable_producer` | `kafka-verifiable-producer.sh` | 150 idempotent records (`acks=-1`) spread across 3 partitions with zero send errors |
| `kafka_verifiable_consumer_classic` | `kafka-verifiable-consumer.sh` | Classic group protocol (`--group-protocol classic`), assignment, exact value match, offset commit |
| `kafka_get_offsets` | `kafka-get-offsets.sh` | `ListOffsets` earliest (`-2`) and latest (`-1`) across all partitions |
| `kafka_consumer_groups_classic` | `kafka-consumer-groups.sh` | `--list`, `--describe`, `--state`, live `--members`, `--reset-offsets --to-earliest --execute`, `--delete-offsets`, `--delete` |
| `kafka_producer_perf_test` | `kafka-producer-perf-test.sh` | 1,000 records (256B, `acks=all`, `compression.type=lz4`, idempotent producer) |
| `kafka_consumer_perf_classic` | `kafka-consumer-perf-test.sh` | 1,000 records consumed in a classic consumer group with CSV verification |
| `broker_restart_persistence` | `nomak` restart + `kafka-topics.sh` + `kafka-consumer-groups.sh` | Container restart durability of topics, log records, and committed offsets |

## Documented Inapplicable Cases (Out of Current `nomak` Scope)

The following tools from multi-broker/enterprise Kafka CLI matrices are intentionally excluded because the corresponding protocol subsystems are not implemented in `nomak` yet:

- **KIP-848 next-gen consumer group protocol (`--group-protocol consumer`):** `nomak` implements the classic consumer group protocol (`JoinGroup`/`SyncGroup`/`Heartbeat`/`LeaveGroup`) and does not implement `ConsumerGroupHeartbeat` (API 68) or `ConsumerGroupDescribe` (API 69).
- **`kafka-acls.sh`:** ACL APIs (`DescribeAcls` 29, `CreateAcls` 30, `DeleteAcls` 31) are not implemented.
- **Client quotas (`kafka-configs.sh --entity-type clients|users` / `kafka-client-quotas.sh`):** Quota APIs (`DescribeClientQuotas` 48, `AlterClientQuotas` 49) are not implemented (and Apache Kafka 4.0.2 does not ship `kafka-client-quotas.sh`).
- **`kafka-transactions.sh`:** Transactional coordinator APIs (`AddPartitionsToTxn`, `EndTxn`, `DescribeTransactions`, `ListTransactions`, `DescribeProducers`) are not implemented; `InitProducerId` supports idempotent producers and monotonic producer IDs.
- **`kafka-delete-records.sh`:** `DeleteRecords` (API 21) is not implemented.
- **`kafka-log-dirs.sh`:** `DescribeLogDirs` (API 35) is not implemented.
- **`kafka-metadata-quorum.sh`:** KRaft `DescribeQuorum` (API 55) is not implemented.
- **`kafka-reassign-partitions.sh` & `kafka-leader-election.sh`:** Multi-broker partition reassignment (`AlterPartitionReassignments` 45, `ListPartitionReassignments` 46) and preferred leader election (`ElectLeaders` 43) do not apply to a single-broker harness and are not yet implemented.
