#!/usr/bin/env python3
"""Official Apache Kafka 4.0.2 CLI compatibility suite against a live nomak broker."""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

KAFKA_VERSION = "4.0.2"
KAFKA_IMAGE = (
    "docker.io/apache/kafka:4.0.2@"
    "sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f"
)
PROJECT_NAME = f"nomak-compat-cli-{os.getpid()}"
BOOTSTRAP = "nomak:9092"
KAFKA_BIN = "/opt/kafka/bin"

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
COMPOSE_FILE = SCRIPT_DIR / "docker-compose.yml"
DEFAULT_NOMAK_BIN = REPO_ROOT / "nomak"


class TestFailure(Exception):
    """Raised when a test assertion fails."""


class TestSkip(Exception):
    """Raised when a test case is skipped with an explicit cause."""


@dataclass
class CaseResult:
    name: str
    tool: str
    protocol: str
    status: str  # PASS | FAIL | SKIP
    duration_s: float
    detail: str


def resolve_blood_bin() -> str:
    env_bin = os.environ.get("BLOOD_BIN")
    if env_bin:
        return env_bin
    found = shutil.which("blood")
    if found:
        return found
    home_bin = Path.home() / ".blood" / "bin" / "blood"
    if home_bin.exists():
        return str(home_bin)
    return "blood"


class Harness:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.nomak_bin = Path(args.nomak_bin).resolve()
        self.env = os.environ.copy()
        self.env["NOMAK_BIN"] = str(self.nomak_bin)
        self.env["PODMAN_COMPOSE_WARNING_LOGS"] = "false"
        self.acked_verifiable_values: set[str] = set()
        self.acked_verifiable_count: int = 0

    def compose(
        self, *cmd_args: str, timeout: int = 120, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            *cmd_args,
        ]
        proc = subprocess.run(
            cmd,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
                f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            )
        return proc

    def build_nomak_binary(self) -> None:
        blood_bin = resolve_blood_bin()
        cmd = [blood_bin, "build", "nomak.main", "-o", str(self.nomak_bin)]
        print(f"[harness] Building nomak binary ({' '.join(cmd)}) ...", flush=True)
        proc = subprocess.run(cmd, cwd=str(REPO_ROOT), env=self.env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"blood build failed with exit code {proc.returncode}")

    def up(self) -> None:
        if not self.nomak_bin.exists():
            raise RuntimeError(
                f"nomak binary not found at {self.nomak_bin}; build it or omit --skip-build"
            )
        print(
            "[harness] Starting nomak broker + Apache Kafka 4.0.2 tools ...",
            flush=True,
        )
        self.compose("up", "-d", "--wait", timeout=180)
        self.wait_for_broker(timeout=30)

    def down(self) -> None:
        self.compose("down", "-v", timeout=120, check=False)

    def dump_broker_logs(self) -> None:
        proc = self.compose("logs", "--tail", "120", "nomak", check=False)
        print(f"\n--- nomak logs (tail 120) ---\n{proc.stdout}{proc.stderr}", flush=True)

    def wait_for_broker(self, timeout: int = 30) -> None:
        deadline = time.monotonic() + timeout
        last_err = ""
        while time.monotonic() < deadline:
            proc = self.kafka_tool(
                "kafka-broker-api-versions.sh",
                ["--bootstrap-server", BOOTSTRAP],
                timeout=15,
            )
            if proc.returncode == 0 and "ApiVersions" in proc.stdout:
                print("[harness] nomak broker ready", flush=True)
                return
            last_err = (proc.stdout + "\n" + proc.stderr).strip()
            time.sleep(0.5)
        raise RuntimeError(f"Timed out waiting for nomak broker: {last_err}")

    def kafka_exec(
        self,
        cmd_args: list[str],
        *,
        timeout: int = 60,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            "exec",
            "-T",
            "kafka-tools",
            *cmd_args,
        ]
        try:
            return subprocess.run(
                cmd,
                env=self.env,
                input=stdin_text,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            out = (
                exc.stdout.decode()
                if isinstance(exc.stdout, bytes)
                else (exc.stdout or "")
            )
            err = (
                exc.stderr.decode()
                if isinstance(exc.stderr, bytes)
                else (exc.stderr or "")
            )
            raise TestFailure(
                f"Timed out after {timeout}s running {' '.join(cmd_args)}\n"
                f"stdout: {out[-500:]}\nstderr: {err[-500:]}"
            ) from exc

    def kafka_tool(
        self,
        script: str,
        tool_args: list[str],
        *,
        timeout: int = 60,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return self.kafka_exec(
            [f"{KAFKA_BIN}/{script}", *tool_args],
            timeout=timeout,
            stdin_text=stdin_text,
        )

    def start_background_kafka_tool(
        self, script: str, tool_args: list[str]
    ) -> subprocess.Popen[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            "exec",
            "-T",
            "kafka-tools",
            "sh",
            "-ec",
            'echo $$ > /tmp/live-consumer.pid; exec "$@"',
            "_",
            f"{KAFKA_BIN}/{script}",
            *tool_args,
        ]
        return subprocess.Popen(
            cmd,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    @staticmethod
    def assert_ok(proc: subprocess.CompletedProcess[str], context: str) -> None:
        if proc.returncode != 0:
            combined = "\n".join(
                part.strip()
                for part in (proc.stdout, proc.stderr)
                if part and part.strip()
            )
            lines = [
                ln
                for ln in combined.splitlines()
                if "Executing external compose provider" not in ln
                and not ln.startswith("Error: executing /usr/lib/docker/cli-plugins/")
            ]
            detail = "\n".join(lines).strip()
            if len(detail) > 1500:
                detail = detail[:1500] + " ..."
            raise TestFailure(f"{context} failed (exit {proc.returncode}): {detail}")

    @staticmethod
    def parse_topic_describe(output: str) -> dict[str, Any]:
        header: dict[str, Any] = {}
        partitions: list[dict[str, Any]] = []
        for raw_line in output.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            if line.startswith("Topic:") and "PartitionCount:" in line:
                for token in raw_line.strip().split("\t"):
                    if ":" in token:
                        k, v = token.split(":", 1)
                        header[k.strip()] = v.strip()
            elif "Partition:" in line and "Leader:" in line:
                part: dict[str, Any] = {}
                for token in raw_line.strip().split("\t"):
                    if ":" in token:
                        k, v = token.split(":", 1)
                        part[k.strip()] = v.strip()
                partitions.append(
                    {
                        "partition": int(part["Partition"]),
                        "leader": int(part["Leader"]),
                        "replicas": [int(x) for x in part["Replicas"].split(",") if x],
                        "isr": [int(x) for x in part["Isr"].split(",") if x],
                    }
                )
        if not header:
            raise TestFailure(f"Could not parse kafka-topics --describe header:\n{output}")
        return {
            "topic": header.get("Topic"),
            "topic_id": header.get("TopicId"),
            "partition_count": int(header["PartitionCount"]),
            "replication_factor": int(header["ReplicationFactor"]),
            "configs": header.get("Configs", ""),
            "partitions": sorted(partitions, key=lambda p: p["partition"]),
        }

    @staticmethod
    def parse_json_lines(output: str) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for line in output.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                events.append(obj)
        return events

    @staticmethod
    def parse_table(output: str, required_headers: set[str]) -> list[dict[str, str]]:
        lines = [ln for ln in output.splitlines() if ln.strip()]
        header_idx = None
        headers: list[str] = []
        tab_mode = False
        for i, ln in enumerate(lines):
            if "\t" in ln:
                cols = [c.strip() for c in ln.split("\t") if c.strip()]
                if required_headers.issubset(set(cols)):
                    header_idx = i
                    headers = cols
                    tab_mode = True
                    break
            cols = re.split(r"\s+", ln.strip())
            if required_headers.issubset(set(cols)):
                header_idx = i
                headers = cols
                break
        if header_idx is None:
            raise TestFailure(
                f"Expected table headers {sorted(required_headers)} not found in:\n{output}"
            )
        rows: list[dict[str, str]] = []
        for ln in lines[header_idx + 1 :]:
            if tab_mode and "\t" in ln:
                raw_cols = [c.strip() for c in ln.split("\t")]
                if len(raw_cols) < len(headers):
                    raw_cols.extend([""] * (len(headers) - len(raw_cols)))
                cols = raw_cols[: len(headers)]
            else:
                cols = re.split(r"\s+", ln.strip(), maxsplit=len(headers) - 1)
                if len(cols) < len(headers):
                    continue
            if any(cols):
                rows.append(dict(zip(headers, cols)))
        return rows

    def ensure_topic(
        self,
        topic: str,
        *,
        partitions: int = 3,
        rf: int = 1,
        configs: list[str] | None = None,
    ) -> None:
        args = [
            "--bootstrap-server",
            BOOTSTRAP,
            "--create",
            "--if-not-exists",
            "--topic",
            topic,
            "--partitions",
            str(partitions),
            "--replication-factor",
            str(rf),
        ]
        for cfg in configs or []:
            args.extend(["--config", cfg])
        proc = self.kafka_tool("kafka-topics.sh", args)
        self.assert_ok(proc, f"create topic {topic}")

    # ------------------------------------------------------------------
    # Test Cases
    # ------------------------------------------------------------------

    def test_kafka_broker_api_versions(self) -> str:
        proc = self.kafka_tool(
            "kafka-broker-api-versions.sh",
            ["--bootstrap-server", BOOTSTRAP],
        )
        self.assert_ok(proc, "kafka-broker-api-versions")
        required = (
            "Produce(0)",
            "Fetch(1)",
            "ListOffsets(2)",
            "Metadata(3)",
            "OffsetCommit(8)",
            "OffsetFetch(9)",
            "FindCoordinator(10)",
            "JoinGroup(11)",
            "Heartbeat(12)",
            "LeaveGroup(13)",
            "SyncGroup(14)",
            "DescribeGroups(15)",
            "ListGroups(16)",
            "ApiVersions(18)",
            "CreateTopics(19)",
            "DeleteTopics(20)",
            "InitProducerId(22)",
            "DescribeConfigs(32)",
            "AlterConfigs(33)",
            "CreatePartitions(37)",
            "DeleteGroups(42)",
            "IncrementalAlterConfigs(44)",
            "OffsetDelete(47)",
            "DescribeCluster(60)",
        )
        missing = [name for name in required if name not in proc.stdout]
        if missing:
            raise TestFailure(
                f"Missing advertised APIs in kafka-broker-api-versions: {missing}\n{proc.stdout}"
            )
        return f"verified {len(required)} core APIs advertised on {BOOTSTRAP}"

    def test_kafka_topics(self) -> str:
        topic = "compat-topics-t1"
        proc = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--create",
                "--topic",
                topic,
                "--partitions",
                "3",
                "--replication-factor",
                "1",
                "--config",
                "retention.ms=86400000",
            ],
        )
        self.assert_ok(proc, "kafka-topics --create")

        proc_list = self.kafka_tool(
            "kafka-topics.sh", ["--bootstrap-server", BOOTSTRAP, "--list"]
        )
        self.assert_ok(proc_list, "kafka-topics --list")
        topics = [ln.strip() for ln in proc_list.stdout.splitlines() if ln.strip()]
        if topic not in topics:
            raise TestFailure(f"Topic {topic} missing from --list: {topics}")

        proc_desc = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(proc_desc, "kafka-topics --describe")
        info = self.parse_topic_describe(proc_desc.stdout)
        if info["partition_count"] != 3 or info["replication_factor"] != 1:
            raise TestFailure(f"Unexpected topic metadata: {info}")
        if "retention.ms=86400000" not in info["configs"]:
            raise TestFailure(
                f"Expected retention.ms=86400000 in configs: {info['configs']}"
            )
        if len(info["partitions"]) != 3:
            raise TestFailure(
                f"Expected 3 partition entries, got {len(info['partitions'])}"
            )
        for p in info["partitions"]:
            if p["leader"] != 1 or p["replicas"] != [1] or p["isr"] != [1]:
                raise TestFailure(f"Unexpected partition assignment: {p}")

        proc_alter = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--topic",
                topic,
                "--partitions",
                "6",
            ],
        )
        self.assert_ok(proc_alter, "kafka-topics --alter --partitions 6")

        proc_desc2 = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(proc_desc2, "kafka-topics --describe after alter")
        info2 = self.parse_topic_describe(proc_desc2.stdout)
        if info2["partition_count"] != 6 or len(info2["partitions"]) != 6:
            raise TestFailure(f"Expected 6 partitions after alter, got: {info2}")

        proc_del = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--delete", "--topic", topic],
        )
        self.assert_ok(proc_del, "kafka-topics --delete")

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            p = self.kafka_tool(
                "kafka-topics.sh", ["--bootstrap-server", BOOTSTRAP, "--list"]
            )
            self.assert_ok(p, "kafka-topics --list after delete")
            if topic not in [ln.strip() for ln in p.stdout.splitlines() if ln.strip()]:
                return "create(3p/RF=1+config), list, describe, alter(->6p), delete verified"
            time.sleep(0.3)
        raise TestFailure(f"Topic {topic} still listed after delete")

    def test_kafka_configs(self) -> str:
        topic = "compat-configs-t1"
        self.ensure_topic(topic, partitions=3, rf=1)

        proc_add = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
                "--add-config",
                "retention.ms=43200000,max.message.bytes=2097152",
            ],
        )
        self.assert_ok(proc_add, "kafka-configs alter topic --add-config")

        proc_desc = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
            ],
        )
        self.assert_ok(proc_desc, "kafka-configs describe topic")
        out = proc_desc.stdout
        if "retention.ms=43200000" not in out or "max.message.bytes=2097152" not in out:
            raise TestFailure(
                f"Expected topic configs missing in describe output:\n{out}"
            )

        proc_del = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
                "--delete-config",
                "retention.ms",
            ],
        )
        self.assert_ok(proc_del, "kafka-configs alter topic --delete-config")

        proc_desc2 = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
            ],
        )
        self.assert_ok(proc_desc2, "kafka-configs describe topic after delete")
        if "retention.ms=43200000" in proc_desc2.stdout:
            raise TestFailure(f"retention.ms not removed:\n{proc_desc2.stdout}")
        if "max.message.bytes=2097152" not in proc_desc2.stdout:
            raise TestFailure(
                f"max.message.bytes unexpectedly lost:\n{proc_desc2.stdout}"
            )

        proc_broker = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--all",
                "--entity-type",
                "brokers",
                "--entity-name",
                "1",
            ],
        )
        self.assert_ok(proc_broker, "kafka-configs describe broker 1")
        if "broker.id=1" not in proc_broker.stdout:
            raise TestFailure(
                f"Expected broker.id=1 in broker describe:\n{proc_broker.stdout}"
            )

        proc_b_add = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "brokers",
                "--entity-name",
                "1",
                "--add-config",
                "log.segment.bytes=33554432",
            ],
        )
        self.assert_ok(proc_b_add, "kafka-configs alter broker --add-config")

        proc_b_desc = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "brokers",
                "--entity-name",
                "1",
            ],
        )
        self.assert_ok(proc_b_desc, "kafka-configs describe broker dynamic")
        if "log.segment.bytes=33554432" not in proc_b_desc.stdout:
            raise TestFailure(
                f"Expected dynamic broker config missing:\n{proc_b_desc.stdout}"
            )

        proc_b_del = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "brokers",
                "--entity-name",
                "1",
                "--delete-config",
                "log.segment.bytes",
            ],
        )
        self.assert_ok(proc_b_del, "kafka-configs alter broker --delete-config")

        return "topic add/describe/delete-config and broker describe/alter/delete-config verified"

    def test_kafka_console_producer_consumer(self) -> str:
        topic = "compat-console-rw"
        group = "compat-console-group"
        self.ensure_topic(topic, partitions=3, rf=1)

        messages = [f"k{i}:msg-{i:03d}" for i in range(30)]
        stdin_payload = "\n".join(messages) + "\n"

        proc_prod = self.kafka_tool(
            "kafka-console-producer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--property",
                "parse.key=true",
                "--property",
                "key.separator=:",
                "--producer-property",
                "enable.idempotence=true",
                "--producer-property",
                "acks=all",
            ],
            stdin_text=stdin_payload,
            timeout=60,
        )
        self.assert_ok(proc_prod, "kafka-console-producer")

        proc_cons = self.kafka_tool(
            "kafka-console-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group",
                group,
                "--from-beginning",
                "--max-messages",
                str(len(messages)),
                "--timeout-ms",
                "15000",
                "--property",
                "print.key=true",
                "--property",
                "key.separator=:",
            ],
            timeout=60,
        )
        self.assert_ok(proc_cons, "kafka-console-consumer")

        received = [
            ln.strip()
            for ln in proc_cons.stdout.splitlines()
            if ln.strip() and not ln.startswith("Processed a total of")
        ]
        if len(received) != len(messages) or set(received) != set(messages):
            raise TestFailure(
                f"Console round-trip mismatch: sent={len(messages)}, got={len(received)}, "
                f"sample={received[:5]}"
            )
        return f"produced & consumed {len(received)}/{len(messages)} keyed messages (idempotent acks=all)"

    def test_kafka_compressed_passthrough(self) -> str:
        codecs = ("gzip", "snappy", "lz4", "zstd")
        for codec in codecs:
            topic = f"compat-comp-{codec}"
            self.ensure_topic(topic, partitions=2, rf=1)
            messages = [f"{codec}-payload-{i:03d}" for i in range(25)]
            proc_prod = self.kafka_tool(
                "kafka-console-producer.sh",
                [
                    "--bootstrap-server",
                    BOOTSTRAP,
                    "--topic",
                    topic,
                    "--compression-codec",
                    codec,
                    "--producer-property",
                    "acks=all",
                    "--producer-property",
                    "linger.ms=10",
                ],
                stdin_text="\n".join(messages) + "\n",
                timeout=60,
            )
            self.assert_ok(proc_prod, f"kafka-console-producer ({codec})")

            proc_cons = self.kafka_tool(
                "kafka-console-consumer.sh",
                [
                    "--bootstrap-server",
                    BOOTSTRAP,
                    "--topic",
                    topic,
                    "--from-beginning",
                    "--max-messages",
                    str(len(messages)),
                    "--timeout-ms",
                    "15000",
                ],
                timeout=60,
            )
            self.assert_ok(proc_cons, f"kafka-console-consumer ({codec})")
            received = [
                ln.strip()
                for ln in proc_cons.stdout.splitlines()
                if ln.strip() and not ln.startswith("Processed a total of")
            ]
            if len(received) != len(messages) or set(received) != set(messages):
                raise TestFailure(
                    f"Compressed passthrough mismatch for {codec}: sent={len(messages)}, got={len(received)}"
                )
        return "all 4 codecs (gzip, snappy, lz4, zstd) x 25 records round-tripped verbatim"

    def test_kafka_verifiable_producer(self) -> str:
        topic = "compat-verifiable"
        self.ensure_topic(topic, partitions=3, rf=1)
        expected = 150
        proc = self.kafka_tool(
            "kafka-verifiable-producer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--max-messages",
                str(expected),
                "--acks",
                "-1",
                "--value-prefix",
                "42",
                "--repeating-keys",
                "10",
            ],
            timeout=60,
        )
        self.assert_ok(proc, "kafka-verifiable-producer")
        events = self.parse_json_lines(proc.stdout)
        errors = [e for e in events if e.get("name") == "producer_send_error"]
        if errors:
            raise TestFailure(f"Producer reported {len(errors)} send errors: {errors[:3]}")
        acked = [e for e in events if e.get("name") == "producer_send_success"]
        values = {str(e.get("value")) for e in acked}
        expected_values = {f"42.{i}" for i in range(expected)}
        if len(acked) != expected or values != expected_values:
            raise TestFailure(
                f"Acked mismatch: got {len(acked)} events ({len(values)} unique), expected {expected}"
            )
        partitions_used = {int(e["partition"]) for e in acked if "partition" in e}
        if partitions_used != {0, 1, 2}:
            raise TestFailure(
                f"Expected records across all 3 partitions {{0,1,2}}, got {sorted(partitions_used)}"
            )
        self.acked_verifiable_values = values
        self.acked_verifiable_count = len(acked)
        return f"acked={len(acked)}/{expected}, errors=0, partitions={sorted(partitions_used)}"

    def test_kafka_verifiable_consumer_classic(self) -> str:
        if self.acked_verifiable_count == 0:
            raise TestFailure("Prerequisite verifiable producer acked 0 records")
        topic = "compat-verifiable"
        group_id = "compat-vc-classic"
        expected = self.acked_verifiable_count
        proc = self.kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                group_id,
                "--group-protocol",
                "classic",
                "--max-messages",
                str(expected),
                "--reset-policy",
                "earliest",
                "--verbose",
            ],
            timeout=60,
        )
        self.assert_ok(proc, "kafka-verifiable-consumer (classic)")
        events = self.parse_json_lines(proc.stdout)
        assigned: set[int] = set()
        for e in events:
            if e.get("name") == "partitions_assigned":
                for p in e.get("partitions", []):
                    if p.get("topic") == topic:
                        assigned.add(int(p["partition"]))
        if assigned != {0, 1, 2}:
            raise TestFailure(
                f"Expected partitions {{0, 1, 2}} assigned, got {sorted(assigned)} "
                f"(events={[e.get('name') for e in events]})"
            )
        consumed_batches = [e for e in events if e.get("name") == "records_consumed"]
        total_count = sum(int(e.get("count", 0)) for e in consumed_batches)
        record_values = {
            str(e.get("value")) for e in events if e.get("name") == "record_data"
        }
        if total_count != expected:
            raise TestFailure(
                f"Consumed count mismatch (classic): consumed={total_count}, acked={expected}"
            )
        if record_values != self.acked_verifiable_values:
            missing = len(self.acked_verifiable_values - record_values)
            extra = len(record_values - self.acked_verifiable_values)
            raise TestFailure(
                f"Consumed value set mismatch (classic): missing={missing}, extra={extra}"
            )
        commits = [
            e
            for e in events
            if e.get("name") == "offsets_committed" and e.get("success") is True
        ]
        if not commits:
            non_rec = [e for e in events if e.get("name") != "record_data"]
            raise TestFailure(
                f"No successful offsets_committed event (classic); non-record events={non_rec}"
            )
        return (
            f"protocol=classic, acked==consumed=={total_count}, "
            f"assigned={sorted(assigned)}, commits={len(commits)}"
        )

    def test_kafka_get_offsets(self) -> str:
        topic = "compat-verifiable"
        expected = self.acked_verifiable_count
        if expected == 0:
            raise TestFailure("Prerequisite verifiable topic has 0 records")

        proc_earliest = self.kafka_tool(
            "kafka-get-offsets.sh",
            ["--bootstrap-server", BOOTSTRAP, "--topic", topic, "--time", "-2"],
        )
        self.assert_ok(proc_earliest, "kafka-get-offsets --time -2")
        earliest_map: dict[int, int] = {}
        for ln in proc_earliest.stdout.splitlines():
            ln = ln.strip()
            if ln.startswith(f"{topic}:"):
                _, p_s, off_s = ln.split(":")
                earliest_map[int(p_s)] = int(off_s)
        if earliest_map != {0: 0, 1: 0, 2: 0}:
            raise TestFailure(f"Unexpected earliest offsets: {earliest_map}")

        proc_latest = self.kafka_tool(
            "kafka-get-offsets.sh",
            ["--bootstrap-server", BOOTSTRAP, "--topic", topic, "--time", "-1"],
        )
        self.assert_ok(proc_latest, "kafka-get-offsets --time -1")
        latest_map: dict[int, int] = {}
        for ln in proc_latest.stdout.splitlines():
            ln = ln.strip()
            if ln.startswith(f"{topic}:"):
                _, p_s, off_s = ln.split(":")
                latest_map[int(p_s)] = int(off_s)
        if set(latest_map.keys()) != {0, 1, 2} or sum(latest_map.values()) != expected:
            raise TestFailure(
                f"Unexpected latest offsets (expected sum {expected}): {latest_map}"
            )
        return f"earliest={earliest_map}, latest={latest_map} (sum={sum(latest_map.values())})"

    def test_kafka_consumer_groups_classic(self) -> str:
        topic = "compat-verifiable"
        group_id = "compat-vc-classic"
        expected = self.acked_verifiable_count
        if expected == 0:
            raise TestFailure("Prerequisite verifiable topic has 0 records")

        proc_list = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list"],
        )
        self.assert_ok(proc_list, "kafka-consumer-groups --list")
        groups = [ln.strip() for ln in proc_list.stdout.splitlines() if ln.strip()]
        if group_id not in groups:
            raise TestFailure(f"Group {group_id} missing from --list: {groups}")

        proc_desc = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--group", group_id],
        )
        self.assert_ok(proc_desc, "kafka-consumer-groups --describe")
        rows = self.parse_table(
            proc_desc.stdout,
            {"GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LOG-END-OFFSET", "LAG"},
        )
        topic_rows = [r for r in rows if r["TOPIC"] == topic]
        if len(topic_rows) != 3:
            raise TestFailure(
                f"Expected 3 partition rows for {group_id}, got {len(topic_rows)}:\n{proc_desc.stdout}"
            )
        committed_sum = sum(int(r["CURRENT-OFFSET"]) for r in topic_rows)
        leo_sum = sum(int(r["LOG-END-OFFSET"]) for r in topic_rows)
        lag_sum = sum(int(r["LAG"]) for r in topic_rows)
        if committed_sum != expected or leo_sum != expected or lag_sum != 0:
            raise TestFailure(
                f"Offset/lag mismatch for {group_id}: committed={committed_sum}, "
                f"leo={leo_sum}, lag={lag_sum}, expected={expected}\n{proc_desc.stdout}"
            )

        proc_state = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--group",
                group_id,
                "--state",
            ],
        )
        self.assert_ok(proc_state, "kafka-consumer-groups --describe --state")
        state_rows = self.parse_table(proc_state.stdout, {"GROUP", "STATE"})
        if not any(r["GROUP"] == group_id for r in state_rows):
            raise TestFailure(f"Group {group_id} missing from --state:\n{proc_state.stdout}")

        # Verify live --describe --members with an active consumer in a separate group
        live_group = f"{group_id}-live"
        bg = self.start_background_kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                live_group,
                "--group-protocol",
                "classic",
                "--reset-policy",
                "latest",
            ],
        )
        members_verified = False
        try:
            deadline = time.monotonic() + 20
            last_out = ""
            while time.monotonic() < deadline:
                pm = self.kafka_tool(
                    "kafka-consumer-groups.sh",
                    [
                        "--bootstrap-server",
                        BOOTSTRAP,
                        "--describe",
                        "--group",
                        live_group,
                        "--members",
                    ],
                )
                last_out = pm.stdout + pm.stderr
                if pm.returncode == 0 and "#PARTITIONS" in pm.stdout:
                    mrows = self.parse_table(
                        pm.stdout, {"GROUP", "CONSUMER-ID", "#PARTITIONS"}
                    )
                    if any(
                        r["GROUP"] == live_group and int(r["#PARTITIONS"]) == 3
                        for r in mrows
                    ):
                        members_verified = True
                        break
                time.sleep(0.5)
            if not members_verified:
                raise TestFailure(
                    f"Live --describe --members did not show 3 assigned partitions:\n{last_out}"
                )
        finally:
            if bg.poll() is None:
                stopped = self.kafka_exec(
                    ["sh", "-ec", 'kill -TERM "$(cat /tmp/live-consumer.pid)"']
                )
                self.assert_ok(stopped, "stop live consumer in client container")
            bg.communicate(timeout=30)

        # Reset offsets to earliest on the idle group
        proc_reset = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--group",
                group_id,
                "--topic",
                topic,
                "--reset-offsets",
                "--to-earliest",
                "--execute",
            ],
        )
        self.assert_ok(proc_reset, "kafka-consumer-groups --reset-offsets")

        proc_desc_after = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--group", group_id],
        )
        self.assert_ok(proc_desc_after, "kafka-consumer-groups --describe after reset")
        rows_after = self.parse_table(
            proc_desc_after.stdout,
            {"GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LAG"},
        )
        after_topic_rows = [r for r in rows_after if r["TOPIC"] == topic]
        if {int(r["PARTITION"]) for r in after_topic_rows} != {0, 1, 2} or any(
            int(r["CURRENT-OFFSET"]) != 0 for r in after_topic_rows
        ):
            raise TestFailure(
                f"Offsets were not reset to 0 (reset stdout={proc_reset.stdout!r}, "
                f"stderr={proc_reset.stderr!r}):\n{proc_desc_after.stdout}"
            )

        proc_del_off = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--delete-offsets",
                "--group",
                group_id,
                "--topic",
                topic,
            ],
        )
        self.assert_ok(proc_del_off, "kafka-consumer-groups --delete-offsets")
        if "Successful" not in proc_del_off.stdout:
            raise TestFailure(
                f"Expected Successful in --delete-offsets:\n{proc_del_off.stdout}"
            )

        proc_del_grp = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--delete", "--group", group_id],
        )
        self.assert_ok(proc_del_grp, "kafka-consumer-groups --delete")

        proc_list2 = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list"],
        )
        self.assert_ok(proc_list2, "kafka-consumer-groups --list after delete")
        if group_id in [
            ln.strip() for ln in proc_list2.stdout.splitlines() if ln.strip()
        ]:
            raise TestFailure(f"Group {group_id} still listed after delete")

        return (
            "protocol=classic: list, describe(offsets/lag=0), --state, "
            "live --members(3p), reset-offsets, delete-offsets, delete verified"
        )

    def test_kafka_producer_perf_test(self) -> str:
        topic = "compat-perf"
        self.ensure_topic(topic, partitions=3, rf=1)
        proc = self.kafka_tool(
            "kafka-producer-perf-test.sh",
            [
                "--topic",
                topic,
                "--num-records",
                "1000",
                "--record-size",
                "256",
                "--throughput",
                "-1",
                "--producer-props",
                f"bootstrap.servers={BOOTSTRAP}",
                "acks=all",
                "compression.type=lz4",
            ],
            timeout=60,
        )
        self.assert_ok(proc, "kafka-producer-perf-test")
        summary_lines = [
            ln.strip() for ln in proc.stdout.splitlines() if "records sent" in ln
        ]
        if not summary_lines:
            raise TestFailure(f"No summary line found:\n{proc.stdout}")
        last = summary_lines[-1]
        m = re.match(r"^(\d+)\s+records sent,\s+([0-9.]+)\s+records/sec", last)
        if not m or int(m.group(1)) != 1000:
            raise TestFailure(f"Expected 1000 records sent, got: {last}")
        return f"1000 records sent (lz4, acks=all, {m.group(2)} rec/s)"

    def test_kafka_consumer_perf_classic(self) -> str:
        topic = "compat-perf"
        group_id = "compat-perf-classic"
        args = [
            "--bootstrap-server",
            BOOTSTRAP,
            "--topic",
            topic,
            "--messages",
            "1000",
            "--group",
            group_id,
            "--timeout",
            "20000",
        ]
        proc = self.kafka_tool("kafka-consumer-perf-test.sh", args, timeout=60)
        self.assert_ok(proc, "kafka-consumer-perf-test (classic)")
        csv_lines = [
            ln.strip()
            for ln in proc.stdout.splitlines()
            if "," in ln and not ln.strip().startswith("WARNING")
        ]
        if len(csv_lines) < 2:
            raise TestFailure(f"Expected CSV header + row in output:\n{proc.stdout}")
        reader = csv.DictReader(io.StringIO("\n".join(csv_lines[-2:])))
        rows = [{k.strip(): v.strip() for k, v in row.items() if k} for row in reader]
        if not rows or "data.consumed.in.nMsg" not in rows[0]:
            raise TestFailure(f"Failed to parse consumer perf CSV:\n{proc.stdout}")
        n_msg = int(rows[0]["data.consumed.in.nMsg"])
        if n_msg != 1000:
            raise TestFailure(
                f"Expected exactly 1000 consumed messages, got {n_msg}: {rows[0]}"
            )
        return f"protocol=classic, consumed={n_msg} msgs ({rows[0].get('nMsg.sec', '?')} msg/s)"

    def test_broker_restart_persistence(self) -> str:
        topic = "compat-console-rw"
        group = "compat-console-group"

        self.compose("restart", "nomak", timeout=60)
        self.wait_for_broker(timeout=30)

        proc_list = self.kafka_tool(
            "kafka-topics.sh", ["--bootstrap-server", BOOTSTRAP, "--list"]
        )
        self.assert_ok(proc_list, "kafka-topics --list after restart")
        if topic not in [ln.strip() for ln in proc_list.stdout.splitlines() if ln.strip()]:
            raise TestFailure(f"Topic {topic} lost across restart: {proc_list.stdout}")

        proc_desc = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--group", group],
        )
        self.assert_ok(proc_desc, "kafka-consumer-groups --describe after restart")
        rows = self.parse_table(
            proc_desc.stdout,
            {"GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LOG-END-OFFSET", "LAG"},
        )
        topic_rows = [r for r in rows if r["TOPIC"] == topic]
        committed_sum = sum(int(r["CURRENT-OFFSET"]) for r in topic_rows)
        leo_sum = sum(int(r["LOG-END-OFFSET"]) for r in topic_rows)
        if committed_sum != 30 or leo_sum != 30:
            raise TestFailure(
                f"Restart offset/data mismatch for {group}: committed={committed_sum}, leo={leo_sum}\n{proc_desc.stdout}"
            )
        return f"nomak restarted cleanly; topic={topic} and group={group} (committed=30/30) persisted"

    def all_cases(self) -> list[tuple[str, str, str, Callable[[], str]]]:
        return [
            (
                "kafka_broker_api_versions",
                "kafka-broker-api-versions.sh",
                "admin",
                self.test_kafka_broker_api_versions,
            ),
            ("kafka_topics", "kafka-topics.sh", "admin", self.test_kafka_topics),
            ("kafka_configs", "kafka-configs.sh", "admin", self.test_kafka_configs),
            (
                "kafka_console_producer_consumer",
                "kafka-console-producer.sh + kafka-console-consumer.sh",
                "classic",
                self.test_kafka_console_producer_consumer,
            ),
            (
                "kafka_compressed_passthrough",
                "kafka-console-producer.sh + kafka-console-consumer.sh (compression)",
                "passthrough",
                self.test_kafka_compressed_passthrough,
            ),
            (
                "kafka_verifiable_producer",
                "kafka-verifiable-producer.sh",
                "producer",
                self.test_kafka_verifiable_producer,
            ),
            (
                "kafka_verifiable_consumer_classic",
                "kafka-verifiable-consumer.sh",
                "classic",
                self.test_kafka_verifiable_consumer_classic,
            ),
            (
                "kafka_get_offsets",
                "kafka-get-offsets.sh",
                "admin",
                self.test_kafka_get_offsets,
            ),
            (
                "kafka_consumer_groups_classic",
                "kafka-consumer-groups.sh",
                "classic",
                self.test_kafka_consumer_groups_classic,
            ),
            (
                "kafka_producer_perf_test",
                "kafka-producer-perf-test.sh",
                "producer",
                self.test_kafka_producer_perf_test,
            ),
            (
                "kafka_consumer_perf_classic",
                "kafka-consumer-perf-test.sh",
                "classic",
                self.test_kafka_consumer_perf_classic,
            ),
            (
                "broker_restart_persistence",
                "nomak restart + kafka-topics.sh + kafka-consumer-groups.sh",
                "durability",
                self.test_broker_restart_persistence,
            ),
        ]

    def run(self) -> int:
        if not self.args.skip_build:
            self.build_nomak_binary()

        results: list[CaseResult] = []
        failed = False
        try:
            self.up()
            for name, tool, protocol, fn in self.all_cases():
                if (
                    self.args.filter
                    and self.args.filter not in name
                    and self.args.filter not in tool
                ):
                    continue
                t0 = time.monotonic()
                print(f"[case] {name} ({tool}, {protocol}) ...", flush=True)
                try:
                    detail = fn()
                    status = "PASS"
                except TestSkip as exc:
                    detail = str(exc)
                    status = "SKIP"
                except Exception as exc:  # noqa: BLE001
                    detail = str(exc)
                    status = "FAIL"
                    failed = True
                dur = round(time.monotonic() - t0, 2)
                print(f"  -> {status} ({dur}s): {detail}", flush=True)
                results.append(
                    CaseResult(
                        name=name,
                        tool=tool,
                        protocol=protocol,
                        status=status,
                        duration_s=dur,
                        detail=detail,
                    )
                )
            if failed and self.args.dump_logs_on_fail:
                self.dump_broker_logs()
        finally:
            if not self.args.keep_cluster:
                print("[harness] Tearing down nomak-compat-cli ...", flush=True)
                self.down()

        print("\n## Apache Kafka 4.0.2 CLI Compatibility Results (nomak)\n")
        print(f"- Image: `{KAFKA_IMAGE}`")
        print("| Case | Tool | Protocol | Status | Time (s) | Detail |")
        print("|---|---|---|---|---:|---|")
        for r in results:
            clean_detail = r.detail.replace("\n", " ").replace("|", "\\|")
            print(
                f"| `{r.name}` | `{r.tool}` | {r.protocol} | **{r.status}** | {r.duration_s:.2f} | {clean_detail} |"
            )

        passed_n = sum(1 for r in results if r.status == "PASS")
        failed_n = sum(1 for r in results if r.status == "FAIL")
        skipped_n = sum(1 for r in results if r.status == "SKIP")
        print(
            f"\nSummary: {passed_n} passed, {failed_n} failed, {skipped_n} skipped",
            flush=True,
        )

        if self.args.report_json:
            report = {
                "kafka_version": KAFKA_VERSION,
                "kafka_image": KAFKA_IMAGE,
                "nomak_bin": str(self.nomak_bin),
                "summary": {
                    "passed": passed_n,
                    "failed": failed_n,
                    "skipped": skipped_n,
                },
                "results": [asdict(r) for r in results],
            }
            Path(self.args.report_json).write_text(json.dumps(report, indent=2) + "\n")

        return 1 if failed_n or not results else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--skip-build", action="store_true", help="Skip `blood build nomak.main`"
    )
    parser.add_argument(
        "--nomak-bin",
        default=str(DEFAULT_NOMAK_BIN),
        help="Path to the nomak binary to build/run",
    )
    parser.add_argument(
        "--filter", default="", help="Only run cases matching substring"
    )
    parser.add_argument(
        "--keep-cluster",
        action="store_true",
        help="Keep containers running after exit",
    )
    parser.add_argument(
        "--no-dump-logs-on-fail",
        dest="dump_logs_on_fail",
        action="store_false",
        default=True,
        help="Do not dump broker logs on failure",
    )
    parser.add_argument(
        "--report-json", default="", help="Optional path to write JSON report"
    )
    args = parser.parse_args()
    return Harness(args).run()


if __name__ == "__main__":
    sys.exit(main())
