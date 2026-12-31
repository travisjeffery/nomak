#!/usr/bin/env python3
"""Reproducible 3-way produce/consume benchmark: Nomak vs Jocko vs Apache Kafka.

All three brokers are driven by the same Apache Kafka 4.0.2 client tools
(kafka-producer-perf-test.sh and kafka-consumer-perf-test.sh) from a
load-generator container on a private network. One broker runs at a time,
with equal CPU and memory limits and a tmpfs data directory, so runs are
isolated and leave no state behind.

Usage: python3 bench/run.py [--systems nomak,jocko,kafka] [--num-records N]
See docs/benchmarks.md for the matrix, caveats and interpretation.
"""

import argparse
import json
import math
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
COMPOSE = os.path.join(HERE, "compose.yml")
DEBIAN_IMAGE = "docker.io/library/debian:bookworm-slim"
KAFKA_IMAGE = (
    "docker.io/apache/kafka:4.0.2@"
    "sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f"
)
JOCKO_IMAGE = os.environ.get("JOCKO_BENCH_IMAGE", "nomak-bench-jocko:latest")
DEFAULT_JOCKO_DIR = os.environ.get("JOCKO_DIR", os.path.expanduser("~/src/jocko"))
DEFAULT_NOMAK_BIN = os.environ.get("NOMAK_BENCH_BIN", os.path.join(ROOT, "nomak"))
PROJECT = f"nomak-bench-{os.getpid()}"
KAFKA_BIN = "/opt/kafka/bin"

SYSTEMS = {
    "nomak": {
        "service": "nomak",
        "bootstrap": "nomak:9092",
        "label": "Nomak (Blood)",
    },
    "jocko": {
        "service": "jocko",
        "bootstrap": "jocko:9092",
        "label": "Jocko (Rust)",
    },
    "kafka": {
        "service": "kafka",
        "bootstrap": "kafka:9092",
        "label": "Apache Kafka 4.0.2 (Java)",
    },
}

_PRODUCER_RE = re.compile(
    r"(?P<records>\d+) records sent, (?P<rps>[\d.]+) records/sec "
    r"\((?P<mbps>[\d.]+) MB/sec\), (?P<avg>[\d.]+) ms avg latency, "
    r"(?P<max>[\d.]+) ms max latency, (?P<p50>\d+) ms 50th, "
    r"(?P<p95>\d+) ms 95th, (?P<p99>\d+) ms 99th, (?P<p999>\d+) ms 99\.9th"
)


def resolve_blood_bin():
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


def parse_producer_perf(output):
    matches = list(_PRODUCER_RE.finditer(output))
    if not matches:
        raise ValueError("producer perf summary not found")
    m = matches[-1].groupdict()
    return {
        "records": int(m["records"]),
        "records_per_sec": float(m["rps"]),
        "mb_per_sec": float(m["mbps"]),
        "avg_latency_ms": float(m["avg"]),
        "max_latency_ms": float(m["max"]),
        "p50_ms": int(m["p50"]),
        "p95_ms": int(m["p95"]),
        "p99_ms": int(m["p99"]),
        "p999_ms": int(m["p999"]),
    }


def parse_consumer_perf(output):
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 10 and parts[0][:4].isdigit():
            return {
                "records": int(parts[4]),
                "records_per_sec": float(parts[5]),
                "mb_per_sec": float(parts[3]),
                "fetch_mb_per_sec": float(parts[8]),
                "fetch_records_per_sec": float(parts[9]),
                "rebalance_ms": int(parts[6]),
                "fetch_ms": int(parts[7]),
            }
    raise ValueError("consumer perf summary not found")


def validate_produce_row(row, expected_records, context=""):
    prefix = f"{context}: " if context else ""
    if row["records"] != expected_records:
        raise ValueError(
            f"{prefix}expected {expected_records} produced records, got {row['records']}"
        )
    if not math.isfinite(row["records_per_sec"]) or row["records_per_sec"] <= 0:
        raise ValueError(
            f"{prefix}invalid produce throughput: {row['records_per_sec']}"
        )


def validate_consume_row(row, min_records, context=""):
    prefix = f"{context}: " if context else ""
    if row["records"] < min_records:
        raise ValueError(
            f"{prefix}expected at least {min_records} consumed records, got {row['records']}"
        )
    for field in ("records_per_sec", "fetch_records_per_sec"):
        if not math.isfinite(row[field]) or row[field] <= 0:
            raise ValueError(f"{prefix}invalid consume {field}: {row[field]}")
    for field in ("mb_per_sec", "fetch_mb_per_sec"):
        if not math.isfinite(row[field]) or row[field] < 0:
            raise ValueError(f"{prefix}invalid consume {field}: {row[field]}")


def run(cmd, **kwargs):
    print("+ " + " ".join(cmd), flush=True)
    try:
        return subprocess.run(cmd, check=True, text=True, **kwargs)
    except subprocess.CalledProcessError as exc:
        if exc.output:
            print(exc.output, flush=True)
        raise


def ensure_image(image, timeout=1200):
    inspect = subprocess.run(
        ["docker", "image", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if inspect.returncode != 0:
        run(["docker", "pull", image], timeout=timeout)


def compose(*args, nomak_bin=None, **kwargs):
    env = dict(
        os.environ,
        BENCH_PROJECT=PROJECT,
        JOCKO_BENCH_IMAGE=JOCKO_IMAGE,
        NOMAK_BENCH_BIN=os.path.abspath(nomak_bin or DEFAULT_NOMAK_BIN),
        PODMAN_COMPOSE_WARNING_LOGS="false",
    )
    return run(
        ["docker", "compose", "-f", COMPOSE, "-p", PROJECT, *args],
        env=env,
        **kwargs,
    )


def compose_capture(*args, nomak_bin=None, **kwargs):
    return compose(
        *args,
        nomak_bin=nomak_bin,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        **kwargs,
    )


def exec_loadgen(script, timeout, nomak_bin=None):
    result = compose_capture(
        "exec", "-T", "loadgen", "sh", "-c", script, nomak_bin=nomak_bin, timeout=timeout
    )
    return result.stdout


def wait_ready(bootstrap, timeout=180, nomak_bin=None):
    probe = (
        f"{KAFKA_BIN}/kafka-broker-api-versions.sh --bootstrap-server {bootstrap}"
        " >/dev/null 2>&1"
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            exec_loadgen(probe, timeout=30, nomak_bin=nomak_bin)
            return
        except subprocess.CalledProcessError:
            time.sleep(3)
    raise TimeoutError(f"broker at {bootstrap} did not become ready")


def delete_topic(bootstrap, topic, timeout=120, nomak_bin=None):
    exec_loadgen(
        f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap}"
        f" --delete --topic {topic}",
        timeout=timeout,
        nomak_bin=nomak_bin,
    )
    deadline = time.time() + min(timeout, 60)
    while time.time() < deadline:
        listed = exec_loadgen(
            f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap} --list",
            timeout=30,
            nomak_bin=nomak_bin,
        )
        topics = {line.strip() for line in listed.splitlines() if line.strip()}
        if topic not in topics:
            return
        time.sleep(0.5)
    raise TimeoutError(f"topic {topic} was not deleted before timeout")


def median_row(rows):
    ordered = sorted(rows, key=lambda r: r["records_per_sec"])
    return ordered[len(ordered) // 2]


DEFAULT_STEADY_STATE_RECORDS = {100: 6_000_000, 1024: 2_000_000}
DEFAULT_STEADY_STATE_WARMUP = 200_000


def parse_num_records_by_size(spec):
    mapping = {}
    if not spec:
        return mapping
    for item in spec.split(","):
        item = item.strip()
        if not item:
            continue
        if ":" not in item:
            raise ValueError(f"expected SIZE:COUNT in --num-records-by-size, got {item!r}")
        size_s, count_s = item.split(":", 1)
        size = int(size_s.strip())
        count = int(count_s.strip())
        if size <= 0 or count <= 0:
            raise ValueError(
                f"--num-records-by-size values must be positive, got {item!r}"
            )
        mapping[size] = count
    return mapping


def records_for_size(args, record_size):
    mapping = getattr(args, "num_records_by_size", None) or {}
    return mapping.get(record_size, args.num_records)


def bench_system(system, args, raw_dir):
    cfg = SYSTEMS[system]
    nomak_bin = getattr(args, "nomak_bin", DEFAULT_NOMAK_BIN)
    batch_size = getattr(args, "batch_size", 16384)
    compose("up", "-d", "--wait", cfg["service"], "loadgen", nomak_bin=nomak_bin, timeout=600)
    wait_ready(cfg["bootstrap"], nomak_bin=nomak_bin)
    results = []
    try:
        for record_size in args.record_sizes:
            cell_records = records_for_size(args, record_size)
            for acks in args.acks:
                topic = f"bench-{record_size}-{acks.replace('-', 'm')}"
                exec_loadgen(
                    f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {cfg['bootstrap']}"
                    f" --create --topic {topic} --partitions {args.partitions}"
                    " --replication-factor 1",
                    timeout=120,
                    nomak_bin=nomak_bin,
                )
                warm = min(args.warmup_records, cell_records)
                runs = [("warmup", warm, None)] if warm > 0 else []
                runs += [
                    (f"measured-{i}", cell_records, i)
                    for i in range(args.repeats)
                ]
                for label, count, repeat in runs:
                    out = exec_loadgen(
                        f"{KAFKA_BIN}/kafka-producer-perf-test.sh"
                        f" --topic {topic} --num-records {count}"
                        f" --record-size {record_size}"
                        " --throughput -1"
                        f" --producer-props bootstrap.servers={cfg['bootstrap']}"
                        f" acks={acks} batch.size={batch_size} compression.type=none"
                        " max.block.ms=60000 delivery.timeout.ms=600000",
                        timeout=args.timeout,
                        nomak_bin=nomak_bin,
                    )
                    raw = os.path.join(
                        raw_dir, f"{system}-produce-{record_size}-{acks}-{label}.txt"
                    )
                    with open(raw, "w") as fh:
                        fh.write(out)
                    row = parse_producer_perf(out)
                    validate_produce_row(
                        row,
                        count,
                        context=f"{system} produce {topic} {label}",
                    )
                    if repeat is not None:
                        row.update(
                            system=system,
                            phase="produce",
                            record_size_bytes=record_size,
                            acks=acks,
                            batch_size_bytes=batch_size,
                            partitions=args.partitions,
                            num_records=cell_records,
                            repeat=repeat,
                        )
                        results.append(row)
                        print(json.dumps(row), flush=True)

                for repeat in range(args.repeats):
                    out = exec_loadgen(
                        f"{KAFKA_BIN}/kafka-consumer-perf-test.sh"
                        f" --bootstrap-server {cfg['bootstrap']} --topic {topic}"
                        f" --messages {cell_records}"
                        f" --group bench-{topic}-{repeat} --timeout 300000",
                        timeout=args.timeout,
                        nomak_bin=nomak_bin,
                    )
                    raw = os.path.join(
                        raw_dir,
                        f"{system}-consume-{record_size}-{acks}-measured-{repeat}.txt",
                    )
                    with open(raw, "w") as fh:
                        fh.write(out)
                    row = parse_consumer_perf(out)
                    validate_consume_row(
                        row,
                        cell_records,
                        context=f"{system} consume {topic} measured-{repeat}",
                    )
                    row.update(
                        system=system,
                        phase="consume",
                        record_size_bytes=record_size,
                        acks=acks,
                        batch_size_bytes=batch_size,
                        partitions=args.partitions,
                        num_records=cell_records,
                        repeat=repeat,
                    )
                    results.append(row)
                    print(json.dumps(row), flush=True)

                delete_topic(cfg["bootstrap"], topic, nomak_bin=nomak_bin)
    finally:
        compose("stop", cfg["service"], nomak_bin=nomak_bin, timeout=300)
    return results


def _fmt_num(value, fmt):
    return "-" if value is None else format(value, fmt)


def write_markdown(results, path, meta):
    warm_desc = (
        f" (plus a discarded warmup of {meta['warmup_records']})"
        if meta["warmup_records"] > 0
        else " (warmup disabled)"
    )
    by_size = meta.get("num_records_by_size") or {}
    if by_size:
        size_desc = ", ".join(
            f"{int(sz)} B: {int(cnt):,}"
            for sz, cnt in sorted(by_size.items(), key=lambda kv: int(kv[0]))
        )
        records_line = f"- Records per measured run (steady-state): {size_desc}{warm_desc}"
    else:
        records_line = f"- Records per measured run: {meta['num_records']}{warm_desc}"
    lines = [
        "# Benchmark results",
        "",
        f"- Date: {meta['date']}",
        f"- Nomak source: `{meta['nomak_commit']}` ({meta.get('blood_version', 'unknown')})",
        f"- Jocko source: `{meta['jocko_commit']}` ({meta.get('jocko_version', 'unknown')})",
        f"- Kafka image: `{meta['kafka_image']}`",
        f"- Host: {meta['host']}",
        f"- Broker limits: {meta['cpus']} CPUs, {meta['mem']} memory (swap disabled), tmpfs data dir",
        f"- Producer batch size: {meta.get('batch_size', 16384)} bytes, compression: none, partitions: {meta.get('partitions', 3)}",
        records_line,
        f"- Table rows are the median of {meta['repeats']} repeat(s)"
        " by records/sec; every repeat is in results.json.",
        "- Consume Records/s and MB/s are end-to-end (including group rebalance);"
        " Fetch Rec/s and Fetch MB/s exclude rebalance time.",
        "- `kafka-consumer-perf-test.sh` reports throughput only (no latency percentiles),"
        " so Avg/p50/p95/p99 are `-` on consume rows.",
        "",
        "| System | Phase | Record size | acks | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p95 ms | p99 ms |",
        "|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    grouped = {}
    for r in results:
        key = (r["system"], r["phase"], r["record_size_bytes"], r["acks"])
        grouped.setdefault(key, []).append(r)
    for r in [median_row(v) for v in grouped.values()]:
        lines.append(
            f"| {SYSTEMS[r['system']]['label']} | {r['phase']} "
            f"| {r['record_size_bytes']} B | {r['acks']} "
            f"| {_fmt_num(r.get('records_per_sec'), ',.0f')} "
            f"| {_fmt_num(r.get('mb_per_sec'), '.2f')} "
            f"| {_fmt_num(r.get('fetch_records_per_sec'), ',.0f')} "
            f"| {_fmt_num(r.get('fetch_mb_per_sec'), '.2f')} "
            f"| {_fmt_num(r.get('rebalance_ms'), 'd')} "
            f"| {_fmt_num(r.get('avg_latency_ms'), '.2f')} "
            f"| {_fmt_num(r.get('p50_ms'), 'd')} "
            f"| {_fmt_num(r.get('p95_ms'), 'd')} "
            f"| {_fmt_num(r.get('p99_ms'), 'd')} |"
        )
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def git_commit_id(repo_root=ROOT):
    commit = subprocess.run(
        ["git", "-C", repo_root, "rev-parse", "HEAD"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    dirty = subprocess.run(
        ["git", "-C", repo_root, "status", "--porcelain"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    return f"{commit}-dirty" if dirty else commit


def detect_cpu_model():
    try:
        with open("/proc/cpuinfo") as fh:
            for line in fh:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return os.uname().machine


def detect_cmd_version(cmd):
    try:
        out = subprocess.run(
            cmd, capture_output=True, text=True, check=True, timeout=30
        ).stdout.strip()
        return out.splitlines()[0] if out else "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--systems", default="nomak,jocko,kafka")
    parser.add_argument("--num-records", type=int, default=200_000)
    parser.add_argument(
        "--num-records-by-size",
        default="",
        help="Optional per-record-size counts, e.g. 100:6000000,1024:2000000",
    )
    parser.add_argument(
        "--steady-state",
        action="store_true",
        help="Run the longer steady-state preset (100B: 6M, 1024B: 2M, warmup 200k)",
    )
    parser.add_argument("--warmup-records", type=int, default=None)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--record-sizes", default="100,1024")
    parser.add_argument("--acks", default="1,all")
    parser.add_argument("--batch-size", type=int, default=16384)
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--build-jobs", type=int, default=4)
    parser.add_argument("--jocko-dir", default=DEFAULT_JOCKO_DIR)
    parser.add_argument("--nomak-bin", default=DEFAULT_NOMAK_BIN)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--timeout", type=int, default=1200)
    parser.add_argument("--out", default=os.path.join(HERE, "results"))
    args = parser.parse_args()
    try:
        by_size = parse_num_records_by_size(args.num_records_by_size)
    except ValueError as exc:
        parser.error(str(exc))
    if args.steady_state:
        merged = dict(DEFAULT_STEADY_STATE_RECORDS)
        merged.update(by_size)
        by_size = merged
        if args.warmup_records is None:
            args.warmup_records = DEFAULT_STEADY_STATE_WARMUP
    elif args.warmup_records is None:
        args.warmup_records = 20_000
    args.num_records_by_size = by_size
    if args.num_records <= 0:
        parser.error("--num-records must be > 0")
    if args.warmup_records < 0:
        parser.error("--warmup-records must be >= 0")
    if args.repeats <= 0:
        parser.error("--repeats must be > 0")
    if args.batch_size <= 0:
        parser.error("--batch-size must be > 0")
    if args.partitions <= 0:
        parser.error("--partitions must be > 0")
    args.record_sizes = [int(s) for s in args.record_sizes.split(",") if s.strip()]
    if not args.record_sizes or any(s <= 0 for s in args.record_sizes):
        parser.error("--record-sizes must contain positive integers")
    args.acks = [a.strip() for a in args.acks.split(",") if a.strip()]
    if not args.acks:
        parser.error("--acks must not be empty")
    systems = [s.strip() for s in args.systems.split(",") if s.strip()]
    if not systems:
        parser.error("--systems must not be empty")
    for system in systems:
        if system not in SYSTEMS:
            parser.error(f"unknown system: {system}")

    stamp = time.strftime("%Y%m%dT%H%M%S")
    raw_dir = os.path.join(args.out, stamp)
    os.makedirs(raw_dir, exist_ok=True)
    blood_bin = resolve_blood_bin()
    results = []
    try:
        if "nomak" in systems and not args.skip_build:
            run(
                [
                    blood_bin,
                    "build",
                    "nomak.main",
                    "--release",
                    "--opt",
                    "3",
                    "--lto",
                    "full",
                    "-o",
                    os.path.abspath(args.nomak_bin),
                ],
                cwd=ROOT,
                timeout=1200,
            )
        if "nomak" in systems:
            ensure_image(DEBIAN_IMAGE)
        if "jocko" in systems and not args.skip_build:
            jocko_dir = os.path.abspath(os.path.expanduser(args.jocko_dir))
            if not os.path.isdir(jocko_dir):
                raise FileNotFoundError(
                    f"Jocko repository not found at {jocko_dir}; set --jocko-dir or JOCKO_DIR"
                )
            run(
                [
                    "docker", "build", "-t", JOCKO_IMAGE,
                    "--build-arg", f"CARGO_BUILD_JOBS={args.build_jobs}",
                    jocko_dir,
                ],
                timeout=3600,
            )
        ensure_image(KAFKA_IMAGE)
        for system in systems:
            results.extend(bench_system(system, args, raw_dir))
    finally:
        compose("down", "-v", "--remove-orphans", nomak_bin=args.nomak_bin, timeout=300)

    nomak_commit = git_commit_id(ROOT)
    jocko_dir = os.path.abspath(os.path.expanduser(args.jocko_dir))
    jocko_commit = (
        git_commit_id(jocko_dir) if os.path.isdir(jocko_dir) else "unknown"
    )
    blood_version = detect_cmd_version([blood_bin, "--version"])
    jocko_version = (
        detect_cmd_version(["docker", "run", "--rm", JOCKO_IMAGE, "--version"])
        if "jocko" in systems
        else "unknown"
    )
    cpu_model = detect_cpu_model()
    meta = {
        "date": time.strftime("%Y-%m-%d"),
        "nomak_commit": nomak_commit,
        "blood_version": blood_version,
        "jocko_commit": jocko_commit,
        "jocko_version": jocko_version,
        "kafka_image": KAFKA_IMAGE,
        "host": f"{cpu_model}, {os.uname().sysname} {os.uname().release} {os.uname().machine}, {os.cpu_count()} CPUs",
        "cpus": os.environ.get("BENCH_CPUS", "4"),
        "mem": os.environ.get("BENCH_MEM", "4g"),
        "batch_size": args.batch_size,
        "num_records": args.num_records,
        "num_records_by_size": {str(k): v for k, v in sorted(args.num_records_by_size.items())},
        "steady_state": bool(args.steady_state),
        "warmup_records": (
            min(
                args.warmup_records,
                min(records_for_size(args, s) for s in args.record_sizes),
            )
            if args.record_sizes
            else args.warmup_records
        ),
        "repeats": args.repeats,
        "record_sizes": args.record_sizes,
        "acks": args.acks,
        "partitions": args.partitions,
        "systems": systems,
        "results": results,
    }
    with open(os.path.join(raw_dir, "results.json"), "w") as fh:
        json.dump(meta, fh, indent=2)
    write_markdown(results, os.path.join(raw_dir, "results.md"), meta)
    print(f"results written to {raw_dir}")


if __name__ == "__main__":
    main()
