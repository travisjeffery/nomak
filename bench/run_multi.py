#!/usr/bin/env python3
"""Multi-client 3-way / 4-way benchmark: Nomak (multi/single), Jocko, Apache Kafka 4.0.2.

Runs N copies of Apache's stock kafka-producer-perf-test.sh (or
kafka-consumer-perf-test.sh) at the same time against one topic with 16
partitions, for N = 1, 2, 4, 8 (and 16 if configured).

Modes:
  1. Default local mode: runs broker + loadgen in Docker/Podman Compose on one
     host, pinning the broker container to CCD 0 and every load-generator
     process to CCD 1+ (unless --no-pin is given). Supports systems:
     `nomak`, `nomak-single` (--shards 1), `nomak-multi` (--shards N),
     `jocko`, and `kafka`.
  2. Split two-machine mode:
     - Broker host: `python3 bench/run_multi.py --broker-only --systems nomak-multi --advertised-host <LAN_IP>`
     - Client host: `python3 bench/run_multi.py --client-only --bootstrap <LAN_IP>:9092 --system-label nomak-multi`

Reported per run:
  sum_rps        sum of the per-process records/sec printed by the Kafka tools
  wall_rps       total records / (last client finish - first client start),
                 from timestamps taken inside the container just before and
                 just after each Kafka tool, so it includes JVM startup and
                 shutdown but not docker exec overhead
  host_wall_rps  same total divided by the host-side span around the docker
                 exec calls, which also includes exec overhead
  broker_cpu     broker container CPU seconds / wall span (100 = one core; `-` in --client-only)
  client_cpu     CPU seconds of all load-generator client processes / wall span

Usage:
  BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py --systems nomak-multi,nomak-single,jocko,kafka [--nomak-shards 4] [--smoke]
See docs/benchmarks.md.
"""

import argparse
import json
import os
import signal
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
SPLIT_COMPOSE = os.path.join(HERE, "compose.split.yml")
sys.path.insert(0, HERE)
import run as base  # noqa: E402

CLK = 1_000_000  # ticks() returns cgroup usage_usec
KAFKA_BIN = base.KAFKA_BIN

SYSTEM_ORDER = {
    "nomak-multi": 0,
    "nomak": 1,
    "nomak-single": 2,
    "jocko": 3,
    "kafka": 4,
}


def resolve_system_spec(name, nomak_shards=4):
    """Map a benchmark system name to its compose service, bootstrap, and shard count."""
    if name == "nomak":
        return {"name": "nomak", "service": "nomak", "bootstrap": "nomak:9092", "shards": 1}
    if name == "nomak-single":
        return {"name": "nomak-single", "service": "nomak", "bootstrap": "nomak:9092", "shards": 1}
    if name == "nomak-multi":
        return {"name": "nomak-multi", "service": "nomak", "bootstrap": "nomak:9092", "shards": int(nomak_shards)}
    if name == "jocko":
        return {"name": "jocko", "service": "jocko", "bootstrap": "jocko:9092", "shards": None}
    if name == "kafka":
        return {"name": "kafka", "service": "kafka", "bootstrap": "kafka:9092", "shards": None}
    raise ValueError(f"unknown system: {name!r}")


def sh(cmd, timeout=120, check=True):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=check)


def detect_ccds():
    """Return lists of logical CPUs per L3 domain (CCD), ordered by L3 id."""
    groups = {}
    for cpu_dir in sorted(Path("/sys/devices/system/cpu").glob("cpu[0-9]*")):
        cpu = int(cpu_dir.name[3:])
        l3 = None
        for idx in sorted((cpu_dir / "cache").glob("index*")):
            if (idx / "level").read_text().strip() == "3":
                l3 = (idx / "shared_cpu_list").read_text().strip()
        groups.setdefault(l3 or "0", []).append(cpu)
    return [sorted(v) for _, v in sorted(groups.items())]


def cpu_list(cpus):
    return ",".join(str(c) for c in cpus)


class Bench:
    def __init__(self, args):
        self.args = args
        self.project = base.PROJECT
        self.split_mode = bool(args.broker_only or args.client_only)
        self.pin_enabled = not bool(args.no_pin)
        ccds = detect_ccds()
        self.ccds = ccds
        if self.pin_enabled:
            if len(ccds) < 2 and not self.split_mode:
                raise SystemExit(f"expected at least 2 CCDs for local pinning (or pass --no-pin), found {ccds}")
            if len(ccds) >= 2:
                self.broker_cpus = ccds[0]
                self.client_cpus = [c for g in ccds[1:] for c in g]
            else:
                # Single-CCD machine in split mode: use all local CPUs for this role.
                self.broker_cpus = ccds[0]
                self.client_cpus = ccds[0]
        else:
            all_cpus = [c for g in ccds for c in g]
            self.broker_cpus = all_cpus
            self.client_cpus = all_cpus
        online = {c for g in ccds for c in g}
        broker_spec = getattr(args, "broker_cpus", "")
        client_spec = getattr(args, "client_cpus", "")
        if broker_spec:
            if not self.pin_enabled:
                raise SystemExit("--broker-cpus needs pinning; drop --no-pin")
            want = sorted(parse_cpu_list(broker_spec))
            missing = [c for c in want if c not in online]
            if not want or missing:
                raise SystemExit(f"--broker-cpus {broker_spec!r}: no such online CPUs {missing}")
            self.broker_cpus = want
        if client_spec:
            if not self.pin_enabled:
                raise SystemExit("--client-cpus needs pinning; drop --no-pin")
            if client_spec == "rest":
                want = sorted(online - set(self.broker_cpus))
                if not want:
                    raise SystemExit("--client-cpus rest: no CPUs left after --broker-cpus")
            else:
                want = sorted(parse_cpu_list(client_spec))
                missing = [c for c in want if c not in online]
                if not want or missing:
                    raise SystemExit(f"--client-cpus {client_spec!r}: no such online CPUs {missing}")
            self.client_cpus = want
        if (broker_spec or client_spec) and not self.split_mode:
            overlap = sorted(set(self.broker_cpus) & set(self.client_cpus))
            if overlap:
                raise SystemExit(f"--broker-cpus overlaps the load-generator CPUs: {overlap}")

    # ---- compose helpers -------------------------------------------------
    def compose_files(self):
        files = ["-f", base.COMPOSE]
        if self.split_mode:
            files += ["-f", SPLIT_COMPOSE]
        return files

    def compose_env(self, nomak_shards=1):
        env = dict(
            os.environ,
            BENCH_PROJECT=self.project,
            JOCKO_BENCH_IMAGE=base.JOCKO_IMAGE,
            NOMAK_BENCH_BIN=os.path.abspath(self.args.nomak_bin),
            NOMAK_SHARDS=str(nomak_shards),
            PODMAN_COMPOSE_WARNING_LOGS="false",
        )
        if self.args.advertised_host:
            env["BROKER_ADVERTISED_HOST"] = self.args.advertised_host
        if self.args.broker_port:
            env["BROKER_PORT"] = str(self.args.broker_port)
        if self.args.broker_bind_ip:
            env["BROKER_BIND_IP"] = self.args.broker_bind_ip
        return env

    def compose(self, *cmd_args, nomak_shards=1, timeout=600, capture=False):
        cmd = ["docker", "compose", *self.compose_files(), "-p", self.project, *cmd_args]
        kwargs = dict(env=self.compose_env(nomak_shards=nomak_shards), timeout=timeout)
        if capture:
            kwargs.update(stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return base.run(cmd, **kwargs)

    def cname(self, service):
        return f"{self.project}-{service}-1"

    def container_pids(self, service):
        out = sh(["docker", "top", self.cname(service), "hpid"], check=False).stdout
        pids = [int(x) for x in out.split() if x.isdigit()]
        return pids

    def pin(self, pids, cpus):
        for p in pids:
            subprocess.run(
                ["taskset", "-a", "-pc", cpu_list(cpus), str(p)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

    def affinity_violations(self, pids, cpus):
        want = set(cpus)
        bad = []
        for p in pids:
            try:
                for line in Path(f"/proc/{p}/status").read_text().splitlines():
                    if line.startswith("Cpus_allowed_list:"):
                        allowed = parse_cpu_list(line.split(":", 1)[1].strip())
                        if not allowed <= want:
                            bad.append((p, line.split(":", 1)[1].strip()))
            except OSError:
                pass
        return bad

    def exec_lg(self, script, timeout=600, nomak_shards=1):
        res = self.compose(
            "exec", "-T", "loadgen", "sh", "-c", script,
            nomak_shards=nomak_shards, timeout=timeout, capture=True,
        )
        return res.stdout

    def wait_ready_bootstrap(self, bootstrap, timeout=180, nomak_shards=1):
        probe = (
            f"{KAFKA_BIN}/kafka-broker-api-versions.sh --bootstrap-server {bootstrap}"
            " >/dev/null 2>&1"
        )
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.exec_lg(probe, timeout=30, nomak_shards=nomak_shards)
                return
            except subprocess.CalledProcessError:
                time.sleep(2)
        raise TimeoutError(f"broker at {bootstrap} did not become ready")

    # ---- one parallel client run ------------------------------------------
    def parallel_clients(
        self,
        kind,
        service,
        bootstrap,
        label,
        topic,
        n,
        per_client,
        size,
        acks,
        group,
        raw_prefix,
        nomak_shards=1,
    ):
        self.exec_lg("rm -f /tmp/mb-*", nomak_shards=nomak_shards)
        procs = []
        env = self.compose_env(nomak_shards=nomak_shards)
        for i in range(n):
            if kind == "produce":
                tool = (
                    f"{KAFKA_BIN}/kafka-producer-perf-test.sh --topic {topic}"
                    f" --num-records {per_client} --record-size {size} --throughput -1"
                    f" --producer-props bootstrap.servers={bootstrap} acks={acks}"
                    f" batch.size={self.args.batch_size} compression.type=none"
                    + (f" linger.ms={self.args.linger_ms}" if getattr(self.args, "linger_ms", 0) > 0 else "")
                    + " max.block.ms=60000 delivery.timeout.ms=600000"
                )
            else:
                tool = (
                    f"{KAFKA_BIN}/kafka-consumer-perf-test.sh --bootstrap-server {bootstrap}"
                    f" --topic {topic} --messages {per_client} --group {group}-{i}"
                    " --timeout 120000"
                )
            wrapper = (
                f"echo $$ > /tmp/mb-ready-{i}; "
                "while [ ! -f /tmp/mb-go ]; do sleep 0.02; done; "
                f"date +%s.%N > /tmp/mb-start-{i}; {tool} > /tmp/mb-out-{i} 2>&1; "
                f"echo $? > /tmp/mb-rc-{i}; date +%s.%N > /tmp/mb-end-{i}"
            )
            cmd = [
                "docker", "compose", *self.compose_files(), "-p", self.project,
                "exec", "-T", "loadgen", "sh", "-c", wrapper,
            ]
            procs.append(subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

        # wait until every wrapper is parked on the barrier
        deadline = time.time() + 120
        while True:
            ready = self.exec_lg("ls /tmp/mb-ready-* 2>/dev/null | wc -l", nomak_shards=nomak_shards).strip()
            if ready.isdigit() and int(ready) >= n:
                break
            if time.time() > deadline:
                raise TimeoutError("clients did not reach the barrier")
            time.sleep(0.2)

        if self.pin_enabled:
            bad = []
            if service is not None:
                bpids = self.container_pids(service)
                self.pin(bpids, self.broker_cpus)
                bad += self.affinity_violations(bpids, self.broker_cpus)
            lpids = self.container_pids("loadgen")
            self.pin(lpids, self.client_cpus)
            bad += self.affinity_violations(lpids, self.client_cpus)
            if bad:
                raise RuntimeError(f"affinity not applied: {bad}")

        samples = []
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                bt = self.ticks(service) if service is not None else None
                samples.append((time.time(), bt, self.ticks("loadgen")))
                stop.wait(0.25)

        th = threading.Thread(target=sampler, daemon=True)
        host_t0 = time.time()
        th.start()
        self.exec_lg("touch /tmp/mb-go", nomak_shards=nomak_shards)
        for p in procs:
            p.wait(timeout=self.args.timeout)
        host_t1 = time.time()
        stop.set()
        th.join()
        samples.append((time.time(), self.ticks(service) if service is not None else None, self.ticks("loadgen")))

        info = self.exec_lg(
            'for i in $(seq 0 %d); do echo "== $i $(cat /tmp/mb-rc-$i) $(cat /tmp/mb-start-$i) $(cat /tmp/mb-end-$i)"; cat /tmp/mb-out-$i; done'
            % (n - 1),
            timeout=120,
            nomak_shards=nomak_shards,
        )
        clients = parse_client_outputs(info)
        for c in clients:
            if c["rc"] != 0:
                raise RuntimeError(f"{kind} client {c['i']} failed rc={c['rc']}: {c['output'][-2000:]}")
        rows = []
        for c in clients:
            if kind == "produce":
                row = base.parse_producer_perf(c["output"])
                base.validate_produce_row(row, per_client, context=f"{label} {topic} client {c['i']}")
            else:
                row = base.parse_consumer_perf(c["output"])
                base.validate_consume_row(row, per_client, context=f"{label} {topic} client {c['i']}")
            row["client"] = c["i"]
            rows.append(row)
        if raw_prefix:
            with open(raw_prefix + ".txt", "w") as fh:
                fh.write(info)

        b0, l0 = samples[0][1], samples[0][2]
        b1, l1 = samples[-1][1], samples[-1][2]
        span = max(samples[-1][0] - samples[0][0], 1e-9)
        total = n * per_client
        client_starts = [c["start"] for c in clients]
        client_ends = [c["end"] for c in clients]
        inside_span = max(client_ends) - min(client_starts)
        result = {
            "n": n,
            "per_client_records": per_client,
            "total_records": total,
            "sum_rps": sum(r["records_per_sec"] for r in rows),
            "wall_rps": total / max(inside_span, 1e-9),
            "wall_span_s": inside_span,
            "host_wall_rps": total / max(host_t1 - host_t0, 1e-9),
            "client_inside_span_s": inside_span,
            "host_t0": host_t0,
            "host_t1": host_t1,
            "client_cpu_pct": (l1 - l0) / CLK / span * 100.0,
            "clients": rows,
        }
        cpeak = peak_cpu_pct(samples, 2)
        if cpeak is not None:
            result["client_peak_cpu_pct"] = cpeak
        if b0 is not None and b1 is not None:
            result["broker_cpu_pct"] = (b1 - b0) / CLK / span * 100.0
            bpeak = peak_cpu_pct(samples, 1)
            if bpeak is not None:
                result["broker_peak_cpu_pct"] = bpeak
        if kind == "consume":
            result["sum_fetch_rps"] = sum(r["fetch_records_per_sec"] for r in rows)
        return result

    def cgroup_cpu_file(self, service):
        pid = sh(["docker", "inspect", "-f", "{{.State.Pid}}", self.cname(service)]).stdout.strip()
        rel = Path(f"/proc/{pid}/cgroup").read_text().strip().split(":")[-1]
        return Path("/sys/fs/cgroup" + rel) / "cpu.stat"

    def ticks(self, service):
        for line in self.cgroup_cpu_file(service).read_text().splitlines():
            if line.startswith("usage_usec "):
                return int(line.split()[1])
        raise RuntimeError("usage_usec missing")

    def create_topic(self, bootstrap, topic, partitions, nomak_shards=1):
        self.exec_lg(
            f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap} --create --topic {topic}"
            f" --partitions {partitions} --replication-factor 1",
            nomak_shards=nomak_shards,
        )

    def delete_topic(self, bootstrap, topic, timeout=120, nomak_shards=1):
        self.exec_lg(
            f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap} --delete --topic {topic}",
            timeout=timeout,
            nomak_shards=nomak_shards,
        )
        deadline = time.time() + min(timeout, 60)
        while time.time() < deadline:
            listed = self.exec_lg(
                f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap} --list",
                timeout=30,
                nomak_shards=nomak_shards,
            )
            topics = {line.strip() for line in listed.splitlines() if line.strip()}
            if topic not in topics:
                return
            time.sleep(0.5)
        raise TimeoutError(f"topic {topic} was not deleted before timeout")


def peak_cpu_pct(samples, idx, window_s=1.0):
    """Max CPU%% over any sliding window >= window_s from (t, broker_us, client_us) samples."""
    pts = [(s[0], s[idx]) for s in samples if s[idx] is not None]
    if len(pts) < 2:
        return None
    best = 0.0
    found = False
    j = 0
    for i in range(len(pts)):
        while j + 1 < len(pts) and pts[j][0] - pts[i][0] < window_s:
            j += 1
        dt = pts[j][0] - pts[i][0]
        if dt >= window_s:
            pct = (pts[j][1] - pts[i][1]) / CLK / dt * 100.0
            if pct > best:
                best = pct
            found = True
    if not found:
        dt = max(pts[-1][0] - pts[0][0], 1e-9)
        best = (pts[-1][1] - pts[0][1]) / CLK / dt * 100.0
    return best


def parse_cpu_list(spec):
    out = set()
    for part in spec.split(","):
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-")
            out.update(range(int(a), int(b) + 1))
        else:
            out.add(int(part))
    return out


def parse_client_outputs(text):
    clients, cur = [], None
    for line in text.splitlines():
        if line.startswith("== "):
            _, i, rc, start, end = line.split()
            cur = {"i": int(i), "rc": int(rc), "start": float(start), "end": float(end), "lines": []}
            clients.append(cur)
        elif cur is not None:
            cur["lines"].append(line)
    for c in clients:
        c["output"] = "\n".join(c.pop("lines"))
    return clients


def records_for(args, size):
    return args.records.get(size)


def run_workload_against(b, label, service, bootstrap, args, raw_dir, results, nomak_shards=1):
    for size in args.record_sizes:
        per_client = records_for(args, size)
        for acks in args.acks:
            for n in args.clients:
                load_before = os.getloadavg()
                safe_label = label.replace(":", "_")
                # ---- produce ----
                topic = f"multi-p-{safe_label}-{size}-{acks}-{n}"
                for rep in range(args.repeats):
                    b.create_topic(bootstrap, topic, args.partitions, nomak_shards=nomak_shards)
                    if args.warmup_records > 0:
                        b.parallel_clients(
                            "produce", service, bootstrap, label, topic, n,
                            min(args.warmup_records, per_client), size, acks,
                            None, None, nomak_shards=nomak_shards,
                        )
                    r = b.parallel_clients(
                        "produce", service, bootstrap, label, topic, n, per_client, size, acks, None,
                        os.path.join(raw_dir, f"{safe_label}-produce-{size}-{acks}-n{n}-rep{rep}"),
                        nomak_shards=nomak_shards,
                    )
                    r.update(
                        system=label,
                        phase="produce",
                        record_size_bytes=size,
                        acks=acks,
                        repeat=rep,
                        partitions=args.partitions,
                        load_before=load_before,
                    )
                    if nomak_shards and service == "nomak":
                        r["nomak_shards"] = nomak_shards
                    results.append(r)
                    print(json.dumps({k: v for k, v in r.items() if k != "clients"}), flush=True)
                    b.delete_topic(bootstrap, topic, nomak_shards=nomak_shards)

                # ---- consume ----
                if not args.produce_only:
                    topic = f"multi-c-{safe_label}-{size}-{acks}-{n}"
                    b.create_topic(bootstrap, topic, args.partitions, nomak_shards=nomak_shards)
                    b.parallel_clients(
                        "produce", service, bootstrap, label, topic, 1, per_client, size, acks,
                        None, None, nomak_shards=nomak_shards,
                    )
                    for rep in range(args.repeats):
                        r = b.parallel_clients(
                            "consume", service, bootstrap, label, topic, n, per_client, size, acks,
                            f"multi-{topic}-{rep}",
                            os.path.join(raw_dir, f"{safe_label}-consume-{size}-{acks}-n{n}-rep{rep}"),
                            nomak_shards=nomak_shards,
                        )
                        r.update(
                            system=label,
                            phase="consume",
                            record_size_bytes=size,
                            acks=acks,
                            repeat=rep,
                            partitions=args.partitions,
                            load_before=load_before,
                        )
                        if nomak_shards and service == "nomak":
                            r["nomak_shards"] = nomak_shards
                        results.append(r)
                        print(json.dumps({k: v for k, v in r.items() if k != "clients"}), flush=True)
                    b.delete_topic(bootstrap, topic, nomak_shards=nomak_shards)


def run_system(b, system, args, raw_dir, results):
    spec = resolve_system_spec(system, nomak_shards=args.nomak_shards)
    shards = spec["shards"] or 1
    b.compose("up", "-d", "--wait", "--force-recreate", spec["service"], "loadgen", nomak_shards=shards, timeout=600)
    b.wait_ready_bootstrap(spec["bootstrap"], nomak_shards=shards)
    try:
        run_workload_against(
            b, spec["name"], spec["service"], spec["bootstrap"],
            args, raw_dir, results, nomak_shards=shards,
        )
    finally:
        b.compose("stop", spec["service"], nomak_shards=shards, timeout=300)


def run_broker_only(b, system, args):
    spec = resolve_system_spec(system, nomak_shards=args.nomak_shards)
    shards = spec["shards"] or 1
    b.compose("up", "-d", "--wait", "--force-recreate", spec["service"], nomak_shards=shards, timeout=600)
    if b.pin_enabled:
        bpids = b.container_pids(spec["service"])
        b.pin(bpids, b.broker_cpus)
        bad = b.affinity_violations(bpids, b.broker_cpus)
        if bad:
            raise RuntimeError(f"broker affinity not applied: {bad}")
    adv = f"{args.advertised_host}:{args.broker_port}"
    print(
        f"BROKER_READY system={spec['name']} service={spec['service']} "
        f"shards={shards if spec['service'] == 'nomak' else '-'} advertised={adv} "
        f"cpus={cpu_list(b.broker_cpus)}",
        flush=True,
    )
    stop_ev = threading.Event()

    def _handle_sig(_signum, _frame):
        stop_ev.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    cpu_samples = []
    try:
        while not stop_ev.is_set():
            try:
                cpu_samples.append({"t": time.time(), "usage_usec": b.ticks(spec["service"])})
            except OSError:
                pass
            stop_ev.wait(0.25)
    finally:
        if args.broker_cpu_out:
            Path(args.broker_cpu_out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.broker_cpu_out).write_text(
                json.dumps(
                    {
                        "system": spec["name"],
                        "service": spec["service"],
                        "nomak_shards": shards if spec["service"] == "nomak" else None,
                        "advertised": adv,
                        "broker_cpus": cpu_list(b.broker_cpus),
                        "samples": cpu_samples,
                    },
                    indent=2,
                )
            )
            print(f"BROKER_CPU_WRITTEN {args.broker_cpu_out} ({len(cpu_samples)} samples)", flush=True)
        b.compose("down", "-v", "--remove-orphans", nomak_shards=shards, timeout=300)


def run_client_only(b, args, raw_dir, results):
    label = args.system_label or "remote"
    b.compose("up", "-d", "--wait", "loadgen", timeout=600)
    b.wait_ready_bootstrap(args.bootstrap)
    run_workload_against(
        b, label, None, args.bootstrap, args, raw_dir, results, nomak_shards=1,
    )


def median(values):
    return statistics.median(values)


def summarize(results):
    groups = {}
    for r in results:
        key = (r["phase"], r["record_size_bytes"], r["acks"], r["n"], r["system"])
        groups.setdefault(key, []).append(r)
    rows = []
    for key, rs in groups.items():
        row = dict(zip(("phase", "record_size_bytes", "acks", "n", "system"), key))
        for field in ("sum_rps", "wall_rps", "broker_cpu_pct", "client_cpu_pct", "sum_fetch_rps"):
            vals = [r[field] for r in rs if field in r and r[field] is not None]
            if vals:
                row[field] = median(vals)
                row[field + "_min"] = min(vals)
                row[field + "_max"] = max(vals)
        row["repeats"] = len(rs)
        rows.append(row)
    rows.sort(
        key=lambda r: (
            r["phase"] != "produce",
            r["record_size_bytes"],
            r["acks"],
            r["n"],
            SYSTEM_ORDER.get(r["system"], 9),
            r["system"],
        )
    )
    return rows


def write_md(rows, path, meta):
    lines = [
        "# Multi-client benchmark results",
        "",
        f"- Date: {meta['date']}",
        f"- Mode: {meta.get('mode', 'local')}",
        f"- Nomak source: {meta['nomak_commit']}",
        f"- Nomak multi-shard count: {meta.get('nomak_shards', 1)}",
        f"- Broker CPUs: {meta['broker_cpus']}",
        f"- Client CPUs: {meta['client_cpus']}",
        f"- Records per client process: {meta['records']}",
        f"- Repeats: {meta['repeats']} (tables show medians)",
        f"- Load average at start: {meta['load_start']}",
    ]
    if meta.get("bootstrap"):
        lines.append(f"- Remote bootstrap: `{meta['bootstrap']}`")
    lines += [
        "",
        "sum = sum of per-process records/sec reported by the Kafka tool; wall = total records / inside-container span including JVM startup. CPU% is percent of one core.",
        "",
        "| Phase | Size | acks | N | System | Sum rec/s | Wall rec/s | Broker CPU% | Client CPU% | Sum fetch rec/s |",
        "|---|---:|---|---:|---|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        bcpu = f"{r['broker_cpu_pct']:.0f}" if "broker_cpu_pct" in r else "-"
        ccpu = f"{r['client_cpu_pct']:.0f}" if "client_cpu_pct" in r else "-"
        fetch = f"{r['sum_fetch_rps']:,.0f}" if "sum_fetch_rps" in r else "-"
        lines.append(
            f"| {r['phase']} | {r['record_size_bytes']} | {r['acks']} | {r['n']} | {r['system']} "
            f"| {r['sum_rps']:,.0f} | {r['wall_rps']:,.0f} | {bcpu} | {ccpu} | {fetch} |"
        )
    Path(path).write_text("\n".join(lines) + "\n")


def meta_stub(args, b, load_start):
    mode = "broker-only" if args.broker_only else ("client-only" if args.client_only else "local")
    return {
        "date": time.strftime("%Y-%m-%d"),
        "mode": mode,
        "nomak_commit": base.git_commit_id(base.ROOT),
        "nomak_shards": args.nomak_shards,
        "broker_cpus": cpu_list(b.broker_cpus),
        "client_cpus": cpu_list(b.client_cpus),
        "pin_enabled": b.pin_enabled,
        "bootstrap": args.bootstrap or None,
        "records": {str(k): v for k, v in args.records.items()},
        "warmup_records": args.warmup_records,
        "repeats": args.repeats,
        "partitions": args.partitions,
        "batch_size": args.batch_size,
        "linger_ms": getattr(args, "linger_ms", 0),
        "clients": args.clients,
        "load_start": list(load_start),
        "cpus_limit": os.environ.get("BENCH_CPUS", "4"),
        "mem_limit": os.environ.get("BENCH_MEM", "4g"),
    }


def build_arg_parser():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--systems",
        default="nomak,jocko,kafka",
        help="comma-separated systems: nomak, nomak-single, nomak-multi, jocko, kafka",
    )
    ap.add_argument("--nomak-shards", type=int, default=4, help="shard count for nomak-multi")
    ap.add_argument("--clients", default="1,2,4,8")
    ap.add_argument("--record-sizes", default="100,1024")
    ap.add_argument("--acks", default="1,all")
    ap.add_argument(
        "--records",
        default="100:6000000,1024:2000000",
        help="records per client process, SIZE:COUNT,...",
    )
    ap.add_argument("--warmup-records", type=int, default=200_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--batch-size", type=int, default=16384)
    ap.add_argument("--linger-ms", type=int, default=0, help="producer linger.ms (default 0, omitted when 0)")
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--produce-only", action="store_true")
    ap.add_argument("--no-pin", action="store_true", help="skip taskset CCD pinning (e.g. single-CCD hosts)")
    ap.add_argument(
        "--broker-cpus",
        default="",
        help="restrict the broker to these CPUs (e.g. 0,16 or 0-1,16-17) instead of all of CCD 0; "
        "load generators stay on the other CCD(s) unless --client-cpus is set",
    )
    ap.add_argument(
        "--client-cpus",
        default="",
        help="pin load generators to these CPUs (e.g. 1-15,17-31) or 'rest' for all online CPUs "
        "not in --broker-cpus",
    )
    # Split two-machine options
    ap.add_argument("--broker-only", action="store_true", help="start one published broker and wait until stopped")
    ap.add_argument("--client-only", action="store_true", help="run loadgen clients against --bootstrap <host:port>")
    ap.add_argument("--bootstrap", default="", help="remote broker host:port (required for --client-only)")
    ap.add_argument("--system-label", default="", help="label for remote broker in --client-only results")
    ap.add_argument("--advertised-host", default="127.0.0.1", help="advertised host IP/DNS for --broker-only")
    ap.add_argument("--broker-bind-ip", default="0.0.0.0", help="host bind IP for published broker port")
    ap.add_argument("--broker-port", type=int, default=9092, help="host published TCP port for --broker-only")
    ap.add_argument("--broker-cpu-out", default="", help="optional JSON path to save broker cgroup CPU samples in --broker-only")
    # Build & output options
    ap.add_argument("--skip-build", action="store_true")
    ap.add_argument("--build-jobs", type=int, default=4)
    ap.add_argument("--jocko-dir", default=base.DEFAULT_JOCKO_DIR)
    ap.add_argument("--nomak-bin", default=base.DEFAULT_NOMAK_BIN)
    ap.add_argument("--out", default=os.path.join(HERE, "results-multi"))
    ap.add_argument("--smoke", action="store_true")
    return ap


def validate_args(ap, args):
    if args.broker_only and args.client_only:
        ap.error("--broker-only and --client-only are mutually exclusive")
    if args.client_only and not args.bootstrap:
        ap.error("--client-only requires --bootstrap <host:port>")
    if args.nomak_shards < 1 or args.nomak_shards > 64:
        ap.error("--nomak-shards must be in 1..64")
    if args.smoke:
        args.records = "100:300000,1024:100000"
        args.warmup_records = 20_000
        args.repeats = 1
    args.records = base.parse_num_records_by_size(args.records)
    args.clients = [int(x) for x in args.clients.split(",") if x.strip()]
    args.record_sizes = [int(x) for x in args.record_sizes.split(",") if x.strip()]
    args.acks = [x.strip() for x in args.acks.split(",") if x.strip()]
    systems = [s.strip() for s in args.systems.split(",") if s.strip()]
    if not args.client_only:
        for s in systems:
            try:
                resolve_system_spec(s, nomak_shards=args.nomak_shards)
            except ValueError as exc:
                ap.error(str(exc))
        if args.broker_only and len(systems) != 1:
            ap.error("--broker-only requires exactly one system in --systems")
    for size in args.record_sizes:
        if size not in args.records:
            ap.error(f"no record count for size {size}")
    return systems


def main():
    ap = build_arg_parser()
    args = ap.parse_args()
    systems = validate_args(ap, args)

    b = Bench(args)
    if args.broker_only:
        sys_name = systems[0]
        spec = resolve_system_spec(sys_name, nomak_shards=args.nomak_shards)
        if spec["service"] == "nomak" and not args.skip_build:
            base.run(
                [
                    base.resolve_blood_bin(), "build", "nomak.main", "--release", "--opt", "3",
                    "--lto", "full", "-o", os.path.abspath(args.nomak_bin),
                ],
                cwd=base.ROOT,
                timeout=1200,
            )
        if spec["service"] == "jocko" and not args.skip_build:
            base.run(
                [
                    "docker", "build", "-t", base.JOCKO_IMAGE, "--build-arg",
                    f"CARGO_BUILD_JOBS={args.build_jobs}",
                    os.path.abspath(os.path.expanduser(args.jocko_dir)),
                ],
                timeout=3600,
            )
        if spec["service"] == "kafka":
            base.ensure_image(base.KAFKA_IMAGE)
        run_broker_only(b, sys_name, args)
        return

    stamp = time.strftime("%Y%m%dT%H%M%S")
    raw_dir = os.path.join(args.out, stamp)
    os.makedirs(raw_dir, exist_ok=True)
    load_start = os.getloadavg()
    print(
        f"CCDs: {b.ccds}; pin={b.pin_enabled}; broker CPUs {cpu_list(b.broker_cpus)}; "
        f"client CPUs {cpu_list(b.client_cpus)}",
        flush=True,
    )
    print(f"load average at start: {load_start}; results in {raw_dir}", flush=True)
    results = []
    try:
        base.ensure_image(base.KAFKA_IMAGE)
        if args.client_only:
            run_client_only(b, args, raw_dir, results)
            rows = summarize(results)
            meta = meta_stub(args, b, load_start)
            write_md(rows, os.path.join(raw_dir, "results.md"), meta)
            with open(os.path.join(raw_dir, "results.json"), "w") as fh:
                json.dump({"meta": meta, "results": results, "summary": rows}, fh, indent=2)
        else:
            needs_nomak = any(resolve_system_spec(s, args.nomak_shards)["service"] == "nomak" for s in systems)
            needs_jocko = any(resolve_system_spec(s, args.nomak_shards)["service"] == "jocko" for s in systems)
            if needs_nomak and not args.skip_build:
                base.run(
                    [
                        base.resolve_blood_bin(), "build", "nomak.main", "--release", "--opt", "3",
                        "--lto", "full", "-o", os.path.abspath(args.nomak_bin),
                    ],
                    cwd=base.ROOT,
                    timeout=1200,
                )
            if needs_jocko and not args.skip_build:
                base.run(
                    [
                        "docker", "build", "-t", base.JOCKO_IMAGE, "--build-arg",
                        f"CARGO_BUILD_JOBS={args.build_jobs}",
                        os.path.abspath(os.path.expanduser(args.jocko_dir)),
                    ],
                    timeout=3600,
                )
            for system in systems:
                run_system(b, system, args, raw_dir, results)
                rows = summarize(results)
                meta = meta_stub(args, b, load_start)
                write_md(rows, os.path.join(raw_dir, "results.md"), meta)
                with open(os.path.join(raw_dir, "results.json"), "w") as fh:
                    json.dump({"meta": meta, "results": results, "summary": rows}, fh, indent=2)
    finally:
        b.compose("down", "-v", "--remove-orphans", timeout=300)
    print(f"MULTI_DONE results written to {raw_dir}", flush=True)


if __name__ == "__main__":
    main()
