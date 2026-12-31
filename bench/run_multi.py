#!/usr/bin/env python3
"""Multi-client 3-way benchmark: Nomak vs Jocko vs Apache Kafka 4.0.2.

Runs N copies of Apache's stock kafka-producer-perf-test.sh (or
kafka-consumer-perf-test.sh) at the same time against one topic with 16
partitions, for N = 1, 2, 4, 8. The broker container is pinned with taskset to
one CCD of the host CPU and every load-generator process to the other CCD, so
the brokers and the clients never share cores. Pinning is identical for all
three brokers. Each load-generator process waits on a barrier until it has
been pinned, so no client thread ever runs unpinned.

Reported per run:
  sum_rps        sum of the per-process records/sec printed by the Kafka tools
  wall_rps       total records / (last client finish - first client start),
                 from timestamps taken inside the container just before and
                 just after each Kafka tool, so it includes JVM startup and
                 shutdown but not docker exec overhead
  host_wall_rps  same total divided by the host-side span around the docker
                 exec calls, which also includes exec overhead
  broker_cpu     broker container CPU seconds / wall span (100 = one core)
  client_cpu     CPU seconds of all load-generator client processes / wall span

Usage: BENCH_CPUS=32 BENCH_MEM=40g python3 bench/run_multi.py [--smoke]
See docs/benchmarks.md.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run as base  # noqa: E402

CLK = 1_000_000  # ticks() returns cgroup usage_usec
KAFKA_BIN = base.KAFKA_BIN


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
        ccds = detect_ccds()
        if len(ccds) < 2:
            raise SystemExit(f"expected at least 2 CCDs, found {ccds}")
        self.broker_cpus = ccds[0]
        self.client_cpus = [c for g in ccds[1:] for c in g]
        self.ccds = ccds

    # ---- compose helpers -------------------------------------------------
    def cname(self, service):
        return f"{self.project}-{service}-1"

    def container_pids(self, service):
        out = sh(["docker", "top", self.cname(service), "hpid"], check=False).stdout
        pids = [int(x) for x in out.split() if x.isdigit()]
        return pids

    def pin(self, pids, cpus):
        for p in pids:
            subprocess.run(["taskset", "-a", "-pc", cpu_list(cpus), str(p)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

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

    def exec_lg(self, script, timeout=600):
        return base.exec_loadgen(script, timeout=timeout, nomak_bin=self.args.nomak_bin)

    # ---- one parallel client run ------------------------------------------
    def parallel_clients(self, kind, system, topic, n, per_client, size, acks, group, raw_prefix):
        boot = base.SYSTEMS[system]["bootstrap"]
        tag = f"{kind}-{int(time.time()*1000)}"
        self.exec_lg(f"rm -f /tmp/mb-*")
        procs = []
        for i in range(n):
            if kind == "produce":
                tool = (f"{KAFKA_BIN}/kafka-producer-perf-test.sh --topic {topic}"
                        f" --num-records {per_client} --record-size {size} --throughput -1"
                        f" --producer-props bootstrap.servers={boot} acks={acks}"
                        f" batch.size={self.args.batch_size} compression.type=none"
                        " max.block.ms=60000 delivery.timeout.ms=600000")
            else:
                tool = (f"{KAFKA_BIN}/kafka-consumer-perf-test.sh --bootstrap-server {boot}"
                        f" --topic {topic} --messages {per_client} --group {group}-{i}"
                        " --timeout 120000")
            wrapper = (f"echo $$ > /tmp/mb-ready-{i}; "
                       "while [ ! -f /tmp/mb-go ]; do sleep 0.02; done; "
                       f"date +%s.%N > /tmp/mb-start-{i}; {tool} > /tmp/mb-out-{i} 2>&1; "
                       f"echo $? > /tmp/mb-rc-{i}; date +%s.%N > /tmp/mb-end-{i}")
            cmd = ["docker", "compose", "-f", base.COMPOSE, "-p", self.project,
                   "exec", "-T", "loadgen", "sh", "-c", wrapper]
            env = dict(os.environ, BENCH_PROJECT=self.project,
                       JOCKO_BENCH_IMAGE=base.JOCKO_IMAGE,
                       NOMAK_BENCH_BIN=os.path.abspath(self.args.nomak_bin),
                       PODMAN_COMPOSE_WARNING_LOGS="false")
            procs.append(subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL,
                                          stderr=subprocess.DEVNULL))
        # wait until every wrapper is parked on the barrier
        deadline = time.time() + 120
        while True:
            ready = self.exec_lg("ls /tmp/mb-ready-* 2>/dev/null | wc -l").strip()
            if ready.isdigit() and int(ready) >= n:
                break
            if time.time() > deadline:
                raise TimeoutError("clients did not reach the barrier")
            time.sleep(0.2)
        # pin broker (threads may have changed) and every loadgen process
        bpids = self.container_pids(system)
        self.pin(bpids, self.broker_cpus)
        lpids = self.container_pids("loadgen")
        self.pin(lpids, self.client_cpus)
        bad = self.affinity_violations(bpids, self.broker_cpus) + \
            self.affinity_violations(lpids, self.client_cpus)
        if bad:
            raise RuntimeError(f"affinity not applied: {bad}")

        samples = []
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                samples.append((time.time(), self.ticks(system), self.ticks("loadgen")))
                stop.wait(0.25)

        th = threading.Thread(target=sampler, daemon=True)
        host_t0 = time.time()
        th.start()
        self.exec_lg("touch /tmp/mb-go")
        for p in procs:
            p.wait(timeout=self.args.timeout)
        host_t1 = time.time()
        stop.set()
        th.join()
        samples.append((time.time(), self.ticks(system), self.ticks("loadgen")))

        info = self.exec_lg(
            "for i in $(seq 0 %d); do echo \"== $i $(cat /tmp/mb-rc-$i) $(cat /tmp/mb-start-$i) $(cat /tmp/mb-end-$i)\"; cat /tmp/mb-out-$i; done"
            % (n - 1), timeout=120)
        clients = parse_client_outputs(info)
        for c in clients:
            if c["rc"] != 0:
                raise RuntimeError(f"{kind} client {c['i']} failed rc={c['rc']}: {c['output'][-2000:]}")
        rows = []
        for c in clients:
            if kind == "produce":
                row = base.parse_producer_perf(c["output"])
                base.validate_produce_row(row, per_client, context=f"{system} {topic} client {c['i']}")
            else:
                row = base.parse_consumer_perf(c["output"])
                base.validate_consume_row(row, per_client, context=f"{system} {topic} client {c['i']}")
            row["client"] = c["i"]
            rows.append(row)
        if raw_prefix:
            with open(raw_prefix + ".txt", "w") as fh:
                fh.write(info)

        # CPU over the span covered by client processes, from host samples.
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
            "broker_cpu_pct": (b1 - b0) / CLK / span * 100.0,
            "client_cpu_pct": (l1 - l0) / CLK / span * 100.0,
            "clients": rows,
        }
        if kind == "consume":
            result["sum_fetch_rps"] = sum(r["fetch_records_per_sec"] for r in rows)
        return result

    def cgroup_cpu_file(self, service):
        pid = sh(["docker", "inspect", "-f", "{{.State.Pid}}", self.cname(service)]).stdout.strip()
        rel = Path(f"/proc/{pid}/cgroup").read_text().strip().split(":")[-1]
        return Path("/sys/fs/cgroup" + rel) / "cpu.stat"

    def ticks(self, service):
        # cgroup usage_usec includes CPU of processes that already exited,
        # unlike summing /proc/<pid>/stat of the currently live processes.
        for line in self.cgroup_cpu_file(service).read_text().splitlines():
            if line.startswith("usage_usec "):
                return int(line.split()[1])
        raise RuntimeError("usage_usec missing")

    def create_topic(self, system, topic, partitions):
        boot = base.SYSTEMS[system]["bootstrap"]
        self.exec_lg(f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {boot} --create --topic {topic}"
                     f" --partitions {partitions} --replication-factor 1")

    def delete_topic(self, system, topic):
        base.delete_topic(base.SYSTEMS[system]["bootstrap"], topic, nomak_bin=self.args.nomak_bin)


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


def run_system(b, system, args, raw_dir, results):
    cfg = base.SYSTEMS[system]
    nb = args.nomak_bin
    base.compose("up", "-d", "--wait", cfg["service"], "loadgen", nomak_bin=nb, timeout=600)
    base.wait_ready(cfg["bootstrap"], nomak_bin=nb)
    try:
        for size in args.record_sizes:
            per_client = records_for(args, size)
            for acks in args.acks:
                for n in args.clients:
                    load_before = os.getloadavg()
                    # ---- produce ----
                    topic = f"multi-p-{system}-{size}-{acks}-{n}"
                    # Fresh topic per repeat: repeats must not accumulate log data,
                    # or N=8 x 1024 B x 2,000,000 records x 3 repeats exhausts the
                    # tmpfs data dir (half of host RAM by default).
                    for rep in range(args.repeats):
                        b.create_topic(system, topic, args.partitions)
                        b.parallel_clients("produce", system, topic, n,
                                           min(args.warmup_records, per_client), size, acks,
                                           None, None)
                        r = b.parallel_clients(
                            "produce", system, topic, n, per_client, size, acks, None,
                            os.path.join(raw_dir, f"{system}-produce-{size}-{acks}-n{n}-rep{rep}"))
                        r.update(system=system, phase="produce", record_size_bytes=size,
                                 acks=acks, repeat=rep, partitions=args.partitions,
                                 load_before=load_before)
                        results.append(r)
                        print(json.dumps({k: v for k, v in r.items() if k != "clients"}), flush=True)
                        b.delete_topic(system, topic)

                    # ---- consume ----
                    topic = f"multi-c-{system}-{size}-{acks}-{n}"
                    b.create_topic(system, topic, args.partitions)
                    b.parallel_clients("produce", system, topic, 1, per_client, size, acks,
                                       None, None)
                    for rep in range(args.repeats):
                        r = b.parallel_clients(
                            "consume", system, topic, n, per_client, size, acks,
                            f"multi-{topic}-{rep}",
                            os.path.join(raw_dir, f"{system}-consume-{size}-{acks}-n{n}-rep{rep}"))
                        r.update(system=system, phase="consume", record_size_bytes=size,
                                 acks=acks, repeat=rep, partitions=args.partitions,
                                 load_before=load_before)
                        results.append(r)
                        print(json.dumps({k: v for k, v in r.items() if k != "clients"}), flush=True)
                    b.delete_topic(system, topic)
    finally:
        base.compose("stop", cfg["service"], nomak_bin=nb, timeout=300)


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
            vals = [r[field] for r in rs if field in r]
            if vals:
                row[field] = median(vals)
                row[field + "_min"] = min(vals)
                row[field + "_max"] = max(vals)
        row["repeats"] = len(rs)
        rows.append(row)
    order_s = {"nomak": 0, "jocko": 1, "kafka": 2}
    rows.sort(key=lambda r: (r["phase"] != "produce", r["record_size_bytes"], r["acks"], r["n"],
                             order_s.get(r["system"], 9)))
    return rows


def write_md(rows, path, meta):
    lines = ["# Multi-client benchmark results", "",
             f"- Date: {meta['date']}",
             f"- Nomak source: {meta['nomak_commit']}",
             f"- Broker CPUs (CCD 0): {meta['broker_cpus']}",
             f"- Client CPUs (other CCDs): {meta['client_cpus']}",
             f"- Records per client process: {meta['records']}",
             f"- Repeats: {meta['repeats']} (tables show medians)",
             f"- Load average at start: {meta['load_start']}",
             "",
             "sum = sum of per-process records/sec reported by the Kafka tool; wall = total records / host wall span including JVM startup. CPU% is percent of one core.",
             "",
             "| Phase | Size | acks | N | System | Sum rec/s | Wall rec/s | Broker CPU% | Client CPU% | Sum fetch rec/s |",
             "|---|---:|---|---:|---|---:|---:|---:|---:|---:|"]
    for r in rows:
        lines.append(
            f"| {r['phase']} | {r['record_size_bytes']} | {r['acks']} | {r['n']} | {r['system']} "
            f"| {r['sum_rps']:,.0f} | {r['wall_rps']:,.0f} | {r['broker_cpu_pct']:.0f} "
            f"| {r['client_cpu_pct']:.0f} | "
            + (f"{r['sum_fetch_rps']:,.0f}" if "sum_fetch_rps" in r else "-") + " |")
    Path(path).write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--systems", default="nomak,jocko,kafka")
    ap.add_argument("--clients", default="1,2,4,8")
    ap.add_argument("--record-sizes", default="100,1024")
    ap.add_argument("--acks", default="1,all")
    ap.add_argument("--records", default="100:6000000,1024:2000000",
                    help="records per client process, SIZE:COUNT,...")
    ap.add_argument("--warmup-records", type=int, default=200_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--batch-size", type=int, default=16384)
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--skip-build", action="store_true")
    ap.add_argument("--build-jobs", type=int, default=4)
    ap.add_argument("--jocko-dir", default=base.DEFAULT_JOCKO_DIR)
    ap.add_argument("--nomak-bin", default=base.DEFAULT_NOMAK_BIN)
    ap.add_argument("--out", default=os.path.join(HERE, "results-multi"))
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()
    if args.smoke:
        args.records = "100:300000,1024:100000"
        args.warmup_records = 20000
        args.repeats = 1
    args.records = base.parse_num_records_by_size(args.records)
    args.clients = [int(x) for x in args.clients.split(",")]
    args.record_sizes = [int(x) for x in args.record_sizes.split(",")]
    args.acks = [x for x in args.acks.split(",")]
    systems = [s for s in args.systems.split(",") if s]
    for size in args.record_sizes:
        if size not in args.records:
            ap.error(f"no record count for size {size}")

    stamp = time.strftime("%Y%m%dT%H%M%S")
    raw_dir = os.path.join(args.out, stamp)
    os.makedirs(raw_dir, exist_ok=True)
    b = Bench(args)
    load_start = os.getloadavg()
    print(f"CCDs: {b.ccds}; broker CPUs {cpu_list(b.broker_cpus)}; client CPUs {cpu_list(b.client_cpus)}", flush=True)
    print(f"load average at start: {load_start}; results in {raw_dir}", flush=True)
    results = []
    try:
        if "nomak" in systems and not args.skip_build:
            base.run([base.resolve_blood_bin(), "build", "nomak.main", "--release", "--opt", "3",
                      "--lto", "full", "-o", os.path.abspath(args.nomak_bin)], cwd=base.ROOT, timeout=1200)
        if "jocko" in systems and not args.skip_build:
            base.run(["docker", "build", "-t", base.JOCKO_IMAGE, "--build-arg",
                      f"CARGO_BUILD_JOBS={args.build_jobs}",
                      os.path.abspath(os.path.expanduser(args.jocko_dir))], timeout=3600)
        base.ensure_image(base.KAFKA_IMAGE)
        for system in systems:
            run_system(b, system, args, raw_dir, results)
            rows = summarize(results)
            write_md(rows, os.path.join(raw_dir, "results.md"), meta_stub(args, b, load_start))
            with open(os.path.join(raw_dir, "results.json"), "w") as fh:
                json.dump({"meta": meta_stub(args, b, load_start), "results": results,
                           "summary": rows}, fh, indent=2)
    finally:
        base.compose("down", "-v", "--remove-orphans", nomak_bin=args.nomak_bin, timeout=300)
    print(f"MULTI_DONE results written to {raw_dir}", flush=True)


def meta_stub(args, b, load_start):
    return {
        "date": time.strftime("%Y-%m-%d"),
        "nomak_commit": base.git_commit_id(base.ROOT),
        "broker_cpus": cpu_list(b.broker_cpus),
        "client_cpus": cpu_list(b.client_cpus),
        "records": {str(k): v for k, v in args.records.items()},
        "warmup_records": args.warmup_records,
        "repeats": args.repeats,
        "partitions": args.partitions,
        "clients": args.clients,
        "load_start": list(load_start),
        "cpus_limit": os.environ.get("BENCH_CPUS", "4"),
        "mem_limit": os.environ.get("BENCH_MEM", "4g"),
    }


if __name__ == "__main__":
    main()
