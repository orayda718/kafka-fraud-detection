#!/usr/bin/env python3
"""Measure baseline broker throughput and latency for a controlled run.

    Throughput is measured in msgs/sec and MB/sec.
    Latency is measured as avg, max, p50, p95 and p99 (ms).

A full run is 27 measurements:
    - partitions (1, 3, 6)
    - producer acks (0, 1, all)
    - each combination 3 times

Each measurement:
  1. creates a fresh topic bench-p<N> (replication factor 3,
     min.insync.replicas=2), so earlier runs don't change the log size,
  2. runs kafka-producer-perf-test.sh inside kafka1 (--throughput -1, i.e. as
     fast as possible) and parses its final summary line,
  3. runs kafka-consumer-perf-test.sh against the same topic with a fresh
     consumer group and parses its summary,
  4. appends one row to experiments/results/bench/broker_raw.csv and deletes
     the topic.

At the end, broker_summary.csv is rebuilt from every row in broker_raw.csv
(mean and standard deviation per partitions x acks x message size), so
cells can be re-run separately and still end up in one table.

Notes:
  - enable.idempotence=false is set for every acks value: the producer refuses
    to start with acks=0 or 1 otherwise, and using it for all three keeps acks
    the only variable.
  - With acks=0 nothing is acknowledged, so the producer "latency" is only the
    time to hand the batch to the socket, not a round trip.
  - The perf tools run inside kafka1, on the same host as all three brokers.
    There is no real network and they compete with the brokers for CPU, so
    these numbers are an upper bound on throughput and a lower bound on latency.

Usage (from the repo root, cluster running, venv active):
  python experiments/bench/bench.py                       # full matrix, 3 runs each
  python experiments/bench/bench.py --quick               # 1 run, 100k records (smoke test)
  python experiments/bench/bench.py --partitions 6 --acks all --runs 1
"""
import argparse
import csv
import os
import re
import statistics
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096")
INTERNAL_BOOTSTRAP = "kafka1:19092,kafka2:19092,kafka3:19092"
KAFKA_BIN = "/opt/kafka/bin"
RUNNER = "kafka1"  # container the perf tools run in
BROKERS = (1, 2, 3)
RESULTS = Path(__file__).resolve().parents[1] / "results" / "bench"
RAW_CSV = RESULTS / "broker_raw.csv"
SUMMARY_CSV = RESULTS / "broker_summary.csv"

RAW_FIELDS = [
    "started_at", "run_id", "partitions", "acks", "run", "num_records", "record_size",
    "prod_records", "prod_records_per_sec", "prod_mb_per_sec",
    "prod_avg_ms", "prod_max_ms", "prod_p50_ms", "prod_p95_ms", "prod_p99_ms", "prod_p999_ms",
    "cons_records", "cons_records_per_sec", "cons_mb_per_sec",
    "cons_fetch_records_per_sec", "cons_fetch_mb_per_sec", "cons_rebalance_ms",
]
METRICS = [f for f in RAW_FIELDS if f.startswith(("prod_", "cons_"))]
GROUP_KEYS = ("partitions", "acks", "num_records", "record_size")

# Final line of kafka-producer-perf-test, e.g.
# 1000000 records sent, 154344.8 records/sec (29.44 MB/sec), 812.41 ms avg latency,
# 1424.00 ms max latency, 853 ms 50th, 1250 ms 95th, 1360 ms 99th, 1411 ms 99.9th.
PRODUCER_SUMMARY = re.compile(
    r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), "
    r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
    r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99\.9th")


def docker(*args, timeout=None):
    # MSYS_NO_PATHCONV stops Git Bash from rewriting /opt/kafka/... into a Windows path.
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    return subprocess.run(["docker", *args], capture_output=True, text=True,
                          env=env, timeout=timeout)


def kafka_tool(tool, *args, timeout=900):
    res = docker("exec", RUNNER, f"{KAFKA_BIN}/{tool}", *args, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"{tool} failed (exit {res.returncode}):\n{res.stderr.strip()}")
    return res.stdout


# --- topics ------------------------------------------------------------------

def topic_partitions(admin, topic):
    """{partition: (leader, isr_count)}, or None if the topic doesn't exist."""
    try:
        md = admin.list_topics(topic, timeout=2.0).topics.get(topic)
    except Exception:
        return None
    if md is None or md.error is not None:
        return None
    return {p.id: (p.leader, len(p.isrs)) for p in md.partitions.values()}


def delete_topic(admin, topic, timeout=60):
    if topic not in admin.list_topics(timeout=5.0).topics:
        return
    for fut in admin.delete_topics([topic]).values():
        try:
            fut.result(timeout=60)
        except Exception as e:  # already being deleted
            print(f"  warning: deleting {topic}: {e}")
    # Deletion is asynchronous; creating the topic again too early fails.
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if topic not in admin.list_topics(timeout=5.0).topics:
            return
        time.sleep(0.5)
    sys.exit(f"Topic {topic} still exists {timeout}s after deleting it.")


def create_topic(admin, topic, partitions, timeout=60):
    """Create a fresh topic and wait until every partition has 3 in-sync replicas."""
    delete_topic(admin, topic)
    new = NewTopic(topic, num_partitions=partitions, replication_factor=3,
                   config={"min.insync.replicas": "2"})
    deadline = time.monotonic() + timeout
    while True:
        try:
            for fut in admin.create_topics([new]).values():
                fut.result(timeout=60)
            break
        except Exception as e:  # e.g. TOPIC_ALREADY_EXISTS while a delete finishes
            if time.monotonic() > deadline:
                sys.exit(f"Couldn't create {topic}: {e}")
            time.sleep(1)
    while time.monotonic() < deadline:
        state = topic_partitions(admin, topic)
        if state and len(state) == partitions and all(
                leader >= 0 and isr == 3 for leader, isr in state.values()):
            return
        time.sleep(0.5)
    sys.exit(f"{topic} never reached 3 in-sync replicas on every partition. "
             "Check ./scripts/cluster-status.sh")


# --- perf tools --------------------------------------------------------------

def parse_producer(out):
    matches = PRODUCER_SUMMARY.findall(out)
    if not matches:
        raise ValueError(f"No producer summary line in output:\n{out[-2000:]}")
    n, rps, mbps, avg, mx, p50, p95, p99, p999 = matches[-1]
    return {
        "prod_records": int(n), "prod_records_per_sec": float(rps),
        "prod_mb_per_sec": float(mbps), "prod_avg_ms": float(avg), "prod_max_ms": float(mx),
        "prod_p50_ms": int(p50), "prod_p95_ms": int(p95), "prod_p99_ms": int(p99),
        "prod_p999_ms": int(p999),
    }


def parse_consumer(out):
    """kafka-consumer-perf-test prints a CSV-style header line and one data line."""
    lines = [line.strip() for line in out.splitlines() if line.strip()]
    for i, line in enumerate(lines[:-1]):
        if "MB.sec" in line and "nMsg.sec" in line:
            stats = dict(zip((h.strip() for h in line.split(",")),
                             (v.strip() for v in lines[i + 1].split(","))))
            break
    else:
        raise ValueError(f"No consumer summary in output:\n{out[-2000:]}")
    return {
        "cons_records": int(float(stats["data.consumed.in.nMsg"])),
        "cons_records_per_sec": float(stats["nMsg.sec"]),
        "cons_mb_per_sec": float(stats["MB.sec"]),
        "cons_fetch_records_per_sec": float(stats["fetch.nMsg.sec"]),
        "cons_fetch_mb_per_sec": float(stats["fetch.MB.sec"]),
        "cons_rebalance_ms": int(float(stats["rebalance.time.ms"])),
    }


def run_producer(topic, acks, num_records, record_size):
    out = kafka_tool(
        "kafka-producer-perf-test.sh", "--topic", topic,
        "--num-records", str(num_records), "--record-size", str(record_size),
        "--throughput", "-1",
        "--producer-props", f"bootstrap.servers={INTERNAL_BOOTSTRAP}", f"acks={acks}",
        "enable.idempotence=false")
    return parse_producer(out)


def run_consumer(topic, num_records, run_id):
    out = kafka_tool(
        "kafka-consumer-perf-test.sh", "--bootstrap-server", INTERNAL_BOOTSTRAP,
        "--topic", topic, "--messages", str(num_records),
        "--group", f"bench-{run_id}",
        # Stop waiting after 30 s without data (acks=0 can lose records, so
        # the topic may hold fewer than num_records).
        "--timeout", "30000")
    return parse_consumer(out)


# --- results -----------------------------------------------------------------

def append_raw(row):
    RESULTS.mkdir(parents=True, exist_ok=True)
    new_file = not RAW_CSV.exists()
    with RAW_CSV.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=RAW_FIELDS)
        if new_file:
            w.writeheader()
        w.writerow(row)


def mean_std(values):
    values = [float(v) for v in values if v not in ("", None)]
    if not values:
        return None, None
    sd = statistics.stdev(values) if len(values) > 1 else 0.0
    return statistics.mean(values), sd


def acks_order(acks):
    return {"0": 0, "1": 1, "all": 2}.get(acks, 3)


def write_summary():
    """Rebuild broker_summary.csv from every row in broker_raw.csv."""
    rows = list(csv.DictReader(RAW_CSV.open()))
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in GROUP_KEYS)].append(r)

    fields = [*GROUP_KEYS, "runs"] + [f"{m}_{s}" for m in METRICS for s in ("mean", "std")]
    out = []
    for key in sorted(groups, key=lambda k: (int(k[0]), acks_order(k[1]), int(k[2]), int(k[3]))):
        runs = groups[key]
        row = dict(zip(GROUP_KEYS, key), runs=len(runs))
        for m in METRICS:
            mean, sd = mean_std(r[m] for r in runs)
            row[f"{m}_mean"] = None if mean is None else round(mean, 2)
            row[f"{m}_std"] = None if sd is None else round(sd, 2)
        out.append(row)
    with SUMMARY_CSV.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(out)
    return out


def print_summary(summary):
    print(f"\n{'part':>4} {'acks':>4} {'runs':>4} | {'prod msg/s':>17} {'MB/s':>13} "
          f"{'p50':>6} {'p95':>6} {'p99 ms':>13} | {'cons msg/s':>17}")
    for r in summary:
        def ms(m, nd=0):
            return f"{r[m + '_mean']:.{nd}f} +/- {r[m + '_std']:.{nd}f}"
        print(f"{r['partitions']:>4} {r['acks']:>4} {r['runs']:>4} | "
              f"{ms('prod_records_per_sec'):>17} {ms('prod_mb_per_sec', 2):>13} "
              f"{r['prod_p50_ms_mean']:>6.0f} {r['prod_p95_ms_mean']:>6.0f} "
              f"{ms('prod_p99_ms'):>13} | {ms('cons_records_per_sec'):>17}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--partitions", type=int, nargs="+", default=[1, 3, 6])
    ap.add_argument("--acks", nargs="+", choices=("0", "1", "all"), default=["0", "1", "all"])
    ap.add_argument("--runs", type=int, default=3, help="runs per partitions x acks setting")
    ap.add_argument("--num-records", type=int, default=1_000_000)
    ap.add_argument("--record-size", type=int, default=200, help="bytes per record")
    ap.add_argument("--quick", action="store_true",
                    help="smoke test: 1 run per setting, 100k records")
    args = ap.parse_args()
    if args.quick:
        args.runs, args.num_records = 1, 100_000

    if docker("ps").returncode != 0:
        sys.exit("Docker isn't running. Start Docker Desktop and run `docker compose up -d`.")
    for b in BROKERS:
        docker("start", f"kafka{b}")
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})

    total = len(args.partitions) * len(args.acks) * args.runs
    print(f"{total} measurements: partitions {args.partitions} x acks {args.acks} "
          f"x {args.runs} runs, {args.num_records:,} records of {args.record_size} B")
    done = 0
    for partitions in args.partitions:
        topic = f"bench-p{partitions}"
        for acks in args.acks:
            for run in range(1, args.runs + 1):
                done += 1
                run_id = uuid.uuid4().hex[:8]
                print(f"\n=== [{done}/{total}] {topic} acks={acks} run {run} ({run_id})")
                create_topic(admin, topic, partitions)
                row = {
                    "started_at": datetime.now().isoformat(timespec="seconds"),
                    "run_id": run_id, "partitions": partitions, "acks": acks, "run": run,
                    "num_records": args.num_records, "record_size": args.record_size,
                }
                row.update(run_producer(topic, acks, args.num_records, args.record_size))
                print(f"  producer  {row['prod_records_per_sec']:>10,.0f} msg/s  "
                      f"{row['prod_mb_per_sec']:6.2f} MB/s  p50/p95/p99 "
                      f"{row['prod_p50_ms']}/{row['prod_p95_ms']}/{row['prod_p99_ms']} ms")
                row.update(run_consumer(topic, args.num_records, run_id))
                print(f"  consumer  {row['cons_records_per_sec']:>10,.0f} msg/s  "
                      f"{row['cons_mb_per_sec']:6.2f} MB/s  ({row['cons_records']:,} records)")
                if row["cons_records"] < row["prod_records"]:
                    print(f"  note: consumer read {row['cons_records']:,} of "
                          f"{row['prod_records']:,} records sent")
                append_raw(row)
                delete_topic(admin, topic)

    summary = write_summary()
    print(f"\nRaw rows appended to {RAW_CSV}\nSummary (all raw rows) written to {SUMMARY_CSV}")
    print_summary(summary)
    if "0" in args.acks:
        print("\nacks=0 latency is send time only: the producer gets no acknowledgement.")


if __name__ == "__main__":
    main()
