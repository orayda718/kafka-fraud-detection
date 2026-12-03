#!/usr/bin/env python3
"""Check exactly-once alerting across a failure.

Each run:
  1. starts the detector with a new APP_ID (verify-<run_id>), so it has its own
     consumer group, state stores and internal topics, and waits until it has
     caught up on the existing `payments` history,
  2. runs the simulator in normal mode (guards on) with a fixed schedule of
     injections, a fresh random seed (so payment ids never repeat earlier runs)
     and its own injection log,
  3. partway through (--kill-at, 40% by default) hard-kills the detector
     (TerminateProcess on Windows, SIGKILL elsewhere, so no offsets are
     committed on the way down), `docker kill`s a broker, or both, and restarts
     them after --down seconds,
  4. after the simulator finishes, waits until the detector has committed every
     payment, plus --settle seconds, then stops it,
  5. reads `fraud-alerts` with isolation.level=read_committed and matches the
     alerts to the injections.

An alert matches an injection when its rule is the injection's expected_rule,
its card_id is the injected card and the injection's trigger_payment_id is in
its payment_ids. alert_id is ignored: it is a random UUID, different every
time an alert is re-emitted. Each injection then has 0 alerts (missing),
1 (correct) or more (duplicate). Alerts about this run's payments that match
no injection are false alerts. Alerts that only cite payments from before the
run (the detector replaying old history) are ignored.

Results:
  experiments/results/verify/runs.csv          one row per run, totals and per rule
  experiments/results/verify/per_event_<run_id>.csv   one row per injection
  experiments/results/verify/logs/             detector and simulator output, injection logs

Expected: exactly_once_v2 gives 0 missing and 0 duplicates. at_least_once
can duplicate alerts emitted after the last offset commit (every 30 s by
default), mainly for OVER_LIMIT; stateful rules may suppress the replay.

Usage (from the repo root, cluster running, detector built with `mvn -q package`):
  python experiments/verify/verify_eos.py --guarantee exactly_once_v2 --fail detector
  python experiments/verify/verify_eos.py --guarantee at_least_once --fail both --runs 3
  python experiments/verify/verify_eos.py --guarantee at_least_once --types limit   # ALOS check
"""
import argparse
import csv
import json
import os
import random
import subprocess
import sys
import time
import uuid
from collections import Counter
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096")
REPO = Path(__file__).resolve().parents[2]
JAR = REPO / "detector" / "target" / "fraud-detector-0.1.0-jar-with-dependencies.jar"
APP_SOURCE = REPO / "detector" / "src" / "main" / "java" / "ca" / "uwo" / "cs4411" / "fraud" / "FraudDetectorApp.java"
SIMULATOR = REPO / "simulator" / "simulator.py"
RESULTS = REPO / "experiments" / "results" / "verify"
LOGS = RESULTS / "logs"
PAYMENTS, ALERTS = "payments", "fraud-alerts"
BROKERS = (1, 2, 3)
RULES = ("VELOCITY", "GEO_MISMATCH", "AMOUNT_SPIKE", "OVER_LIMIT")
INJECTION_TYPES = ("burst", "travel", "spike", "limit")

RUN_FIELDS = [
    "started_at", "run_id", "app_id", "guarantee", "fail", "victim", "seed", "rate",
    "duration_s", "kill_at_s", "down_s",
    "payments", "injected", "correct", "missing", "duplicates", "extra_alerts",
    "false_alerts", "alerts_in_run", "alerts_ignored_history",
] + [f"{r}_{k}" for r in RULES for k in ("injected", "missing", "duplicates")]
EVENT_FIELDS = ["injection_id", "type", "expected_rule", "card_id", "trigger_payment_id",
                "started_at_ms", "completed_at_ms", "alerts", "status", "other_alerts_same_card_rule"]


def now():
    return time.monotonic()


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True)


# --- detector ----------------------------------------------------------------

def start_detector(guarantee, app_id, log_path):
    env = {**os.environ, "APP_ID": app_id, "GUARANTEE": guarantee, "BOOTSTRAP": BOOTSTRAP}
    log = log_path.open("a")
    log.write(f"\n--- started {datetime.now().isoformat(timespec='seconds')} ---\n")
    log.flush()
    return subprocess.Popen(["java", "-jar", str(JAR)], env=env, stdout=log,
                            stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)


def kill_detector(proc):
    """Hard kill: Popen.kill() is TerminateProcess on Windows and SIGKILL elsewhere.

    The JVM's shutdown hook (streams.close()) never runs, so nothing is
    committed on the way down. A graceful stop would hide duplicates.
    """
    if proc.poll() is None:
        proc.kill()
    proc.wait(30)


# --- Kafka helpers -----------------------------------------------------------

def end_offsets(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"verify-probe-{uuid.uuid4()}"})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
    finally:
        c.close()


def committed_lag(admin, group, topic):
    """Messages in `topic` the group has not committed yet (a fresh group starts at the beginning)."""
    ends = end_offsets(topic)
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"verify-probe-{uuid.uuid4()}"})
    try:
        lows = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[0] for p in ends}
    finally:
        c.close()
    req = ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in ends])
    # A fresh admin client and a timeout on every call: a long-lived client sometimes never
    # completes this request, and a .result() without a timeout then blocks the run forever.
    # On a timeout the lag is overestimated and the caller simply checks again.
    fresh = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        res = fresh.list_consumer_group_offsets([req], request_timeout=10)[group].result(timeout=15)
        committed = {tp.partition: tp.offset for tp in res.topic_partitions}
    except Exception:
        committed = {}
    return sum(end - max(committed.get(p, -1), lows[p]) for p, end in ends.items())


def wait_caught_up(admin, group, timeout, proc, label):
    deadline, last_print = now() + timeout, 0
    while now() < deadline:
        if proc.poll() is not None:
            sys.exit(f"Detector exited (code {proc.returncode}) while {label}; see its log.")
        lag = committed_lag(admin, group, PAYMENTS)
        if lag <= 0:
            return True
        if now() - last_print > 10:
            print(f"  {label}: {lag:,} payments not committed yet")
            last_print = now()
        time.sleep(2)
    return False


def read_topic(topic, start_offsets, timeout=60):
    """Every record in `topic` from start_offsets up to the current end, read_committed."""
    ends = end_offsets(topic)
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"verify-read-{uuid.uuid4()}",
                  "isolation.level": "read_committed", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    c.assign([TopicPartition(topic, p, start_offsets.get(p, 0)) for p in ends])
    out, deadline = [], now() + timeout
    remaining = {p for p, end in ends.items() if end > start_offsets.get(p, 0)}
    while remaining and now() < deadline:
        msg = c.poll(0.5)
        if msg is not None and not msg.error():
            try:
                out.append(json.loads(msg.value()))
            except (TypeError, ValueError):
                pass
        # Aborted records and transaction markers are skipped but still advance the position.
        for tp in c.position([TopicPartition(topic, p) for p in list(remaining)]):
            if tp.offset >= ends[tp.partition]:
                remaining.discard(tp.partition)
    c.close()
    if remaining:
        print(f"  warning: stopped reading {topic} before the end of partitions {sorted(remaining)}")
    return out


def other_detector_running(admin):
    """True if the default `fraud-detector` app has live members (its alerts would look like duplicates)."""
    try:
        desc = admin.describe_consumer_groups(["fraud-detector"])["fraud-detector"].result(timeout=15)
        return len(desc.members) > 0
    except Exception:
        return False


def load_injections(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


# --- matching ----------------------------------------------------------------

def match(injections, alerts, run_payment_ids):
    """Count alerts per injection; returns (per_event rows, false alerts, ignored alerts)."""
    in_run = [a for a in alerts if run_payment_ids.intersection(a.get("payment_ids") or [])]
    ignored = len(alerts) - len(in_run)
    matched = set()
    events = []
    for inj in injections:
        hits = [i for i, a in enumerate(in_run)
                if a.get("rule") == inj["expected_rule"] and a.get("card_id") == inj["card_id"]
                and inj["trigger_payment_id"] in (a.get("payment_ids") or [])]
        others = sum(1 for a in in_run if a.get("rule") == inj["expected_rule"]
                     and a.get("card_id") == inj["card_id"]) - len(hits)
        matched.update(hits)
        n = len(hits)
        events.append({
            "injection_id": inj["injection_id"], "type": inj["type"],
            "expected_rule": inj["expected_rule"], "card_id": inj["card_id"],
            "trigger_payment_id": inj["trigger_payment_id"],
            "started_at_ms": inj["started_at_ms"], "completed_at_ms": inj["completed_at_ms"],
            "alerts": n, "status": "missing" if n == 0 else "ok" if n == 1 else "duplicate",
            "other_alerts_same_card_rule": others,
        })
    false_alerts = [a for i, a in enumerate(in_run) if i not in matched]
    return events, false_alerts, ignored


# --- one run -----------------------------------------------------------------

def fail(kind, victim, proc_holder):
    if kind in ("detector", "both"):
        kill_detector(proc_holder["proc"])
    if kind in ("broker", "both"):
        docker("kill", f"kafka{victim}")


def recover(kind, victim, proc_holder, args, app_id, det_log):
    if kind in ("broker", "both"):
        docker("start", f"kafka{victim}")
    if kind in ("detector", "both"):
        proc_holder["proc"] = start_detector(args.guarantee, app_id, det_log)


def run_once(args, admin):
    run_id = uuid.uuid4().hex[:8]
    app_id = f"verify-{run_id}"
    seed = random.randrange(1_000_000)
    started_at = datetime.now().isoformat(timespec="seconds")
    LOGS.mkdir(parents=True, exist_ok=True)
    det_log, sim_log = LOGS / f"detector_{run_id}.log", LOGS / f"simulator_{run_id}.log"
    inj_log = LOGS / f"injected_{run_id}.log"

    schedule = [args.types[i % len(args.types)] for i in range(args.injections)]
    # Leave time after the last injection starts: a travel injection takes 30 s,
    # and injections still in progress when the simulator stops aren't logged.
    duration = args.inject_start + args.injections * args.inject_every + args.tail
    kill_at = args.kill_at * duration
    print(f"\n=== run {run_id}: {args.guarantee}, fail={args.fail}, {args.injections} injections, "
          f"{duration:.0f} s at {args.rate:g}/s, seed {seed}")

    for b in BROKERS:
        docker("start", f"kafka{b}")
    holder = {"proc": start_detector(args.guarantee, app_id, det_log)}
    try:
        print(f"  detector {app_id} started; replaying existing payments")
        if not wait_caught_up(admin, app_id, args.ready_timeout, holder["proc"], "catching up"):
            sys.exit(f"Detector didn't catch up within {args.ready_timeout:.0f} s.")
        pay_start, alert_start = end_offsets(PAYMENTS), end_offsets(ALERTS)

        sim_cmd = [sys.executable, str(SIMULATOR), "--no-keyboard", "--seed", str(seed),
                   "--rate", str(args.rate), "--duration", str(duration),
                   "--inject", ",".join(schedule), "--inject-start", str(args.inject_start),
                   "--inject-every", str(args.inject_every), "--log-file", str(inj_log)]
        with sim_log.open("w") as out:
            sim = subprocess.Popen(sim_cmd, stdout=out, stderr=subprocess.STDOUT,
                                   stdin=subprocess.DEVNULL, cwd=REPO)
            t0 = now()
            if args.fail != "none":
                while now() - t0 < kill_at and sim.poll() is None:
                    time.sleep(0.2)
                print(f"  t={now() - t0:.0f}s: failing {args.fail}"
                      + (f" (kafka{args.broker})" if args.fail != "detector" else ""))
                fail(args.fail, args.broker, holder)
                time.sleep(args.down)
                recover(args.fail, args.broker, holder, args, app_id, det_log)
                print(f"  t={now() - t0:.0f}s: restarted")
            sim.wait()
        if sim.returncode != 0:
            print(f"  warning: simulator exited with code {sim.returncode}; see {sim_log}")

        print("  simulator done; waiting for the detector to commit every payment")
        if not wait_caught_up(admin, app_id, args.drain_timeout, holder["proc"], "draining"):
            print(f"  warning: detector still behind after {args.drain_timeout:.0f} s")
        time.sleep(args.settle)
    finally:
        kill_detector(holder["proc"])
        if args.fail in ("broker", "both"):
            docker("start", f"kafka{args.broker}")

    payments = read_topic(PAYMENTS, pay_start)
    run_ids = {p.get("payment_id") for p in payments} - {None}
    alerts = read_topic(ALERTS, alert_start)
    injections = load_injections(inj_log)
    events, false_alerts, ignored = match(injections, alerts, run_ids)

    with (RESULTS / f"per_event_{run_id}.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=EVENT_FIELDS)
        w.writeheader()
        w.writerows(events)
    if false_alerts:
        with (LOGS / f"false_alerts_{run_id}.jsonl").open("w") as f:
            f.writelines(json.dumps(a) + "\n" for a in false_alerts)

    status = Counter(e["status"] for e in events)
    row = {
        "started_at": started_at, "run_id": run_id, "app_id": app_id,
        "guarantee": args.guarantee, "fail": args.fail,
        "victim": f"kafka{args.broker}" if args.fail in ("broker", "both") else "",
        "seed": seed, "rate": args.rate, "duration_s": round(duration),
        "kill_at_s": round(kill_at) if args.fail != "none" else "",
        "down_s": args.down if args.fail != "none" else "",
        "payments": len(run_ids), "injected": len(events),
        "correct": status["ok"], "missing": status["missing"], "duplicates": status["duplicate"],
        "extra_alerts": sum(e["alerts"] - 1 for e in events if e["alerts"] > 1),
        "false_alerts": len(false_alerts),
        "alerts_in_run": len(alerts) - ignored, "alerts_ignored_history": ignored,
    }
    for rule in RULES:
        mine = [e for e in events if e["expected_rule"] == rule]
        row[f"{rule}_injected"] = len(mine)
        row[f"{rule}_missing"] = sum(1 for e in mine if e["status"] == "missing")
        row[f"{rule}_duplicates"] = sum(1 for e in mine if e["status"] == "duplicate")

    if len(events) < args.injections:
        print(f"  note: {args.injections - len(events)} scheduled injections weren't logged "
              f"(couldn't find a card, or still running at the end); see {sim_log}")
    print(f"  injected {row['injected']}: {row['correct']} ok, {row['missing']} missing, "
          f"{row['duplicates']} duplicated (+{row['extra_alerts']} extra alerts), "
          f"{row['false_alerts']} false alerts on {row['payments']:,} payments")
    for rule in RULES:
        if row[f"{rule}_injected"]:
            print(f"    {rule:13} {row[f'{rule}_injected']:3} injected  "
                  f"{row[f'{rule}_missing']} missing  {row[f'{rule}_duplicates']} duplicated")
    return row


def append_runs(rows):
    path = RESULTS / "runs.csv"
    new_file = not path.exists()
    with path.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=RUN_FIELDS)
        if new_file:
            w.writeheader()
        w.writerows(rows)
    return path


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--guarantee", choices=("exactly_once_v2", "at_least_once"),
                    default="exactly_once_v2")
    ap.add_argument("--fail", choices=("detector", "broker", "both", "none"), default="detector")
    ap.add_argument("--broker", type=int, choices=BROKERS, default=2, help="broker to kill")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--injections", type=int, default=20)
    ap.add_argument("--types", default=",".join(INJECTION_TYPES),
                    help="injection types, used in rotation (e.g. 'limit' for the ALOS check)")
    ap.add_argument("--rate", type=float, default=20, help="normal payments per second")
    ap.add_argument("--inject-start", type=float, default=20, help="seconds before the first injection")
    ap.add_argument("--inject-every", type=float, default=12, help="seconds between injections")
    ap.add_argument("--tail", type=float, default=60,
                    help="seconds the simulator keeps running after the last injection starts")
    ap.add_argument("--kill-at", type=float, default=0.4, help="failure point, fraction of the run")
    ap.add_argument("--down", type=float, default=10, help="seconds before restarting")
    ap.add_argument("--settle", type=float, default=30,
                    help="seconds to wait after the detector has caught up")
    ap.add_argument("--ready-timeout", type=float, default=900,
                    help="seconds to let a new detector replay the existing payments")
    ap.add_argument("--drain-timeout", type=float, default=300)
    args = ap.parse_args()
    args.types = [t.strip() for t in args.types.split(",") if t.strip()]
    if bad := [t for t in args.types if t not in INJECTION_TYPES]:
        sys.exit(f"Unknown injection types {bad}; use {', '.join(INJECTION_TYPES)}.")

    if docker("ps").returncode != 0:
        sys.exit("Docker isn't running. Start Docker Desktop and run `docker compose up -d`.")
    if not JAR.exists():
        sys.exit(f"{JAR} not found. Build it: cd detector && mvn -q package")
    if APP_SOURCE.stat().st_mtime > JAR.stat().st_mtime:
        sys.exit("The detector jar is older than FraudDetectorApp.java (it may not read APP_ID). "
                 "Rebuild it: cd detector && mvn -q package")
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if other_detector_running(admin):
        sys.exit("Another detector (app id fraud-detector) is running. Its alerts would be counted "
                 "as duplicates; stop it first.")

    RESULTS.mkdir(parents=True, exist_ok=True)
    rows = []
    try:
        for _ in range(args.runs):
            rows.append(run_once(args, admin))
    finally:
        if rows:
            path = append_runs(rows)
            print(f"\n=== {len(rows)} run(s) ({args.guarantee}, fail={args.fail}) appended to {path}")
            for k in ("injected", "missing", "duplicates", "extra_alerts", "false_alerts"):
                print(f"  {k:13} total {sum(r[k] for r in rows)}")


if __name__ == "__main__":
    main()
