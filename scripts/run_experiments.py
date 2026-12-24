"""Run every experiment in the README and write reports/*.json.

    python scripts/run_experiments.py            # full size, a few minutes on 10 cores
    python scripts/run_experiments.py --quick    # smoke test (fewer seeds, shorter runs)

Experiments
-----------
scaling     n in {16..256}, 1% loss, 3 crashes per run: detection latency and
            message load for SWIM, SWIM+Lifeguard and all-to-all heartbeats.
slow        n=64 with 4 slow-receiver nodes (inbound delay uniform(0.5D, 1.5D))
            for D in {0.5, 1, 2, 4, 8}s, 1% loss, 2 crashes per run: false
            positives about healthy nodes, plus crash detection latency, for
            SWIM, each Lifeguard component alone, full Lifeguard and heartbeats.
loss        n=64, packet loss in {0, 5, 10, 20}%, 2 crashes per run.
push_pull   n=64, no crashes, 20% loss or slow nodes for the first part of the
            run and a clean network for the last 120 s: how many wrong "dead"
            views survive, with and without anti-entropy.

Heartbeats run twice: with a 5 s timeout, and with a 9 s timeout that puts their
detection latency close to SWIM's at n=64, so false positives can be compared at
equal speed.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from swimlab.baseline import HeartbeatConfig  # noqa: E402
from swimlab.config import Config  # noqa: E402
from swimlab.metrics import analyze, build_cluster  # noqa: E402
from swimlab.sim import NetConfig  # noqa: E402

REPORTS = Path(__file__).resolve().parents[1] / "reports"

VARIANTS = {
    "swim": Config.swim(),
    "swim+lhm": Config.swim(lhm=True, nacks=True),
    "swim+dynamic": Config.swim(dynamic_suspicion=True),
    "swim+buddy": Config.swim(buddy=True),
    "lifeguard": Config.lifeguard(),
    "swim+pushpull": Config.swim(push_pull_interval=30.0),
    "lifeguard+pushpull": Config.lifeguard(push_pull_interval=30.0),
}
HEARTBEATS = {
    "heartbeat-5s": HeartbeatConfig(interval=1.0, timeout=5.0),
    "heartbeat-9s": HeartbeatConfig(interval=1.0, timeout=9.0),
}
ABLATION = ("swim", "swim+lhm", "swim+dynamic", "swim+buddy", "lifeguard")


def run_one(job: dict) -> dict:
    """One simulated cluster run; returns raw metrics plus the job description."""
    variant, n, seed = job["variant"], job["n"], job["seed"]
    proto = "heartbeat" if variant in HEARTBEATS else "swim"
    sim = build_cluster(n, proto, cfg=VARIANTS.get(variant), hb=HEARTBEATS.get(variant),
                        net=NetConfig(loss=job["loss"]), seed=seed)
    rng = random.Random(10_000 + seed)  # same faults for every variant at a seed
    names = sorted(sim.nodes)
    slow = rng.sample(names, job["slow"])
    for s in slow:
        sim.make_slow(s, 0.5 * job["delay"], 1.5 * job["delay"])
    healthy = [x for x in names if x not in slow]
    crashes = rng.sample(healthy, job["crashes"])
    dur, warm = job["duration"], job["warmup"]
    if job.get("heal_at"):
        def heal(s):
            s.net = NetConfig()
            s.slow.clear()
        sim.at(job["heal_at"], heal)
    for i, c in enumerate(crashes):
        sim.crash(c, warm + (dur - warm - 60) * (i + 0.5) / job["crashes"])
    t0 = time.time()
    sim.run(dur)
    m = analyze(sim, warm, dur, slow)
    out = dict(job)
    out.update(m.__dict__)
    out["wall_s"] = round(time.time() - t0, 3)
    return out


def _median(xs):
    return statistics.median(xs) if xs else None


def _p95(xs):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(0.95 * (len(xs) - 1))))]


def bootstrap_ci(xs, reps=10_000, seed=0):
    """95% percentile bootstrap interval for the mean of per-run values."""
    r = random.Random(seed)
    means = sorted(sum(r.choices(xs, k=len(xs))) / len(xs) for _ in range(reps))
    return [means[int(0.025 * reps)], means[int(0.975 * reps) - 1]]


def summarize(rows, keys):
    """Group raw rows by ``keys`` and aggregate across seeds."""
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r)
    out = []
    for k, rs in sorted(groups.items(), key=lambda kv: kv[0]):
        first = [x for r in rs for x in r["first_detect"]]
        full = [x for r in rs for x in r["full_detect"]]
        window_h = sum(r["duration"] - r["warmup"] for r in rs) / 3600.0
        out.append({
            **dict(zip(keys, k)),
            "runs": len(rs),
            "crashes": sum(r["crashes"] for r in rs),
            "already_dead": sum(r["already_dead"] for r in rs),
            "undetected": sum(r["undetected"] for r in rs),
            "first_detect_median_s": _median(first),
            "first_detect_p95_s": _p95(first),
            "full_detect_median_s": _median(full),
            "full_detect_p95_s": _p95(full),
            "fp_events_healthy": sum(r["fp_events_healthy"] for r in rs),
            "fp_episodes_healthy": sum(r["fp_episodes_healthy"] for r in rs),
            "fp_episodes_healthy_per_run": statistics.mean(r["fp_episodes_healthy"] for r in rs),
            "fp_episodes_healthy_per_run_ci95": bootstrap_ci([r["fp_episodes_healthy"] for r in rs]),
            "fp_events_at_healthy": sum(r["fp_events_at_healthy"] for r in rs),
            "fp_events_missed_refute": sum(r["fp_events_missed_refute"] for r in rs),
            "stale_views": sum(r["stale_views"] for r in rs),
            "runs_with_stale_views": sum(r["stale_views"] > 0 for r in rs),
            "fp_events_slow": sum(r["fp_events_slow"] for r in rs),
            "suspicions_healthy": sum(r["suspicions_healthy"] for r in rs),
            "packets_per_node_sec": statistics.mean(r["packets_per_node_sec"] for r in rs),
            "bytes_per_node_sec": statistics.mean(r["bytes_per_node_sec"] for r in rs),
            "refutes": sum(r["refutes"] for r in rs),
            "max_lhm": max(r["max_lhm"] for r in rs),
            "observed_hours": window_h,
        })
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--only", choices=["scaling", "slow", "loss", "push_pull"])
    ap.add_argument("--workers", type=int, default=os.cpu_count())
    args = ap.parse_args()
    seeds = 2 if args.quick else 10
    dur = 150.0 if args.quick else 300.0
    base = dict(loss=0.01, slow=0, delay=0.0, crashes=2, duration=dur, warmup=30.0)

    exps = {}
    sizes = [16, 32, 64] if args.quick else [16, 32, 64, 128, 256]
    exps["scaling"] = ([dict(base, exp="scaling", variant=v, n=n, seed=s, crashes=3)
                        for v in ("swim", "lifeguard", "heartbeat-5s") for n in sizes
                        for s in range(min(seeds, 5))], ["variant", "n"])
    delays = [1.0, 4.0] if args.quick else [0.5, 1.0, 2.0, 4.0, 8.0]
    exps["slow"] = ([dict(base, exp="slow", variant=v, n=64, seed=s, slow=4, delay=d)
                     for v in (*ABLATION, *HEARTBEATS) for d in delays for s in range(seeds)],
                    ["variant", "delay"])
    losses = [0.0, 0.1] if args.quick else [0.0, 0.05, 0.10, 0.20]
    exps["loss"] = ([dict(base, exp="loss", variant=v, n=64, seed=s, loss=p)
                     for v in ("swim", "lifeguard", *HEARTBEATS) for p in losses
                     for s in range(seeds)], ["variant", "loss"])
    exps["push_pull"] = ([dict(base, exp="push_pull", variant=v, n=64, seed=s, crashes=0,
                               heal_at=dur - 120.0, scenario=sc, **faults)
                          for v in ("swim", "swim+pushpull", "lifeguard", "lifeguard+pushpull")
                          for sc, faults in (("loss 20%", dict(loss=0.2)),
                                             ("slow nodes 2 s", dict(slow=4, delay=2.0)))
                          for s in range(seeds)], ["scenario", "variant"])

    REPORTS.mkdir(exist_ok=True)
    meta = {"quick": args.quick, "seeds": seeds, "duration_s": dur,
            "python": sys.version.split()[0], "workers": args.workers}
    with ProcessPoolExecutor(args.workers) as pool:
        for name, (jobs, keys) in exps.items():
            if args.only and name != args.only:
                continue
            t0 = time.time()
            # longest jobs first for better packing
            jobs.sort(key=lambda j: -(j["n"] ** 2 if j["variant"] in HEARTBEATS else j["n"] * 8))
            rows = list(pool.map(run_one, jobs))
            summary = summarize(rows, keys)
            (REPORTS / f"{name}.json").write_text(json.dumps(
                {"meta": {**meta, "experiment": name, "jobs": len(jobs),
                          "wall_s": round(time.time() - t0, 1)},
                 "summary": summary, "runs": rows}, indent=1))
            print(f"{name}: {len(jobs)} runs in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
