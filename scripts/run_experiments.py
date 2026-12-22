"""Run every experiment in the README and write reports/*.json.

    python scripts/run_experiments.py            # default size (about 10 min on 8 cores)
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
    "heartbeat": None,
}
HB = HeartbeatConfig(interval=1.0, timeout=5.0)


def run_one(job: dict) -> dict:
    """One simulated cluster run; returns raw metrics plus the job description."""
    variant, n, seed = job["variant"], job["n"], job["seed"]
    proto = "heartbeat" if variant == "heartbeat" else "swim"
    sim = build_cluster(n, proto, cfg=VARIANTS[variant], hb=HB,
                        net=NetConfig(loss=job["loss"]), seed=seed)
    rng = random.Random(10_000 + seed)  # same faults for every variant at a seed
    names = sorted(sim.nodes)
    slow = rng.sample(names, job["slow"])
    for s in slow:
        sim.make_slow(s, 0.5 * job["delay"], 1.5 * job["delay"])
    healthy = [x for x in names if x not in slow]
    crashes = rng.sample(healthy, job["crashes"])
    dur, warm = job["duration"], job["warmup"]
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


def summarize(rows, keys):
    """Group raw rows by ``keys`` and aggregate across seeds."""
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r)
    out = []
    for k, rs in sorted(groups.items(), key=lambda kv: tuple(str(x) for x in kv[0])):
        first = [x for r in rs for x in r["first_detect"]]
        full = [x for r in rs for x in r["full_detect"]]
        window_h = sum(r["duration"] - r["warmup"] for r in rs) / 3600.0
        out.append({
            **dict(zip(keys, k)),
            "runs": len(rs),
            "crashes": sum(r["crashes"] for r in rs),
            "undetected": sum(r["undetected"] for r in rs),
            "first_detect_median_s": _median(first),
            "first_detect_p95_s": _p95(first),
            "full_detect_median_s": _median(full),
            "full_detect_p95_s": _p95(full),
            "fp_events_healthy": sum(r["fp_events_healthy"] for r in rs),
            "fp_episodes_healthy": sum(r["fp_episodes_healthy"] for r in rs),
            "fp_episodes_healthy_per_hour": sum(r["fp_episodes_healthy"] for r in rs) / window_h,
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
    ap.add_argument("--only", choices=["scaling", "slow", "loss"])
    ap.add_argument("--workers", type=int, default=os.cpu_count())
    args = ap.parse_args()
    seeds = 2 if args.quick else 5
    dur = 150.0 if args.quick else 300.0
    base = dict(loss=0.01, slow=0, delay=0.0, crashes=2, duration=dur, warmup=30.0)

    exps = {}
    sizes = [16, 32, 64] if args.quick else [16, 32, 64, 128, 256]
    exps["scaling"] = ([dict(base, exp="scaling", variant=v, n=n, seed=s, crashes=3)
                        for v in ("swim", "lifeguard", "heartbeat") for n in sizes
                        for s in range(min(seeds, 3))], ["variant", "n"])
    delays = [1.0, 4.0] if args.quick else [0.5, 1.0, 2.0, 4.0, 8.0]
    exps["slow"] = ([dict(base, exp="slow", variant=v, n=64, seed=s, slow=4, delay=d)
                     for v in VARIANTS for d in delays for s in range(seeds)],
                    ["variant", "delay"])
    losses = [0.0, 0.1] if args.quick else [0.0, 0.05, 0.10, 0.20]
    exps["loss"] = ([dict(base, exp="loss", variant=v, n=64, seed=s, loss=p)
                     for v in ("swim", "lifeguard", "heartbeat") for p in losses
                     for s in range(min(seeds, 3))], ["variant", "loss"])

    REPORTS.mkdir(exist_ok=True)
    meta = {"quick": args.quick, "seeds": seeds, "duration_s": dur,
            "python": sys.version.split()[0], "workers": args.workers}
    with ProcessPoolExecutor(args.workers) as pool:
        for name, (jobs, keys) in exps.items():
            if args.only and name != args.only:
                continue
            t0 = time.time()
            # longest jobs first for better packing
            jobs.sort(key=lambda j: -(j["n"] ** 2 if j["variant"] == "heartbeat" else j["n"] * 8))
            rows = list(pool.map(run_one, jobs))
            summary = summarize(rows, keys)
            (REPORTS / f"{name}.json").write_text(json.dumps(
                {"meta": {**meta, "experiment": name, "jobs": len(jobs),
                          "wall_s": round(time.time() - t0, 1)},
                 "summary": summary, "runs": rows}, indent=1))
            print(f"{name}: {len(jobs)} runs in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
