"""Fill the result tables in README.md from reports/*.json.

    python scripts/make_tables.py           # rewrite the tables in place
    python scripts/make_tables.py --check   # exit 1 if README and reports disagree (CI)
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAMES = {
    "swim": "SWIM", "swim+lhm": "SWIM + health multiplier",
    "swim+dynamic": "SWIM + dynamic suspicion", "swim+buddy": "SWIM + buddy",
    "lifeguard": "Lifeguard (all three)", "heartbeat-5s": "Heartbeat, 5 s timeout",
    "heartbeat-9s": "Heartbeat, 9 s timeout", "swim+pushpull": "SWIM + push-pull",
    "lifeguard+pushpull": "Lifeguard + push-pull",
}


def load(name):
    return json.loads((ROOT / "reports" / f"{name}.json").read_text())["summary"]


def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|---" + "|---:" * (len(header) - 1) + "|"]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows])


def pivot(rows, key, variants, cell):
    xs = sorted({r[key] for r in rows})
    at = {(r["variant"], r[key]): r for r in rows}
    return xs, [[NAMES[v]] + [cell(at[v, x]) for x in xs] for v in variants]


def scaling():
    rows = load("scaling")
    out = []
    for r in sorted(rows, key=lambda r: (r["n"], r["variant"] != "swim", r["variant"])):
        if r["n"] in (16, 64, 256):
            out.append([f"{r['n']} nodes, {NAMES[r['variant']]}",
                        f"{r['packets_per_node_sec']:.2f}", f"{r['bytes_per_node_sec']:.0f}",
                        f"{r['first_detect_median_s']:.2f}", f"{r['full_detect_median_s']:.2f}",
                        f"{r['crashes'] - r['undetected']}/{r['crashes']}"])
    return table(["Cluster", "Packets/node/s", "Bytes/node/s", "First detection, median s",
                  "Everyone knows, median s", "Crashes detected"], out)


def slow():
    xs, body = pivot(load("slow"), "delay",
                     ("swim", "swim+buddy", "swim+dynamic", "swim+lhm", "lifeguard",
                      "heartbeat-5s", "heartbeat-9s"), lambda r: r["fp_episodes_healthy"])
    return table(["Mean extra delay"] + [f"{x:g} s" for x in xs], body)


def loss():
    xs, body = pivot(load("loss"), "loss",
                     ("swim", "lifeguard", "heartbeat-5s", "heartbeat-9s"),
                     lambda r: r["fp_episodes_healthy"])
    return table(["Packet loss"] + [f"{x * 100:g}%" for x in xs], body)


def push_pull():
    order = ("swim", "swim+pushpull", "lifeguard", "lifeguard+pushpull")
    at = {(r["variant"], r["scenario"]): r for r in load("push_pull")}
    body = []
    for v in order:
        a, b = at[v, "loss 20%"], at[v, "slow nodes 2 s"]
        body.append([NAMES[v].replace(" (all three)", ""), a["stale_views"], b["stale_views"],
                     a["fp_episodes_healthy"], f"{a['bytes_per_node_sec']:.0f}"])
    return table(["Variant", "Wrong views left, after 20% loss", "Wrong views left, after slow nodes",
                  "Incidents, 20% loss", "Bytes/node/s, 20% loss"], body)


def render(text):
    for fn in (scaling, slow, loss, push_pull):
        pat = re.compile(rf"(<!-- table:{fn.__name__} -->\n).*?(\n<!-- /table -->)", re.S)
        text, n = pat.subn(lambda m: m[1] + fn() + m[2], text)
        if n != 1:
            raise SystemExit(f"README marker for table {fn.__name__!r} found {n} times")
    return text


def main():
    readme = ROOT / "README.md"
    old = readme.read_text()
    new = render(old)
    if "--check" in sys.argv:
        if new != old:
            raise SystemExit("README tables do not match reports/; run scripts/make_tables.py")
        print("README tables match reports/")
    else:
        readme.write_text(new)


if __name__ == "__main__":
    main()
