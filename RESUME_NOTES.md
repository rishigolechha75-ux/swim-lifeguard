# Status (unfinished run, 2026-12-23)

Done: SWIM + Lifeguard node, simulator, heartbeat baseline, metrics, UDP transport + CLI,
40 passing tests, full experiments in reports/{scaling,slow,loss}.json.

Left: charts script (palette slots blue #257de0, orange #f47230, aqua #00b894, yellow #f2a600,
magenta #ee7fac, green #008a17), README, WALKTHROUGH, GitHub Actions CI, private repo push,
PROJECT_LOG row.

Findings to write up (numbers from reports/, do not round):
- slow.json n=64, 4 slow receivers, 5 seeds x 270 s: healthy FP episodes SWIM 57/94/79/298 at
  D=1/2/4/8 s vs Lifeguard 0/0/1/10; LHM alone does most of it; heartbeat 0 until D=4, 274 at D=8.
- Residual SWIM FPs come from the epidemic tail: a node occasionally misses a refutation
  (retransmit limit 8 at n=64). memberlist's push-pull anti-entropy would fix this; not implemented.
- loss.json: Lifeguard does NOT help under uniform packet loss (10%: 14 vs SWIM 18 episodes; 20%: 35 vs 284).
- scaling.json: SWIM ~2.4-3.1 packets/node/s flat vs heartbeat 13.5 -> 253 at n=16 -> 256.
