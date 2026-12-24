"""Integration tests: whole clusters inside the deterministic simulator."""
import random

from swimlab.baseline import HeartbeatConfig
from swimlab.config import Config
from swimlab.messages import State
from swimlab.metrics import analyze, build_cluster
from swimlab.sim import NetConfig, Observation


def test_no_false_positives_on_healthy_network():
    for cfg in (Config.swim(), Config.lifeguard()):
        sim = build_cluster(32, "swim", cfg=cfg, seed=3)
        sim.run(120)
        m = analyze(sim, 0, 120)
        assert m.fp_events_healthy == 0 and m.suspicions_healthy == 0


def test_crash_detected_by_everyone():
    for cfg in (Config.swim(), Config.lifeguard()):
        sim = build_cluster(32, "swim", cfg=cfg, seed=5)
        sim.crash("n007", 10.0)
        sim.run(90)
        m = analyze(sim, 0, 90)
        assert m.undetected == 0
        assert len(m.full_detect) == 1
        lo = cfg.suspicion_min(32)
        assert lo <= m.first_detect[0] < lo + 6 * cfg.probe_interval


def test_heartbeat_baseline_detects_crash():
    sim = build_cluster(16, "heartbeat", hb=HeartbeatConfig(1.0, 5.0), seed=1)
    sim.crash("n003", 10.0)
    sim.run(40)
    m = analyze(sim, 0, 40)
    assert m.undetected == 0
    assert 4.0 <= m.first_detect[0] <= 7.0
    assert m.packets_per_node_sec > 14  # n-1 heartbeats per second


def test_simulation_is_deterministic():
    def run():
        sim = build_cluster(24, "swim", cfg=Config.lifeguard(), seed=9,
                            net=NetConfig(loss=0.05))
        sim.make_slow("n004", 1.0, 3.0)
        sim.crash("n010", 20.0)
        sim.run(80)
        return [(round(o.time, 9), o.observer, o.kind, o.member) for o in sim.observations]
    assert run() == run()


def test_paused_node_processes_backlog_after_pause():
    sim = build_cluster(8, "swim", cfg=Config.swim(), seed=2)
    sim.pause("n001", 5.0, 3.0)
    sim.run(30)
    # nobody crashed, the paused node comes back and the cluster converges
    views = {name: node.view() for name, node in sim.nodes.items()}
    assert all(views[n]["n001"][0] in ("alive", "suspect") for n in views if n != "n001")


def test_refuted_suspicion_keeps_node_alive():
    sim = build_cluster(16, "swim", cfg=Config.swim(), seed=4)
    # partition one node briefly: it gets suspected, then refutes once healed
    sim.set_partition({"n002"}, {f"n{i:03d}" for i in range(16)} - {"n002"}, 10.0, 13.5)
    sim.run(60)
    assert any(o.member == "n002" and o.kind == State.SUSPECT for o in sim.observations)
    final = [node.view()["n002"][0] for name, node in sim.nodes.items() if name != "n002"]
    assert all(s == "alive" for s in final)
    assert sim.nodes["n002"].incarnation >= 1


def test_long_partition_splits_membership():
    names = {f"n{i:03d}" for i in range(12)}
    a = {f"n{i:03d}" for i in range(6)}
    sim = build_cluster(12, "swim", cfg=Config.swim(), seed=6)
    sim.set_partition(a, names - a, 5.0, 200.0)
    sim.run(60)
    v = sim.nodes["n000"].view()
    assert all(v[n][0] == "dead" for n in names - a)
    assert all(v[n][0] == "alive" for n in a)


def test_lifeguard_cuts_false_positives_from_slow_nodes():
    totals = {}
    for label, cfg in (("swim", Config.swim()), ("lifeguard", Config.lifeguard())):
        fp = 0
        for seed in range(2):
            sim = build_cluster(32, "swim", cfg=cfg, seed=seed, net=NetConfig(loss=0.01))
            r = random.Random(seed)
            slow = r.sample(sorted(sim.nodes), 3)
            for s in slow:
                sim.make_slow(s, 0.5, 1.5)
            sim.run(150)
            fp += analyze(sim, 20, 150, slow).suspicions_healthy
        totals[label] = fp
    assert totals["lifeguard"] * 10 < totals["swim"]


def _obs(t, observer, kind, member):
    return Observation(t, observer, kind, member)


def test_metrics_on_a_hand_written_history():
    sim = build_cluster(4, "swim", cfg=Config.swim(), seed=0)
    a, b, c, d = sorted(sim.nodes)
    sim.crashed = {d: 10.0}
    sim.now = 30.0
    sim.observations = [
        _obs(2.0, a, State.DEAD, c),   # false positive, repaired
        _obs(3.0, b, State.DEAD, c),   # same episode
        _obs(4.0, a, State.ALIVE, c),
        _obs(4.0, b, State.ALIVE, c),
        _obs(5.0, a, State.DEAD, d),   # wrong at the time, never corrected
        _obs(15.0, b, State.DEAD, d),
        _obs(16.0, c, State.DEAD, d),
    ]
    sim.observations[0] = Observation(2.0, a, State.DEAD, c, refuted=True)
    m = analyze(sim, 0, 30, slow=[b])
    assert m.fp_events_missed_refute == 1
    assert m.fp_episodes_healthy == 2 and m.fp_events_healthy == 3
    assert m.fp_events_at_healthy == 2  # b is slow
    assert m.first_detect == [5.0] and m.full_detect == [6.0]
    assert m.already_dead == 1 and m.undetected == 0


def test_push_pull_heals_views_that_gossip_left_stale():
    stale = {}
    for interval in (0.0, 10.0):
        total = 0
        for seed in range(3):
            sim = build_cluster(24, "swim", cfg=Config.swim(push_pull_interval=interval),
                                seed=seed, net=NetConfig(loss=0.25))
            sim.at(120.0, lambda s: setattr(s, "net", NetConfig()))  # network recovers
            sim.run(240)
            total += analyze(sim, 0, 240).stale_views
        stale[interval] = total
    assert stale[0.0] > 0
    assert stale[10.0] == 0


def test_random_fault_schedules_converge_after_faults_stop():
    """Random short faults, then quiet: every running pair must agree on 'alive'."""
    for seed in range(12):
        r = random.Random(seed)
        cfg = Config.lifeguard(push_pull_interval=10.0)
        sim = build_cluster(16, "swim", cfg=cfg, seed=seed, net=NetConfig(loss=r.uniform(0, 0.2)))
        names = sorted(sim.nodes)
        dead = r.choice(names)
        sim.crash(dead, r.uniform(5, 60))
        for x in r.sample(names, 3):
            sim.pause(x, r.uniform(5, 50), r.uniform(1, 12))
        group = set(r.sample(names, 5))
        t = r.uniform(5, 50)
        sim.set_partition(group, set(names) - group, t, t + r.uniform(1, 6))
        sim.at(70.0, lambda s: setattr(s, "net", NetConfig()))
        sim.run(250)
        for x in sim.alive_names():
            view = sim.nodes[x].view()
            assert view[dead][0] == "dead", (seed, x)
            assert all(view[y][0] == "alive" for y in sim.alive_names()), (seed, x)
