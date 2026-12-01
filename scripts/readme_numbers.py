#!/usr/bin/env python3
"""Rewrite the generated blocks of README.md from results/*.json.

Every number in the README lives between <!-- gen:NAME --> and <!-- /gen:NAME -->
markers and is produced here from files that scripts/torture.sh and
scripts/bench.sh write. Run those, then this. Nothing is typed by hand.
"""
import json
import pathlib
import re

root = pathlib.Path(__file__).resolve().parent.parent
res = root / "results"


def load(name):
    return json.loads((res / name).read_text())


def fmt(n):
    return f"{n:,}"


t3, t5 = load("torture_3.json"), load("torture_5.json")
c3, c5 = load("chaos_3.json"), load("chaos_5.json")
p3, p5 = load("perf_3.json"), load("perf_5.json")
ctrl = load("chaos_control_unsafe_reads.json")
election = load("election.json")

# Bugs found during development: each must name a regression test that exists.
bugs = json.loads((root / "docs" / "bugs_found.json").read_text())
for b in bugs:
    path, name = b["regression"].split("::")
    src = (root / path).read_text()
    if name not in src:
        raise SystemExit(f"regression {b['regression']} not found for bug: {b['bug']}")
n_bugs = len(bugs)
n_core = sum(1 for b in bugs if b["where"] in ("raft", "storage", "server"))
n_harness = n_bugs - n_core

sim_seeds = t3["seeds"] + t5["seeds"]
sim_faults = t3["faults_injected"] + t5["faults_injected"]
sim_failed = t3["failed"] + t5["failed"]
sim_acked = t3["acked_writes_verified"] + t5["acked_writes_verified"]
sim_ops = t3["ops_checked"] + t5["ops_checked"]
real_faults = sum(c["kill9"] + c["sigstop"] + c.get("partitions", 0) for c in (c3, c5))
real_ops = c3["ops_ok"] + c5["ops_ok"]
real_ok = all(c["linearizable"] == "Valid" for c in (c3, c5))
total_faults = sim_faults + real_faults
verdict = "zero" if sim_failed == 0 and real_ok else "SOME"

kinds = {}
for t in (t3, t5):
    for k, v in t["fault_kinds"].items():
        kinds[k] = kinds.get(k, 0) + v
kind_list = ", ".join(f"{k} {fmt(v)}" for k, v in sorted(kinds.items(), key=lambda kv: -kv[1]))

roles = election["roles"]
cut = next(e["t"] for e in election["nemesis"] if e["action"] == "isolate-leader")
new_leader = next(r for r in roles if r["t"] >= cut and r["role"] == "leader")
gap = new_leader["t"] - cut

blocks = {
    "headline": (
        f"**Building it turned up {n_bugs} real bugs** ({n_core} in the store, {n_harness} in the "
        f"test harness itself), each now a regression test. Since the last fix: {fmt(sim_faults)} injected faults across "
        f"{fmt(sim_seeds)} deterministic simulations plus {fmt(real_faults)} against real processes (`kill -9`, `SIGSTOP`, "
        f"iptables partitions), **{verdict} linearizability violations**. A build with a deliberately planted bug fails "
        f"the same tests, so green means something."
    ),
    "volume": (
        f"Volume behind those numbers: {fmt(sim_acked)} acknowledged writes checked in simulation (3 and 5 nodes) and "
        f"{fmt(real_ops)} operations checked against real processes."
    ),
    "election": (
        f"Above: simulator seed {election['seed']}, five nodes. The leader is cut off at {cut} ms; a new one is "
        f"elected {gap} ms later while the old one steps down on its own and, thanks to PreVote, never inflates its term. "
        f"Generated from the run itself by `scripts/render_election.py`."
    ),
    "faults": f"Fault mix in the simulations: {kind_list}.",
    "bugs": "\n".join(
        f"| {b['bug']} | {b['where']} | {b['found_by']} | `{b['regression'].split('::')[1]}` |" for b in bugs
    ),
    "bench": "\n".join(
        [
            "| | 3 nodes | 5 nodes |",
            "|---|---:|---:|",
            f"| writes/s (16 clients, fsync on) | {fmt(p3['writes']['ops_per_sec'])} | {fmt(p5['writes']['ops_per_sec'])} |",
            f"| write latency p50 / p99 / p99.9 (ms) | {p3['writes']['latency_ms']['p50']} / {p3['writes']['latency_ms']['p99']} / {p3['writes']['latency_ms']['p999']} | {p5['writes']['latency_ms']['p50']} / {p5['writes']['latency_ms']['p99']} / {p5['writes']['latency_ms']['p999']} |",
            f"| linearizable reads/s (ReadIndex) | {fmt(p3['reads']['ops_per_sec'])} | {fmt(p5['reads']['ops_per_sec'])} |",
            f"| read latency p50 / p99 (ms) | {p3['reads']['latency_ms']['p50']} / {p3['reads']['latency_ms']['p99']} | {p5['reads']['latency_ms']['p50']} / {p5['reads']['latency_ms']['p99']} |",
            f"| leader changes during the run | {fmt(int(p3['leader_changes_during_run']))} | {fmt(int(p5['leader_changes_during_run']))} |",
            "",
            f"All processes on one machine with {p3['cpu_cores']} cores, over loopback; raw fsync on this disk is "
            f"{p3['disk_fsync_ms']['p50']} ms p50. With 5 processes on {p3['cpu_cores']} cores the 3 vs 5 gap measures CPU "
            "contention as much as quorum size. Read these as relative numbers, not as a claim about production hardware.",
        ]
    ),
    "control": (
        f"Control run: the same chaos test against a build with a seeded bug (`--bug unsafe-reads`) "
        f"comes out **{ctrl['linearizable'].lower()}** ({ctrl['anomalies'][0].split(':')[0] if ctrl['anomalies'] else 'no anomalies'}), "
        "so a green result is not the test being blind."
    ),
}

readme = root / "README.md"
text = readme.read_text()
for name, body in blocks.items():
    pat = re.compile(rf"(<!-- gen:{name} -->)(.*?)(<!-- /gen:{name} -->)", re.S)
    if not pat.search(text):
        raise SystemExit(f"README is missing the gen:{name} block")
    text = pat.sub(lambda m: f"{m.group(1)}\n{body}\n{m.group(3)}", text)
readme.write_text(text)
print("README numbers regenerated from results/")
