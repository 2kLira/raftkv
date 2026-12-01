//! Runs one scripted simulation (5 nodes, the leader gets partitioned away,
//! then the partition heals) and prints the role timeline as JSON.
//! scripts/render_election.py turns that into docs/election.svg.

use sim::{run, Action, Faults, SimConfig};

fn main() {
    let seed: u64 = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(7);
    let mut c = SimConfig::new(seed, 5);
    c.faults = Faults::none();
    c.record_trace = true;
    c.chaos_ms = 4_000;
    c.script = Some(vec![(1_200, Action::IsolateLeader), (2_800, Action::Heal)]);
    let r = run(c);
    assert!(r.ok(), "{}", r.summary());
    let roles: Vec<String> = r
        .roles
        .iter()
        .map(|(t, n, role, term)| format!("{{\"t\": {t}, \"node\": {}, \"role\": \"{}\", \"term\": {term}}}", n + 1, role.as_str()))
        .collect();
    let nem: Vec<String> = r.nemesis_log.iter().map(|(t, a)| format!("{{\"t\": {t}, \"action\": \"{}\"}}", a.name())).collect();
    let acks: Vec<String> = r
        .history
        .iter()
        .filter(|o| matches!(o.kind, checker::OpKind::Append(_)))
        .filter_map(|o| o.ret)
        .map(|t| t.to_string())
        .collect();
    let isolated = r.trace.iter().find(|l| l.contains("isolate leader")).cloned().unwrap_or_default();
    println!(
        "{{\"seed\": {seed}, \"nodes\": 5, \"verdict\": \"{}\", \"isolated\": \"{}\", \"roles\": [{}], \"nemesis\": [{}], \"write_acks\": [{}]}}",
        if r.ok() { "linearizable" } else { "FAIL" },
        isolated.trim(),
        roles.join(", "),
        nem.join(", "),
        acks.join(", ")
    );
}
