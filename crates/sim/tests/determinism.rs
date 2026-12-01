//! Same seed, same run, byte for byte. If this ever fails, a seed printed
//! by CI can no longer be trusted to reproduce a bug, which is worse than
//! having no simulator at all.

use sim::{run, AllBugs, SimConfig};

#[test]
fn every_seed_replays_identically() {
    for nodes in [3, 5] {
        for seed in 0..25 {
            let mut c = SimConfig::new(seed, nodes);
            c.record_trace = true;
            let a = run(c.clone());
            let b = run(c);
            assert_eq!(a.trace_hash, b.trace_hash, "seed {seed} nodes {nodes} diverged");
            assert_eq!(a.trace, b.trace);
            assert_eq!(a.history, b.history);
        }
    }
}

#[test]
fn failing_seeds_replay_identically_too() {
    let mut c = SimConfig::new(19, 3);
    c.bugs = AllBugs::by_name("unsafe-reads").unwrap();
    let a = run(c.clone());
    let b = run(c);
    assert_eq!(a.trace_hash, b.trace_hash);
    assert_eq!(a.summary(), b.summary());
}

#[test]
fn different_seeds_differ() {
    let a = run(SimConfig::new(1, 3));
    let b = run(SimConfig::new(2, 3));
    assert_ne!(a.trace_hash, b.trace_hash);
}
