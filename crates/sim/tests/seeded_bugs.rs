//! The harness tests itself: each seeded bug must be caught. Bugs that random
//! fault injection reliably finds are checked here; the rest have named
//! scenarios in tests/scenarios.rs (Figure 8, double vote, partial partition).

use sim::{run, AllBugs, SimConfig};

fn detected_within(bug: &str, nodes: usize, seeds: u64) -> Option<u64> {
    (0..seeds).find(|&seed| {
        let mut c = SimConfig::new(seed, nodes);
        c.bugs = AllBugs::by_name(bug).unwrap();
        !run(c).ok()
    })
}

#[test]
fn reads_without_readindex_are_caught() {
    assert!(detected_within("unsafe-reads", 3, 300).is_some());
}

#[test]
fn sessions_missing_from_snapshots_are_caught() {
    assert!(detected_within("sessions-not-in-snapshot", 3, 300).is_some());
}

#[test]
fn lying_fsync_is_caught() {
    assert!(detected_within("lying-fsync", 3, 300).is_some());
    assert!(detected_within("lying-fsync", 5, 300).is_some());
}

#[test]
fn healthy_build_is_not_flagged() {
    assert_eq!(detected_within("none", 3, 100), None);
}
