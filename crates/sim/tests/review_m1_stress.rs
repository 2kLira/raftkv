//! Review M1: random sweeps with harsher knobs than the defaults
//! (tiny snapshot interval, long reordering delays, more clients).
//! Ignored by default; run with
//!   REVIEW_SEEDS=0..400 cargo test --release -p sim --test review_m1_stress -- --ignored --nocapture

use sim::{run, SimConfig};

fn range() -> std::ops::Range<u64> {
    let s = std::env::var("REVIEW_SEEDS").unwrap_or("0..100".into());
    let (a, b) = s.split_once("..").unwrap();
    a.parse().unwrap()..b.parse().unwrap()
}

fn sweep(name: &str, f: impl Fn(&mut SimConfig)) {
    let mut fails = vec![];
    let mut unknown = 0;
    for seed in range() {
        for nodes in [3usize, 5] {
            let mut c = SimConfig::new(seed, nodes);
            f(&mut c);
            let r = run(c);
            if r.check.as_ref().map_or(false, |c| c.validity == checker::Validity::Unknown) {
                unknown += 1;
            }
            if !r.ok() {
                eprintln!("[{name}] {}", r.summary());
                fails.push((seed, nodes));
            }
        }
    }
    eprintln!("[{name}] failures: {fails:?} unknown={unknown}");
    assert!(fails.is_empty(), "[{name}] failing (seed,nodes): {fails:?}");
}

#[test]
#[ignore]
fn small_snapshots_long_delays() {
    sweep("snap3-delay60", |c| {
        c.snapshot_every = 3;
        c.max_delay_ms = 60;
        c.clients = 6;
    });
}

#[test]
#[ignore]
fn small_snapshots_fast_elections() {
    sweep("snap2-elect4", |c| {
        c.snapshot_every = 2;
        c.election_ticks = 4;
        c.heartbeat_ticks = 1;
        c.max_delay_ms = 40;
        c.keys = 1;
    });
}

#[test]
#[ignore]
fn long_chaos() {
    sweep("chaos20s", |c| {
        c.chaos_ms = 20_000;
        c.snapshot_every = 7;
        c.max_delay_ms = 30;
    });
}
