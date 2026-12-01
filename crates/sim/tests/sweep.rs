//! A few hundred random fault schedules per cluster size, in every `cargo test`.
//! `scripts/torture.sh` runs the long version.

use sim::{run, SimConfig};

fn sweep(nodes: usize, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let r = run(SimConfig::new(seed, nodes));
        assert!(r.ok(), "{}\nreproduce: cargo run --release -p sim -- repro --seed {seed} --nodes {nodes}", r.summary());
        assert!(r.stats.writes_acked > 50, "seed {seed}: suspiciously few acknowledged writes");
    }
}

#[test]
fn three_nodes_200_seeds() {
    sweep(3, 1000..1200);
}

#[test]
fn five_nodes_200_seeds() {
    sweep(5, 2000..2200);
}
