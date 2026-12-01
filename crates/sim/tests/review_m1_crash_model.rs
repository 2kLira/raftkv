//! Review M1: the random nemesis' "crash that loses unsynced bytes" never loses
//! a byte in the healthy build. Crashes only happen between simulator events,
//! and every host step ends with fsync, so `SimFs::crash` always finds
//! durable == data. The torn-tail recovery path in wal.rs is therefore never
//! exercised by the simulator (only by a unit test), and any host bug that sends
//! a message *before* its fsync (the contract in raft.rs line 4-6) would pass
//! every sweep: at the crash points the simulator can reach, the data is always
//! already durable.

use sim::{run, SimConfig};

#[test]
fn crashes_in_the_simulator_actually_lose_unsynced_bytes() {
    let (mut crashes, mut lost, mut torn) = (0u64, 0u64, 0u64);
    for seed in 0..40 {
        for nodes in [3usize, 5] {
            let r = run(SimConfig::new(seed, nodes));
            assert!(r.ok(), "{}", r.summary());
            crashes += r.stats.faults.get("crash").copied().unwrap_or(0);
            lost += r.stats.bytes_lost_in_crashes;
            torn += r.stats.torn_tails_repaired;
        }
    }
    eprintln!("crash faults injected={crashes} bytes_lost_in_crashes={lost} torn_tails_repaired={torn}");
    assert!(crashes > 50, "not enough crashes to judge: {crashes}");
    assert!(
        lost > 0 && torn > 0,
        "{crashes} crashes injected but bytes_lost_in_crashes={lost} and torn_tails_repaired={torn}: \
         every crash was equivalent to a clean shutdown"
    );
}
