//! Review M1: false positive in the simulator's Leader Completeness check.
//!
//! `Sim::check_leader_completeness` (sim/src/lib.rs:731) compares a brand-new
//! leader of term L against *every* entry any node has applied, including
//! entries committed in terms > L. Figure 3 only promises completeness for
//! leaders of *later* terms. A candidate of term L that collects late votes
//! after term L+1 already committed something is a perfectly legal Raft
//! history (it will be deposed on first contact), but the harness reports it
//! as a safety violation and aborts the run, so the rest of that history
//! (and the linearizability check) is never examined.
//!
//! Default knobs only need a longer chaos window to hit it.

use sim::{run, SimConfig};

fn cfg(seed: u64, nodes: usize) -> SimConfig {
    let mut c = SimConfig::new(seed, nodes);
    c.chaos_ms = 20_000;
    c.snapshot_every = 7;
    c.max_delay_ms = 30;
    c.record_trace = true;
    c
}

#[test]
fn default_config_seed_22962_is_a_false_alarm() {
    // `sim sweep --seeds 3000 --start 20000 --nodes 5` reports this seed as FAIL.
    check(run(SimConfig { record_trace: true, ..SimConfig::new(22962, 5) }));
}

#[test]
fn leader_of_older_term_is_not_a_completeness_violation() {
    check(run(cfg(713, 5)));
}

fn check(r: sim::SimResult) {
    // Show who led which term around the reported violation.
    for (t, n, role, term) in r.roles.iter().filter(|(_, _, role, _)| *role == raft::Role::Leader) {
        eprintln!("t={t} n{} {:?} term {term}", n + 1, role);
    }
    for l in r.trace.iter().filter(|l| l.contains("became_leader") || l.contains("election_started") || l.contains("nemesis")) {
        eprintln!("{l}");
    }
    eprintln!("{}", r.summary());
    for v in &r.violations {
        // "new leader nX (term L) lacks committed entry I (term T)" with T > L
        if let (Some(a), Some(b)) = (v.find("(term "), v.rfind("(term ")) {
            let parse = |s: &str| s[6..].split(')').next().unwrap().parse::<u64>().unwrap();
            let (l, t) = (parse(&v[a..]), parse(&v[b..]));
            assert!(
                t <= l,
                "harness flagged a leader of term {l} for lacking an entry of term {t} > {l}; \
                 Leader Completeness says nothing about leaders of earlier terms: {v}"
            );
        }
    }
    assert!(r.ok(), "{}", r.summary());
}
