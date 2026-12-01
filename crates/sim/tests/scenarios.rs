//! Named regression scenarios. Each one runs twice: with the protection in
//! place (must pass) and with it removed via a seeded-bug flag (must fail).
//! A scenario that cannot tell the two apart is a blind test.

use host::HostBugs;
use raft::{Bugs, Message, MsgKind};
use sim::manual::Cluster;
use sim::{run, Action, AllBugs, Faults, SimConfig};

fn has_entry(m: &Message, idx: u64) -> bool {
    matches!(&m.kind, MsgKind::Append { entries, .. } if entries.iter().any(|e| e.index == idx))
}

/// Figure 8 of the Raft paper, step by step, with real persistence.
/// Returns safety violations observed.
fn figure8(commit_old_term: bool) -> Vec<String> {
    let bugs = Bugs { commit_old_term, ..Bugs::default() };
    let mut c = Cluster::new(5, bugs, HostBugs::default(), 1);

    // (a) S1 leads term t1; its no-op (index 1) commits everywhere.
    c.elect(1, &[2, 3, 4, 5]);
    c.deliver_all(|_| true);
    // S1 appends A at index 2 and it reaches only S2. Then S1 goes silent.
    c.propose(1, 77, 1, 100);
    c.deliver(|m| m.from == 1 && m.to == 2);
    c.net.clear();

    eprintln!("after a:\n{}", c.dump());
    // (b) S5 wins a later term with S3 and S4; its no-op (index 2) stays local.
    c.expire_leases(&[2, 3, 4, 5]);
    c.elect(5, &[3, 4]);
    c.net.clear();

    eprintln!("after b:\n{}", c.dump());
    // (c) S1 comes back, wins an even later term with S2, S3, S4, and
    // replicates its old index-2 entry to S3. Its own no-op (index 3) must
    // not reach S3, or S5 could no longer win.
    c.expire_leases(&[1, 2, 3, 4]);
    c.elect(1, &[2, 3, 4]);
    // S3 may see the first message carrying index 3 (it rejects it: it lacks
    // index 2), which makes S1 back up and send index 2 alone.
    let seen_idx3 = std::cell::Cell::new(false);
    let to_s2_s3 = |m: &Message| {
        if m.from == 1 && m.to == 3 && has_entry(m, 3) {
            return !seen_idx3.replace(true);
        }
        (m.from == 1 && m.to == 2) || (m.from == 1 && m.to == 3) || (m.to == 1 && (m.from == 2 || m.from == 3))
    };
    c.deliver_all(&to_s2_s3);
    c.net.clear();
    // Index 2 (old term) is now on S1, S2, S3: a majority. §5.4.2 says that
    // is NOT enough to commit it. The buggy leader commits and applies it.

    eprintln!("after c:\n{}", c.dump());
    // (d) S1 goes silent again; S5 wins with S3 and S4 and overwrites index 2.
    c.expire_leases(&[2, 3, 4, 5]);
    c.elect(5, &[3, 4]);
    c.deliver_all(|m| [3, 4, 5].contains(&m.from) && [3, 4, 5].contains(&m.to));
    eprintln!("after d:\n{}", c.dump());
    c.violations.clone()
}

#[test]
fn figure8_correct_rule_is_safe() {
    let v = figure8(false);
    assert!(v.is_empty(), "{v:?}");
}

#[test]
fn figure8_counting_old_term_replicas_loses_a_committed_entry() {
    let v = std::panic::catch_unwind(|| figure8(true));
    match v {
        Ok(v) => assert!(v.iter().any(|x| x.contains("state machine safety")), "bug not detected: {v:?}"),
        Err(_) => {} // a core invariant assertion fired: also a detection
    }
}

/// Two candidates in the same term; the shared voter crashes between votes.
fn double_vote(no_persist_vote: bool) -> Vec<String> {
    let hb = HostBugs { no_persist_vote, ..HostBugs::default() };
    let mut c = Cluster::new(3, Bugs::default(), hb, 64);
    let pre = |m: &Message| matches!(m.kind, MsgKind::PreVote { .. });
    // S3 wins its prevote round via S2 and becomes candidate for term 1.
    c.tick_until_sends(3, pre);
    c.drop_where(|m| m.from == 3 && m.to == 1);
    c.deliver_all(|m| (m.from == 3 && m.to == 2 && matches!(m.kind, MsgKind::PreVote { .. })) || (m.from == 2 && m.to == 3));
    let s3_votes: Vec<Message> = c.net.iter().filter(|m| m.from == 3 && matches!(m.kind, MsgKind::Vote { .. })).cloned().collect();
    assert!(!s3_votes.is_empty(), "S3 should be a candidate now");
    c.net.clear();
    // S1 does the same and gets S2's real vote for term 1.
    c.tick_until_sends(1, pre);
    c.drop_where(|m| m.from == 1 && m.to == 3);
    let election = |m: &Message| {
        matches!(m.kind, MsgKind::PreVote { .. } | MsgKind::PreVoteResp { .. } | MsgKind::Vote { .. } | MsgKind::VoteResp { .. })
    };
    c.deliver_all(|m| election(m) && ((m.from == 1 && m.to == 2) || (m.from == 2 && m.to == 1)));
    assert_eq!(c.node(1).raft.role(), raft::Role::Leader);
    // S2 loses power and comes back. Its vote must still be on disk.
    eprintln!("before crash:\n{}", c.dump());
    c.crash_restart(2, 1);
    eprintln!("after crash:\n{}", c.dump());
    c.net.clear();
    // S3's old vote request finally arrives at S2.
    c.net.extend(s3_votes);
    c.deliver_all(|m| (m.from == 3 && m.to == 2) || (m.from == 2 && m.to == 3));
    eprintln!("end:\n{}", c.dump());
    c.violations.clone()
}

#[test]
fn vote_survives_crash() {
    let v = double_vote(false);
    assert!(v.is_empty(), "{v:?}");
}

#[test]
fn forgetting_the_vote_elects_two_leaders() {
    let v = double_vote(true);
    assert!(v.iter().any(|x| x.contains("election safety")), "bug not detected: {v:?}");
}

/// The 2020 Cloudflare/etcd shape: one link between the leader and one
/// follower breaks, everything else is fine. Counts elections during the cut.
fn partial_partition(no_prevote: bool, seed: u64) -> (u64, u64) {
    let mut cfg = SimConfig::new(seed, 3);
    cfg.faults = Faults::none();
    cfg.bugs = AllBugs { raft: Bugs { no_prevote, ..Bugs::default() }, ..AllBugs::default() };
    cfg.chaos_ms = 8_000;
    cfg.script = Some(vec![(2_000, Action::CutLeaderLink(2))]);
    let r = run(cfg);
    assert!(r.violations.is_empty() && r.check.as_ref().unwrap().is_valid(), "{}", r.summary());
    let elections = r.roles.iter().filter(|(t, _, role, _)| *t > 2_000 && *t < 8_000 && *role == raft::Role::Leader).count() as u64;
    let writes = r
        .history
        .iter()
        .filter(|o| o.ret.map_or(false, |t| t > 2_000 && t < 8_000) && matches!(o.kind, checker::OpKind::Append(_)))
        .count() as u64;
    (elections, writes)
}

#[test]
fn prevote_and_checkquorum_keep_the_leader_through_a_broken_link() {
    for seed in 0..10 {
        let (elections, writes) = partial_partition(false, seed);
        assert_eq!(elections, 0, "seed {seed}: leader churned during a one-link cut");
        assert!(writes > 200, "seed {seed}: only {writes} writes during the cut");
    }
}

#[test]
fn without_prevote_a_broken_link_causes_leader_churn() {
    let mut churn = 0;
    for seed in 0..10 {
        let (elections, _) = partial_partition(true, seed);
        churn += elections;
    }
    assert!(churn >= 20, "expected repeated disruptive elections, saw {churn}");
}
