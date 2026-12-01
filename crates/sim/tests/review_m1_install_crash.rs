//! Review M1: power loss inside `Storage::install`, between the snap rename
//! (made durable by sync_dir) and the WAL rename, on a follower that is
//! installing a leader snapshot over a *conflicting* log.
//!
//! `handle_snapshot` cleared the conflicting entries in memory, but on disk the
//! old WAL is still in place. On restart `Storage::open` keeps every old WAL
//! entry with index > snapshot index, so the stale, never-committed suffix that
//! followed the *wrong* entry at the snapshot index is resurrected behind the
//! new snapshot. Result: two logs agree on (index, term) at 4 but differ at 3
//! (Figure 3, Log Matching), and the node's lastLogTerm is lower than its
//! snapshot's term.
//!
//! The simulator can never produce this state: crashes only happen between
//! events, never between two syscalls of `install`, and the unit test
//! `install_survives_crash_at_any_point` only checks "before" and "after".
//! The crash state is built here with exactly the syscalls install() performs
//! up to its first sync_dir.

use host::HostBugs;
use raft::{Bugs, Message, MsgKind};
use sim::manual::Cluster;
use storage::Fs;

#[test]
fn crash_between_snap_rename_and_wal_rename_resurrects_conflicting_suffix() {
    let mut c = Cluster::new(5, Bugs::default(), HostBugs::default(), 64);
    // term 1: n1 leads, its no-op (1:1) commits everywhere.
    c.elect(1, &[2, 3, 4, 5]);
    c.deliver_all(|_| true);
    // n1 appends 2:1, 3:1, 4:1 and reaches only n2. Never committed.
    for s in 1..=3 {
        c.propose(1, 77, s, 100 + s);
    }
    c.deliver_all(|m| (m.from == 1 && m.to == 2) || (m.from == 2 && m.to == 1));
    c.net.clear();
    // term 2: n3 leads with n4, n5; commits 2:2 (no-op) and 3:2.
    c.expire_leases(&[3, 4, 5]);
    c.elect(3, &[4, 5]);
    let grp = |m: &Message| [3, 4, 5].contains(&m.from) && [3, 4, 5].contains(&m.to);
    c.deliver_all(grp);
    c.propose(3, 88, 1, 200);
    c.deliver_all(grp);
    assert_eq!(c.node(3).raft.commit(), 3);
    // n3 compacts through index 3 (what take_snapshot does every N entries).
    let data = c.node(3).kv.snapshot();
    c.nodes[2].as_mut().unwrap().raft.compact(3, data);
    eprintln!("before n3 talks to n2:\n{}", c.dump());

    // n3 contacts n2; n2 rejects (conflict at 3), n3 falls back to a snapshot.
    c.tick_until_sends(3, |m| m.to == 2);
    c.net.retain(|m| m.to == 2 || m.from == 2);
    let is_snap_to_2 = |m: &Message| m.to == 2 && matches!(m.kind, MsgKind::Snapshot { .. });
    for _ in 0..20 {
        if c.net.iter().any(is_snap_to_2) {
            break;
        }
        c.deliver(|m| (m.from == 3 && m.to == 2 && !matches!(m.kind, MsgKind::Snapshot { .. })) || (m.from == 2 && m.to == 3));
        if !c.net.iter().any(|m| m.from == 3 && m.to == 2) && !c.net.iter().any(is_snap_to_2) {
            c.tick_until_sends(3, |m| m.to == 2);
            c.net.retain(|m| m.to == 2 || m.from == 2);
        }
    }
    assert!(c.net.iter().any(is_snap_to_2), "n3 never fell back to a snapshot for n2");

    // n2 installs it. Keep its disk as it was just before.
    let before = c.node(2).storage.fs.clone();
    c.deliver(is_snap_to_2);
    eprintln!("after n2 installs the snapshot:\n{}", c.dump());
    let snap_bytes = c.nodes[1].as_mut().unwrap().storage.fs.read("snap").unwrap().unwrap();

    // Power loss after install() did write(snap.tmp), sync, rename(snap.tmp->snap),
    // sync_dir, and before rename(wal.tmp->wal) became durable.
    let mut mid = before;
    mid.write("snap.tmp", &snap_bytes).unwrap();
    mid.sync("snap.tmp").unwrap();
    mid.rename("snap.tmp", "snap").unwrap();
    mid.sync_dir().unwrap();
    c.nodes[1].as_mut().unwrap().storage.fs = mid;
    c.crash_restart(2, 1);
    eprintln!("after n2 power loss mid-install and restart:\n{}", c.dump());

    let r1 = &c.node(1).raft;
    let r2 = &c.node(2).raft;
    let snap2 = r2.snapshot().meta.clone();
    eprintln!(
        "n2: snapshot=({}, term {}) last=({}, term {}); n1: term_at(3)={:?} term_at(4)={:?}; n2: term_at(3)={:?} term_at(4)={:?}",
        snap2.index,
        snap2.term,
        r2.last_index(),
        r2.last_term(),
        r1.term_at(3),
        r1.term_at(4),
        r2.term_at(3),
        r2.term_at(4)
    );
    assert!(r2.last_term() >= snap2.term, "n2 lastLogTerm {} < its snapshot term {}", r2.last_term(), snap2.term);
    let hi = r1.last_index().min(r2.last_index());
    for idx in (1..=hi).rev() {
        if let (Some(a), Some(b)) = (r1.term_at(idx), r2.term_at(idx)) {
            if a == b {
                for j in 1..idx {
                    if let (Some(x), Some(y)) = (r1.term_at(j), r2.term_at(j)) {
                        assert_eq!(x, y, "Log Matching: n1 and n2 both hold ({idx}, term {a}) but differ at index {j}");
                    }
                }
                break;
            }
        }
    }
}
