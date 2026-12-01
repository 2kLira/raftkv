//! The Raft state machine. No clock, no network, no disk, no threads.
//!
//! Inputs: `tick()`, `step(msg)`, `propose(data)`, `read_index(ctx)`, `compact(..)`.
//! Output: a `Ready` batch. The host MUST persist `hard_state`, `log_ops` and
//! `snapshot` (with fsync) before sending `messages` or applying `committed`.
//! That ordering is the whole contract of Figure 2's "stable storage".

use std::collections::BTreeMap;

use crate::rng::Rng;
use crate::types::*;

/// Deliberately seeded bugs. The harness must catch every one of them; if a
/// flag ever stops being detected, the test suite has gone blind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bugs {
    /// Commit entries from earlier terms by counting replicas (Figure 8).
    pub commit_old_term: bool,
    /// Serve reads at the current commit index without a ReadIndex round.
    pub unsafe_reads: bool,
    /// Turn off PreVote, CheckQuorum and the leader-lease vote check
    /// (the configuration behind the 2020 Cloudflare/etcd outage).
    pub no_prevote: bool,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub id: NodeId,
    pub voters: Vec<NodeId>,
    /// Minimum election timeout in ticks. Actual timeout is random in [min, 2*min).
    pub election_ticks: u64,
    pub heartbeat_ticks: u64,
    pub max_batch: usize,
    pub bugs: Bugs,
}

impl Config {
    pub fn new(id: NodeId, voters: Vec<NodeId>) -> Self {
        Config { id, voters, election_ticks: 10, heartbeat_ticks: 2, max_batch: 64, bugs: Bugs::default() }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::PreCandidate => "precandidate",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogOp {
    /// Remove every entry with index >= the given one.
    Truncate(u64),
    Append(Vec<Entry>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub term: u64,
    pub what: &'static str,
    pub detail: String,
}

#[derive(Default, Debug)]
pub struct Ready {
    pub hard_state: Option<HardState>,
    pub log_ops: Vec<LogOp>,
    /// A snapshot installed from the leader. The host must persist it together
    /// with `Raft::entries()` (the log that survives it) and restore its state
    /// machine from it before applying `committed`.
    pub snapshot: Option<Snapshot>,
    pub committed: Vec<Entry>,
    pub messages: Vec<Message>,
    /// (ctx, read_index): safe to serve once the state machine applied read_index.
    pub reads: Vec<(u64, u64)>,
    pub failed_reads: Vec<u64>,
    pub events: Vec<Event>,
}

#[derive(Clone, Debug)]
struct Progress {
    next: u64,
    matched: u64,
    inflight: bool,
    /// Ticks since a snapshot was last sent to this peer.
    snap_age: u64,
    acked_seq: u64,
    recent_active: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub id: NodeId,
    pub role: Role,
    pub term: u64,
    pub vote: Option<NodeId>,
    pub leader: Option<NodeId>,
    pub commit: u64,
    pub applied: u64,
    pub last_index: u64,
    pub snapshot_index: u64,
}

pub struct Raft {
    cfg: Config,
    id: NodeId,
    voters: Vec<NodeId>,
    term: u64,
    vote: Option<NodeId>,
    role: Role,
    leader: Option<NodeId>,

    snap: Snapshot,
    entries: Vec<Entry>,
    commit: u64,
    applied: u64,

    election_elapsed: u64,
    randomized_timeout: u64,
    heartbeat_elapsed: u64,
    ticks_since_leader: u64,

    votes: BTreeMap<NodeId, bool>,
    progress: BTreeMap<NodeId, Progress>,
    hb_seq: u64,
    pending_reads: Vec<(u64, u64, u64)>,

    rng: Rng,

    persisted_hs: HardState,
    out: Ready,
}

impl Raft {
    pub fn new(cfg: Config, seed: u64) -> Self {
        let snap = Snapshot { meta: SnapshotMeta { index: 0, term: 0, voters: cfg.voters.clone() }, data: vec![] };
        Self::restore(cfg, seed, HardState::default(), Some(snap), vec![])
    }

    /// Rebuild from what survived on disk.
    pub fn restore(cfg: Config, seed: u64, hs: HardState, snapshot: Option<Snapshot>, entries: Vec<Entry>) -> Self {
        let snap = snapshot.unwrap_or_else(|| Snapshot {
            meta: SnapshotMeta { index: 0, term: 0, voters: cfg.voters.clone() },
            data: vec![],
        });
        let voters = if snap.meta.voters.is_empty() { cfg.voters.clone() } else { snap.meta.voters.clone() };
        let entries: Vec<Entry> = entries.into_iter().filter(|e| e.index > snap.meta.index).collect();
        for (i, e) in entries.iter().enumerate() {
            assert_eq!(e.index, snap.meta.index + 1 + i as u64, "restored log is not contiguous");
        }
        // Invariant currentTerm >= lastLogTerm, even if a torn write lost the hard state.
        let last_term = entries.last().map(|e| e.term).unwrap_or(snap.meta.term).max(snap.meta.term);
        let on_disk = hs;
        let hs = if last_term > hs.term { HardState { term: last_term, vote: None } } else { hs };
        let mut r = Raft {
            id: cfg.id,
            voters,
            term: hs.term,
            vote: hs.vote,
            role: Role::Follower,
            leader: None,
            commit: snap.meta.index,
            applied: snap.meta.index,
            snap,
            entries,
            election_elapsed: 0,
            randomized_timeout: 0,
            heartbeat_elapsed: 0,
            ticks_since_leader: u64::MAX / 2,
            votes: BTreeMap::new(),
            progress: BTreeMap::new(),
            hb_seq: 0,
            pending_reads: vec![],
            rng: Rng::stream(seed, "election", cfg.id),
            persisted_hs: on_disk,
            out: Ready::default(),
            cfg,
        };
        r.reset_timeout();
        r
    }

    // ---------- accessors ----------

    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> u64 {
        self.term
    }
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
    pub fn commit(&self) -> u64 {
        self.commit
    }
    pub fn voters(&self) -> &[NodeId] {
        &self.voters
    }
    pub fn snapshot(&self) -> &Snapshot {
        &self.snap
    }
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
    pub fn last_index(&self) -> u64 {
        self.snap.meta.index + self.entries.len() as u64
    }
    pub fn last_term(&self) -> u64 {
        self.entries.last().map(|e| e.term).unwrap_or(self.snap.meta.term)
    }
    pub fn hard_state(&self) -> HardState {
        HardState { term: self.term, vote: self.vote }
    }
    pub fn status(&self) -> Status {
        Status {
            id: self.id,
            role: self.role,
            term: self.term,
            vote: self.vote,
            leader: self.leader,
            commit: self.commit,
            applied: self.applied,
            last_index: self.last_index(),
            snapshot_index: self.snap.meta.index,
        }
    }

    /// Term of the entry at `i`, if we still know it.
    pub fn term_at(&self, i: u64) -> Option<u64> {
        if i == self.snap.meta.index {
            return Some(self.snap.meta.term);
        }
        if i < self.snap.meta.index || i > self.last_index() {
            return None;
        }
        Some(self.entries[(i - self.snap.meta.index - 1) as usize].term)
    }

    pub fn entry(&self, i: u64) -> Option<&Entry> {
        if i <= self.snap.meta.index || i > self.last_index() {
            return None;
        }
        Some(&self.entries[(i - self.snap.meta.index - 1) as usize])
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn peers(&self) -> Vec<NodeId> {
        self.voters.iter().copied().filter(|&v| v != self.id).collect()
    }

    fn is_voter(&self) -> bool {
        self.voters.contains(&self.id)
    }

    fn event(&mut self, what: &'static str, detail: String) {
        self.out.events.push(Event { term: self.term, what, detail });
    }

    fn reset_timeout(&mut self) {
        let min = self.cfg.election_ticks;
        self.randomized_timeout = self.rng.range(min, 2 * min);
    }

    fn send(&mut self, to: NodeId, term: u64, kind: MsgKind) {
        self.out.messages.push(Message { from: self.id, to, term, kind });
    }

    /// Thesis §4.2.3 / §9.6: a server that heard from a live leader recently
    /// ignores attempts to start an election.
    fn in_lease(&self) -> bool {
        if self.cfg.bugs.no_prevote {
            return false;
        }
        self.role == Role::Leader || (self.leader.is_some() && self.ticks_since_leader < self.cfg.election_ticks)
    }

    // ---------- role transitions ----------

    fn fail_pending_reads(&mut self) {
        for (ctx, _, _) in self.pending_reads.drain(..) {
            self.out.failed_reads.push(ctx);
        }
    }

    fn become_follower(&mut self, term: u64, leader: Option<NodeId>, reason: &str) {
        let was = self.role;
        if term > self.term {
            self.term = term;
            self.vote = None;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.election_elapsed = 0;
        self.votes.clear();
        self.reset_timeout();
        self.fail_pending_reads();
        if was != Role::Follower {
            self.event("became_follower", format!("from={} reason={}", was.as_str(), reason));
        }
    }

    fn start_prevote(&mut self) {
        self.role = Role::PreCandidate;
        self.leader = None;
        self.election_elapsed = 0;
        self.reset_timeout();
        self.votes.clear();
        self.votes.insert(self.id, true);
        self.event("prevote_started", format!("last_index={} last_term={}", self.last_index(), self.last_term()));
        if self.quorum() == 1 {
            self.start_election();
            return;
        }
        let (li, lt, t) = (self.last_index(), self.last_term(), self.term + 1);
        for p in self.peers() {
            self.send(p, t, MsgKind::PreVote { last_index: li, last_term: lt });
        }
    }

    fn start_election(&mut self) {
        self.term += 1;
        self.vote = Some(self.id);
        self.role = Role::Candidate;
        self.leader = None;
        self.election_elapsed = 0;
        self.reset_timeout();
        self.votes.clear();
        self.votes.insert(self.id, true);
        self.event("election_started", String::new());
        if self.quorum() == 1 {
            self.become_leader();
            return;
        }
        let (li, lt, t) = (self.last_index(), self.last_term(), self.term);
        for p in self.peers() {
            self.send(p, t, MsgKind::Vote { last_index: li, last_term: lt });
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        let next = self.last_index() + 1;
        self.progress = self
            .peers()
            .into_iter()
            .map(|p| (p, Progress { next, matched: 0, inflight: false, snap_age: u64::MAX / 2, acked_seq: 0, recent_active: true }))
            .collect();
        self.event("became_leader", format!("last_index={}", self.last_index()));
        // §8: commit a no-op of our own term before serving reads.
        self.append_local(EntryData::Noop);
        self.hb_seq += 1;
        self.broadcast_append();
        self.maybe_commit();
    }

    fn append_local(&mut self, data: EntryData) -> u64 {
        let e = Entry { term: self.term, index: self.last_index() + 1, data };
        let idx = e.index;
        self.entries.push(e.clone());
        match self.out.log_ops.last_mut() {
            Some(LogOp::Append(v)) => v.push(e),
            _ => self.out.log_ops.push(LogOp::Append(vec![e])),
        }
        idx
    }

    // ---------- inputs ----------

    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => {
                for p in self.progress.values_mut() {
                    p.snap_age = p.snap_age.saturating_add(1);
                }
                self.heartbeat_elapsed += 1;
                self.election_elapsed += 1;
                if self.election_elapsed >= self.cfg.election_ticks && !self.cfg.bugs.no_prevote {
                    self.election_elapsed = 0;
                    // CheckQuorum: step down if a majority went silent.
                    let active = 1 + self.progress.values().filter(|p| p.recent_active).count();
                    for p in self.progress.values_mut() {
                        p.recent_active = false;
                    }
                    if active < self.quorum() {
                        let t = self.term;
                        self.become_follower(t, None, "check_quorum_failed");
                        return;
                    }
                }
                if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
                    self.heartbeat_elapsed = 0;
                    self.hb_seq += 1;
                    self.broadcast_append();
                }
            }
            _ => {
                self.election_elapsed += 1;
                self.ticks_since_leader = self.ticks_since_leader.saturating_add(1);
                if self.election_elapsed >= self.randomized_timeout && self.is_voter() {
                    if self.cfg.bugs.no_prevote {
                        self.leader = None;
                        self.start_election();
                    } else {
                        self.start_prevote();
                    }
                }
            }
        }
    }

    /// Returns the index the command will occupy if it commits, or None if not leader.
    pub fn propose(&mut self, data: Vec<u8>) -> Option<(u64, u64)> {
        if self.role != Role::Leader {
            return None;
        }
        let idx = self.append_local(EntryData::Command(data));
        for p in self.peers() {
            if !self.progress[&p].inflight {
                self.send_append(p);
            }
        }
        self.maybe_commit();
        Some((idx, self.term))
    }

    /// Thesis §6.4 ReadIndex. Result shows up in `Ready::reads` or `Ready::failed_reads`.
    pub fn read_index(&mut self, ctx: u64) {
        if self.role != Role::Leader {
            self.out.failed_reads.push(ctx);
            return;
        }
        if self.cfg.bugs.unsafe_reads {
            self.out.reads.push((ctx, self.commit));
            return;
        }
        if self.term_at(self.commit) != Some(self.term) {
            // No entry of our term committed yet: we don't know the real commit index.
            self.out.failed_reads.push(ctx);
            return;
        }
        self.hb_seq += 1;
        self.pending_reads.push((ctx, self.commit, self.hb_seq));
        if self.quorum() == 1 {
            self.check_reads();
        } else {
            self.broadcast_append();
        }
    }

    /// The host took a snapshot of its state machine at `index` (<= applied).
    pub fn compact(&mut self, index: u64, data: Vec<u8>) {
        assert!(index <= self.applied, "compacting past applied");
        if index <= self.snap.meta.index {
            return;
        }
        let term = self.term_at(index).expect("compact index in log");
        let n = (index - self.snap.meta.index) as usize;
        self.entries.drain(..n);
        self.snap = Snapshot { meta: SnapshotMeta { index, term, voters: self.voters.clone() }, data };
    }

    pub fn has_ready(&self) -> bool {
        let o = &self.out;
        self.hard_state() != self.persisted_hs
            || !o.log_ops.is_empty()
            || o.snapshot.is_some()
            || self.commit > self.applied
            || !o.messages.is_empty()
            || !o.reads.is_empty()
            || !o.failed_reads.is_empty()
            || !o.events.is_empty()
    }

    /// Drain everything the host must act on. Assumes the host applies
    /// `committed` before calling `ready()` again.
    pub fn ready(&mut self) -> Ready {
        let mut rd = std::mem::take(&mut self.out);
        let hs = self.hard_state();
        if hs != self.persisted_hs {
            rd.hard_state = Some(hs);
            self.persisted_hs = hs;
        }
        if self.commit > self.applied {
            let from = self.applied + 1;
            rd.committed = (from..=self.commit).map(|i| self.entry(i).expect("committed entry present").clone()).collect();
            self.applied = self.commit;
        }
        rd
    }

    pub fn step(&mut self, m: Message) {
        if m.to != self.id {
            return;
        }
        if m.term > self.term {
            match &m.kind {
                MsgKind::PreVote { .. } => {}
                MsgKind::PreVoteResp { granted: true } => {}
                MsgKind::Vote { .. } if self.in_lease() => {
                    // Disruptive server: ignore without bumping our term.
                    return;
                }
                MsgKind::Append { .. } | MsgKind::Snapshot { .. } => {
                    self.become_follower(m.term, Some(m.from), "higher_term_leader");
                }
                _ => {
                    self.become_follower(m.term, None, "higher_term_seen");
                }
            }
        } else if m.term < self.term {
            match m.kind {
                MsgKind::Append { .. } | MsgKind::Snapshot { .. } => {
                    // Tell the stale leader about the newer term so it steps down.
                    let t = self.term;
                    self.send(m.from, t, MsgKind::AppendResp { success: false, match_index: 0, hint: 0, seq: 0 });
                }
                MsgKind::PreVote { .. } => {
                    let t = self.term;
                    self.send(m.from, t, MsgKind::PreVoteResp { granted: false });
                }
                _ => {}
            }
            return;
        }

        let from = m.from;
        match m.kind {
            MsgKind::PreVote { last_index, last_term } => {
                let granted = m.term > self.term && self.log_ok(last_index, last_term) && !self.in_lease();
                let t = if granted { m.term } else { self.term };
                self.send(from, t, MsgKind::PreVoteResp { granted });
            }
            MsgKind::PreVoteResp { granted } => {
                if self.role == Role::PreCandidate && (!granted || m.term == self.term + 1) {
                    self.votes.insert(from, granted);
                    self.tally(true);
                }
            }
            MsgKind::Vote { last_index, last_term } => {
                let can = self.vote.is_none() || self.vote == Some(from);
                let granted = can && self.log_ok(last_index, last_term);
                if granted {
                    self.vote = Some(from);
                    self.election_elapsed = 0;
                }
                let t = self.term;
                self.send(from, t, MsgKind::VoteResp { granted });
            }
            MsgKind::VoteResp { granted } => {
                if self.role == Role::Candidate {
                    self.votes.insert(from, granted);
                    self.tally(false);
                }
            }
            MsgKind::Append { prev_index, prev_term, entries, commit, seq } => {
                assert!(self.role != Role::Leader, "election safety: two leaders in term {}", self.term);
                if self.role != Role::Follower {
                    let t = self.term;
                    self.become_follower(t, Some(from), "leader_discovered");
                }
                self.leader = Some(from);
                self.election_elapsed = 0;
                self.ticks_since_leader = 0;
                self.handle_append(from, prev_index, prev_term, entries, commit, seq);
            }
            MsgKind::Snapshot { snapshot, seq } => {
                assert!(self.role != Role::Leader, "election safety: two leaders in term {}", self.term);
                if self.role != Role::Follower {
                    let t = self.term;
                    self.become_follower(t, Some(from), "leader_discovered");
                }
                self.leader = Some(from);
                self.election_elapsed = 0;
                self.ticks_since_leader = 0;
                self.handle_snapshot(from, snapshot, seq);
            }
            MsgKind::AppendResp { success, match_index, hint, seq } => {
                if self.role == Role::Leader {
                    self.handle_append_resp(from, success, match_index, hint, seq);
                }
            }
            MsgKind::SnapshotResp { index, seq } => {
                if self.role == Role::Leader {
                    self.handle_append_resp(from, true, index, 0, seq);
                }
            }
        }
    }

    fn log_ok(&self, last_index: u64, last_term: u64) -> bool {
        last_term > self.last_term() || (last_term == self.last_term() && last_index >= self.last_index())
    }

    fn tally(&mut self, pre: bool) {
        let yes = self.votes.values().filter(|&&g| g).count();
        let no = self.votes.values().filter(|&&g| !g).count();
        if yes >= self.quorum() {
            if pre {
                self.start_election();
            } else {
                self.become_leader();
            }
        } else if no >= self.quorum() {
            let t = self.term;
            self.become_follower(t, None, if pre { "prevote_rejected" } else { "vote_rejected" });
        }
    }

    // ---------- replication ----------

    fn send_append(&mut self, to: NodeId) {
        let pr = self.progress.get(&to).expect("peer progress").clone();
        let seq = self.hb_seq;
        let term = self.term;
        if pr.next <= self.snap.meta.index {
            // Snapshots can be large: while one is in flight, resend it at
            // most once per election timeout instead of on every heartbeat.
            if pr.inflight && pr.snap_age < self.cfg.election_ticks {
                return;
            }
            let snapshot = self.snap.clone();
            let p = self.progress.get_mut(&to).unwrap();
            p.inflight = true;
            p.snap_age = 0;
            self.send(to, term, MsgKind::Snapshot { snapshot, seq });
            return;
        }
        let prev_index = pr.next - 1;
        let prev_term = self.term_at(prev_index).expect("prev entry known");
        let last = self.last_index().min(prev_index + self.cfg.max_batch as u64);
        let entries: Vec<Entry> = (pr.next..=last).map(|i| self.entry(i).unwrap().clone()).collect();
        self.progress.get_mut(&to).unwrap().inflight = !entries.is_empty();
        let commit = self.commit;
        self.send(to, term, MsgKind::Append { prev_index, prev_term, entries, commit, seq });
    }

    fn broadcast_append(&mut self) {
        for p in self.peers() {
            self.send_append(p);
        }
    }

    fn handle_append(&mut self, from: NodeId, prev_index: u64, prev_term: u64, entries: Vec<Entry>, commit: u64, seq: u64) {
        let term = self.term;
        for (i, e) in entries.iter().enumerate() {
            if e.index != prev_index + 1 + i as u64 {
                return; // malformed, drop
            }
        }
        if prev_index < self.commit {
            // Everything up to our commit index is already known-good.
            let c = self.commit;
            self.send(from, term, MsgKind::AppendResp { success: true, match_index: c, hint: 0, seq });
            return;
        }
        if prev_index > self.last_index() {
            let hint = self.last_index();
            self.send(from, term, MsgKind::AppendResp { success: false, match_index: 0, hint, seq });
            return;
        }
        let local = self.term_at(prev_index).expect("prev_index >= commit >= snapshot index");
        if local != prev_term {
            // Skip back over the whole conflicting term, but never below commit.
            let mut i = prev_index;
            while i > self.commit + 1 && self.term_at(i - 1) == Some(local) {
                i -= 1;
            }
            let hint = i - 1;
            self.send(from, term, MsgKind::AppendResp { success: false, match_index: 0, hint, seq });
            return;
        }
        let n = entries.len() as u64;
        let mut new: Vec<Entry> = vec![];
        for e in entries {
            if !new.is_empty() {
                new.push(e);
                continue;
            }
            match self.term_at(e.index) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    assert!(e.index > self.commit, "state machine safety: truncating committed entry {}", e.index);
                    let keep = (e.index - self.snap.meta.index - 1) as usize;
                    self.entries.truncate(keep);
                    self.out.log_ops.push(LogOp::Truncate(e.index));
                    new.push(e);
                }
                None => new.push(e),
            }
        }
        if !new.is_empty() {
            self.entries.extend(new.iter().cloned());
            self.out.log_ops.push(LogOp::Append(new));
        }
        let last_new = prev_index + n;
        let c = commit.min(last_new);
        if c > self.commit {
            self.commit = c;
        }
        self.send(from, term, MsgKind::AppendResp { success: true, match_index: last_new, hint: 0, seq });
    }

    fn handle_snapshot(&mut self, from: NodeId, snap: Snapshot, seq: u64) {
        let term = self.term;
        if snap.meta.index <= self.commit {
            let c = self.commit;
            self.send(from, term, MsgKind::SnapshotResp { index: c, seq });
            return;
        }
        if self.term_at(snap.meta.index) == Some(snap.meta.term) {
            let n = (snap.meta.index - self.snap.meta.index) as usize;
            self.entries.drain(..n);
        } else {
            self.entries.clear();
        }
        self.commit = snap.meta.index;
        self.applied = snap.meta.index;
        self.voters = snap.meta.voters.clone();
        self.event("snapshot_installed", format!("index={} term={}", snap.meta.index, snap.meta.term));
        // The host rewrites storage from scratch, so queued log ops are subsumed.
        self.out.log_ops.clear();
        self.out.snapshot = Some(snap.clone());
        self.snap = snap;
        let idx = self.snap.meta.index;
        self.send(from, term, MsgKind::SnapshotResp { index: idx, seq });
    }

    fn handle_append_resp(&mut self, from: NodeId, success: bool, match_index: u64, hint: u64, seq: u64) {
        let last = self.last_index();
        let Some(pr) = self.progress.get_mut(&from) else { return };
        pr.recent_active = true;
        pr.inflight = false;
        if seq > pr.acked_seq {
            pr.acked_seq = seq;
        }
        // Only send again when this response moved things forward. Otherwise
        // the next heartbeat retries; an unconditional resend turns every
        // heartbeat into a new never-ending ping-pong chain (found by the
        // simulator under a lying fsync, seed 148 at the time).
        let resend = if success {
            let advanced = match_index.min(last) > pr.matched;
            if advanced {
                pr.matched = match_index.min(last);
            }
            if pr.next < pr.matched + 1 {
                pr.next = pr.matched + 1;
            }
            advanced && pr.next <= last
        } else {
            let old = pr.next;
            let back = pr.next.saturating_sub(1).min(hint + 1);
            pr.next = back.max(pr.matched + 1).max(1);
            pr.next < old
        };
        self.maybe_commit();
        self.check_reads();
        if resend && self.role == Role::Leader {
            self.send_append(from);
        }
    }

    fn maybe_commit(&mut self) {
        let mut n = self.last_index();
        while n > self.commit {
            let t = self.term_at(n).unwrap();
            if t != self.term && !self.cfg.bugs.commit_old_term {
                // §5.4.2: never commit an earlier-term entry by counting replicas.
                break;
            }
            let count = 1 + self.progress.values().filter(|p| p.matched >= n).count();
            if count >= self.quorum() {
                self.commit = n;
                break;
            }
            n -= 1;
        }
    }

    fn check_reads(&mut self) {
        while let Some(&(ctx, idx, seq)) = self.pending_reads.first() {
            let acks = 1 + self.progress.values().filter(|p| p.acked_seq >= seq).count();
            if acks < self.quorum() {
                break;
            }
            self.pending_reads.remove(0);
            self.out.reads.push((ctx, idx));
        }
    }
}
