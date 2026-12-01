//! Everything a Raft server does besides consensus: persistence ordering,
//! applying to the KV, answering clients, taking snapshots.
//!
//! This exact code runs in two places: inside the deterministic simulator
//! (with `SimFs` and a virtual network) and inside the real `raftkv` binary
//! (with `RealFs` and TCP). Neither caller touches Raft or the WAL directly.

use std::collections::BTreeMap;

use kv::{Applied, Command, Kv};
use raft::codec::{CodecError, Dec, Enc};
use raft::{Config, Entry, EntryData, Event, Message, NodeId, Raft, Role, Status};
use storage::{Fs, Storage, StorageError};

pub type Token = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientOp {
    Append { key: u64, val: u64 },
    Read { key: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientReq {
    pub client: u64,
    pub seq: u64,
    pub op: ClientOp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResp {
    AppendOk,
    ReadOk(Vec<u64>),
    NotLeader(Option<NodeId>),
    /// Outcome unknown to this server (lost leadership, read not confirmable yet).
    /// The client retries with the same (client, seq); sessions make that safe.
    Retry,
}

impl ClientReq {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u64(self.client).u64(self.seq);
        match self.op {
            ClientOp::Append { key, val } => e.u8(1).u64(key).u64(val),
            ClientOp::Read { key } => e.u8(2).u64(key),
        };
        e.finish()
    }
    pub fn decode(b: &[u8]) -> Result<Self, CodecError> {
        let mut d = Dec::new(b);
        let client = d.u64()?;
        let seq = d.u64()?;
        let op = match d.u8()? {
            1 => ClientOp::Append { key: d.u64()?, val: d.u64()? },
            2 => ClientOp::Read { key: d.u64()? },
            _ => return Err(CodecError("bad op")),
        };
        d.expect_done()?;
        Ok(ClientReq { client, seq, op })
    }
}

impl ClientResp {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        match self {
            ClientResp::AppendOk => {
                e.u8(1);
            }
            ClientResp::ReadOk(v) => {
                e.u8(2).u64s(v);
            }
            ClientResp::NotLeader(h) => {
                e.u8(3).u64(h.unwrap_or(0));
            }
            ClientResp::Retry => {
                e.u8(4);
            }
        }
        e.finish()
    }
    pub fn decode(b: &[u8]) -> Result<Self, CodecError> {
        let mut d = Dec::new(b);
        let r = match d.u8()? {
            1 => ClientResp::AppendOk,
            2 => ClientResp::ReadOk(d.u64s()?),
            3 => {
                let h = d.u64()?;
                ClientResp::NotLeader(if h == 0 { None } else { Some(h) })
            }
            4 => ClientResp::Retry,
            _ => return Err(CodecError("bad resp")),
        };
        d.expect_done()?;
        Ok(r)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostBugs {
    /// Persist the term but forget who we voted for.
    pub no_persist_vote: bool,
    /// Leave the client session table out of snapshots.
    pub sessions_not_in_snapshot: bool,
}

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub raft: Config,
    pub seed: u64,
    /// Take a snapshot every this many applied entries.
    pub snapshot_every: u64,
    pub bugs: HostBugs,
}

#[derive(Clone, Debug, Default)]
pub struct Metrics {
    pub became_leader: u64,
    pub elections_started: u64,
    pub prevotes_started: u64,
    pub step_downs: u64,
    pub entries_applied: u64,
    pub proposals: u64,
    pub reads_served: u64,
    pub retries_sent: u64,
    pub snapshots_taken: u64,
    pub snapshots_installed: u64,
}

#[derive(Debug, Default)]
pub struct Output {
    pub messages: Vec<Message>,
    pub replies: Vec<(Token, ClientResp)>,
    /// Entries applied in this step, in order (for the simulator's safety checks).
    pub applied: Vec<Entry>,
    pub events: Vec<Event>,
}

pub struct Node<F: Fs> {
    pub raft: Raft,
    pub kv: Kv,
    pub storage: Storage<F>,
    pub metrics: Metrics,
    cfg: NodeConfig,
    applied: u64,
    pending_props: BTreeMap<u64, (u64, Token)>,
    pending_reads: BTreeMap<u64, (Token, u64)>,
    waiting_reads: Vec<(u64, Token, u64)>,
    next_ctx: u64,
}

impl<F: Fs> Node<F> {
    /// Recover from whatever is on `fs` (possibly nothing) and start as follower.
    pub fn open(fs: F, cfg: NodeConfig) -> Result<(Self, Vec<Event>), StorageError> {
        let (storage, rec) = Storage::open(fs)?;
        let mut events = vec![];
        if let Some(off) = rec.truncated_tail_at {
            events.push(Event { term: rec.hard_state.term, what: "wal_torn_tail_truncated", detail: format!("offset={off}") });
        }
        let mut kv = Kv::default();
        kv.bug_sessions_not_in_snapshot = cfg.bugs.sessions_not_in_snapshot;
        let mut applied = 0;
        if let Some(s) = &rec.snapshot {
            kv.restore(&s.data).map_err(|r| StorageError::Corrupt { file: "snap", offset: 0, reason: r.into() })?;
            applied = s.meta.index;
        }
        events.push(Event {
            term: rec.hard_state.term,
            what: "recovered",
            detail: format!(
                "snapshot_index={} log_entries={} vote={:?}",
                applied,
                rec.entries.len(),
                rec.hard_state.vote
            ),
        });
        let raft = Raft::restore(cfg.raft.clone(), cfg.seed, rec.hard_state, rec.snapshot, rec.entries);
        Ok((
            Node {
                raft,
                kv,
                storage,
                metrics: Metrics::default(),
                cfg,
                applied,
                pending_props: BTreeMap::new(),
                pending_reads: BTreeMap::new(),
                waiting_reads: vec![],
                next_ctx: 1,
            },
            events,
        ))
    }

    pub fn status(&self) -> Status {
        self.raft.status()
    }

    pub fn tick(&mut self) -> Result<Output, StorageError> {
        self.raft.tick();
        self.drive()
    }

    pub fn step(&mut self, m: Message) -> Result<Output, StorageError> {
        self.raft.step(m);
        self.drive()
    }

    pub fn client(&mut self, token: Token, req: ClientReq) -> Result<Output, StorageError> {
        let mut early = vec![];
        self.client_inner(token, req, &mut early);
        let mut out = self.drive()?;
        early.append(&mut out.replies);
        out.replies = early;
        Ok(out)
    }

    /// Group commit for the real server: feed many inputs, then persist and
    /// fsync once. Same code paths as `tick`/`step`/`client`, one `drive`.
    pub fn batch(&mut self, ticks: u32, msgs: Vec<Message>, reqs: Vec<(Token, ClientReq)>) -> Result<Output, StorageError> {
        for _ in 0..ticks {
            self.raft.tick();
        }
        for m in msgs {
            self.raft.step(m);
        }
        let mut early = vec![];
        for (t, r) in reqs {
            self.client_inner(t, r, &mut early);
        }
        let mut out = self.drive()?;
        early.append(&mut out.replies);
        out.replies = early;
        Ok(out)
    }

    fn client_inner(&mut self, token: Token, req: ClientReq, replies: &mut Vec<(Token, ClientResp)>) {
        if self.raft.role() != Role::Leader {
            replies.push((token, ClientResp::NotLeader(self.raft.leader())));
            return;
        }
        match req.op {
            ClientOp::Append { key, val } => {
                let cmd = Command { client: req.client, seq: req.seq, key, val };
                if let Some((idx, term)) = self.raft.propose(cmd.encode()) {
                    self.metrics.proposals += 1;
                    if let Some((_, old)) = self.pending_props.insert(idx, (term, token)) {
                        replies.push((old, ClientResp::Retry));
                    }
                }
            }
            ClientOp::Read { key } => {
                let ctx = self.next_ctx;
                self.next_ctx += 1;
                self.pending_reads.insert(ctx, (token, key));
                self.raft.read_index(ctx);
            }
        }
    }

    fn drive(&mut self) -> Result<Output, StorageError> {
        let mut out = Output::default();
        while self.raft.has_ready() {
            let rd = self.raft.ready();

            // 1. Persist. Nothing leaves this node before the fsync returns.
            let mut hs = rd.hard_state;
            if self.cfg.bugs.no_persist_vote {
                if let Some(h) = hs.as_mut() {
                    h.vote = None;
                }
            }
            if let Some(snap) = &rd.snapshot {
                let mut h = self.raft.hard_state();
                if self.cfg.bugs.no_persist_vote {
                    h.vote = None;
                }
                self.storage.install(snap, h, self.raft.entries())?;
                self.kv.restore(&snap.data).map_err(|r| StorageError::Corrupt {
                    file: "snap",
                    offset: 0,
                    reason: r.into(),
                })?;
                self.applied = snap.meta.index;
                self.metrics.snapshots_installed += 1;
                for (_, (_, t)) in std::mem::take(&mut self.pending_props) {
                    out.replies.push((t, ClientResp::Retry));
                }
                // hard state was written by install; log ops were subsumed.
                if !rd.log_ops.is_empty() {
                    self.storage.save(None, &rd.log_ops)?;
                }
            } else {
                self.storage.save(hs, &rd.log_ops)?;
            }

            // 2. Apply.
            for e in rd.committed {
                debug_assert_eq!(e.index, self.applied + 1);
                self.applied = e.index;
                self.metrics.entries_applied += 1;
                if let EntryData::Command(b) = &e.data {
                    if let Some(cmd) = Command::decode(b) {
                        let _: Applied = self.kv.apply(&cmd);
                    }
                }
                if let Some((term, tok)) = self.pending_props.remove(&e.index) {
                    let r = if term == e.term { ClientResp::AppendOk } else { ClientResp::Retry };
                    out.replies.push((tok, r));
                }
                out.applied.push(e);
            }

            // 3. Reads whose leadership round completed.
            for (ctx, idx) in rd.reads {
                if let Some((tok, key)) = self.pending_reads.remove(&ctx) {
                    self.waiting_reads.push((idx, tok, key));
                }
            }
            for ctx in rd.failed_reads {
                if let Some((tok, _)) = self.pending_reads.remove(&ctx) {
                    out.replies.push((tok, ClientResp::Retry));
                }
            }

            for ev in &rd.events {
                match ev.what {
                    "became_leader" => self.metrics.became_leader += 1,
                    "election_started" => self.metrics.elections_started += 1,
                    "prevote_started" => self.metrics.prevotes_started += 1,
                    "became_follower" => self.metrics.step_downs += 1,
                    _ => {}
                }
            }
            out.events.extend(rd.events);

            // 4. Only now may messages leave.
            out.messages.extend(rd.messages);
        }

        let applied = self.applied;
        let kv = &self.kv;
        let mut served = 0;
        self.waiting_reads.retain(|&(idx, tok, key)| {
            if idx <= applied {
                out.replies.push((tok, ClientResp::ReadOk(kv.read(key))));
                served += 1;
                false
            } else {
                true
            }
        });
        self.metrics.reads_served += served;

        if self.raft.role() != Role::Leader && !self.pending_props.is_empty() {
            for (_, (_, t)) in std::mem::take(&mut self.pending_props) {
                out.replies.push((t, ClientResp::Retry));
            }
        }

        if self.cfg.snapshot_every > 0 && self.applied >= self.raft.snapshot().meta.index + self.cfg.snapshot_every {
            self.take_snapshot()?;
            out.events.push(Event {
                term: self.raft.term(),
                what: "snapshot_taken",
                detail: format!("index={}", self.applied),
            });
        }
        self.metrics.retries_sent += out.replies.iter().filter(|(_, r)| *r == ClientResp::Retry).count() as u64;
        Ok(out)
    }

    fn take_snapshot(&mut self) -> Result<(), StorageError> {
        self.raft.compact(self.applied, self.kv.snapshot());
        let mut h = self.raft.hard_state();
        if self.cfg.bugs.no_persist_vote {
            h.vote = None;
        }
        let snap = self.raft.snapshot().clone();
        self.storage.install(&snap, h, self.raft.entries())?;
        self.metrics.snapshots_taken += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use storage::SimFs;

    #[test]
    fn wire_roundtrip() {
        for r in [
            ClientReq { client: 1, seq: 2, op: ClientOp::Append { key: 3, val: 4 } },
            ClientReq { client: 1, seq: 2, op: ClientOp::Read { key: 3 } },
        ] {
            assert_eq!(ClientReq::decode(&r.encode()).unwrap(), r);
        }
        for r in [ClientResp::AppendOk, ClientResp::ReadOk(vec![1, 2]), ClientResp::NotLeader(Some(3)), ClientResp::Retry] {
            assert_eq!(ClientResp::decode(&r.encode()).unwrap(), r);
        }
    }

    #[test]
    fn single_node_appends_and_reads() {
        let cfg = NodeConfig { raft: Config::new(1, vec![1]), seed: 1, snapshot_every: 5, bugs: HostBugs::default() };
        let (mut n, _) = Node::open(SimFs::new(), cfg.clone()).unwrap();
        for _ in 0..30 {
            n.tick().unwrap();
        }
        assert_eq!(n.raft.role(), Role::Leader);
        for i in 1..=12 {
            let out = n.client(i, ClientReq { client: 9, seq: i, op: ClientOp::Append { key: 1, val: i * 10 } }).unwrap();
            assert_eq!(out.replies, vec![(i, ClientResp::AppendOk)]);
        }
        let out = n.client(100, ClientReq { client: 9, seq: 13, op: ClientOp::Read { key: 1 } }).unwrap();
        assert_eq!(out.replies, vec![(100, ClientResp::ReadOk((1..=12).map(|i| i * 10).collect()))]);
        // restart from the same disk
        let fs = n.storage.fs.clone();
        let (mut n2, _) = Node::open(fs, cfg).unwrap();
        for _ in 0..30 {
            n2.tick().unwrap();
        }
        let out = n2.client(1, ClientReq { client: 9, seq: 14, op: ClientOp::Read { key: 1 } }).unwrap();
        assert_eq!(out.replies, vec![(1, ClientResp::ReadOk((1..=12).map(|i| i * 10).collect()))]);
        assert!(n.metrics.snapshots_taken >= 2);
    }
}
