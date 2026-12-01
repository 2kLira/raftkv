//! A hand-driven cluster for scripted scenarios: the test decides exactly
//! which message is delivered, dropped or held. Used for the paper's
//! Figure 8 and other interleavings too precise for random search.
//!
//! Nodes are the real `host::Node` over `SimFs`, so persistence (and the
//! persistence bugs) are exercised exactly as in the random simulator.

use std::collections::BTreeMap;

use host::{ClientOp, ClientReq, HostBugs, Node, NodeConfig};
use raft::rng::Rng;
use raft::{Bugs, Config, Message, MsgKind, NodeId, Role};
use storage::SimFs;

pub struct Cluster {
    pub nodes: Vec<Option<Node<SimFs>>>,
    disks: Vec<Option<SimFs>>,
    /// Messages sent but not yet delivered, in send order.
    pub net: Vec<Message>,
    pub violations: Vec<String>,
    leaders: BTreeMap<u64, NodeId>,
    applied: BTreeMap<u64, (u64, u64)>,
    raft_bugs: Bugs,
    host_bugs: HostBugs,
    max_batch: usize,
    restarts: u64,
}

impl Cluster {
    pub fn new(n: usize, raft_bugs: Bugs, host_bugs: HostBugs, max_batch: usize) -> Self {
        let mut c = Cluster {
            nodes: (0..n).map(|_| None).collect(),
            disks: (0..n).map(|_| Some(SimFs::new())).collect(),
            net: vec![],
            violations: vec![],
            leaders: BTreeMap::new(),
            applied: BTreeMap::new(),
            raft_bugs,
            host_bugs,
            max_batch,
            restarts: 0,
        };
        for i in 1..=n as u64 {
            c.start(i);
        }
        c
    }

    fn start(&mut self, id: NodeId) {
        if let Err(e) = self.try_start(id) {
            panic!("n{id} failed to recover: {e}");
        }
    }

    /// Boot a node from its disk; Err if recovery refuses (e.g. corruption).
    /// On Err the node stays down and its disk is kept.
    pub fn try_start(&mut self, id: NodeId) -> Result<(), storage::StorageError> {
        let n = self.nodes.len();
        let mut rc = Config::new(id, (1..=n as u64).collect());
        rc.bugs = self.raft_bugs;
        rc.max_batch = self.max_batch;
        self.restarts += 1;
        let cfg = NodeConfig { raft: rc, seed: 7 + self.restarts, snapshot_every: 0, bugs: self.host_bugs };
        let fs = self.disks[(id - 1) as usize].take().unwrap();
        let keep = fs.clone();
        match Node::open(fs, cfg) {
            Ok((node, _)) => {
                self.nodes[(id - 1) as usize] = Some(node);
                Ok(())
            }
            Err(e) => {
                self.disks[(id - 1) as usize] = Some(keep);
                Err(e)
            }
        }
    }

    pub fn node(&self, id: NodeId) -> &Node<SimFs> {
        self.nodes[(id - 1) as usize].as_ref().expect("node up")
    }

    fn absorb(&mut self, id: NodeId, out: host::Output) {
        let n = self.node(id);
        if n.raft.role() == Role::Leader {
            let t = n.raft.term();
            if let Some(&other) = self.leaders.get(&t) {
                if other != id {
                    self.violations.push(format!("election safety: n{other} and n{id} both leader in term {t}"));
                }
            } else {
                self.leaders.insert(t, id);
            }
        }
        for e in &out.applied {
            let fp = e.fingerprint();
            match self.applied.get(&e.index) {
                Some(&(t, f)) if f != fp => self.violations.push(format!(
                    "state machine safety: n{id} applied term {} at index {}, another node applied term {t}",
                    e.term, e.index
                )),
                Some(_) => {}
                None => {
                    self.applied.insert(e.index, (e.term, fp));
                }
            }
        }
        self.net.extend(out.messages);
    }

    pub fn tick(&mut self, id: NodeId) {
        let out = self.nodes[(id - 1) as usize].as_mut().unwrap().tick().unwrap();
        self.absorb(id, out);
    }

    /// Tick `id` until it emits a message matching `pred` (bounded).
    pub fn tick_until_sends(&mut self, id: NodeId, pred: impl Fn(&Message) -> bool) {
        for _ in 0..1000 {
            let before = self.net.len();
            self.tick(id);
            if self.net[before..].iter().any(&pred) {
                return;
            }
        }
        panic!("n{id} never sent the expected message");
    }

    pub fn propose(&mut self, id: NodeId, client: u64, seq: u64, val: u64) {
        let req = ClientReq { client, seq, op: ClientOp::Append { key: 1, val } };
        let out = self.nodes[(id - 1) as usize].as_mut().unwrap().client(seq, req).unwrap();
        self.absorb(id, out);
    }

    /// Deliver (in order) every queued message matching `pred`; others stay queued.
    /// Responses generated along the way are queued too, not delivered.
    pub fn deliver(&mut self, pred: impl Fn(&Message) -> bool) -> usize {
        let (go, keep): (Vec<Message>, Vec<Message>) = std::mem::take(&mut self.net).into_iter().partition(|m| pred(m));
        self.net = keep;
        let n = go.len();
        for m in go {
            let to = m.to;
            if let Some(node) = self.nodes[(to - 1) as usize].as_mut() {
                let out = node.step(m).unwrap();
                self.absorb(to, out);
            }
        }
        n
    }

    /// Keep delivering messages matching `pred` until none are left.
    pub fn deliver_all<P: Fn(&Message) -> bool>(&mut self, pred: P) {
        for _ in 0..10_000 {
            if self.deliver(&pred) == 0 {
                return;
            }
        }
        panic!("message storm");
    }

    pub fn drop_where(&mut self, pred: impl Fn(&Message) -> bool) {
        self.net.retain(|m| !pred(m));
    }

    /// Power loss and immediate restart. Unsynced bytes may be lost.
    pub fn crash_restart(&mut self, id: NodeId, seed: u64) {
        self.try_crash_restart(id, seed).unwrap_or_else(|e| panic!("n{id} failed to recover: {e}"));
    }

    pub fn try_crash_restart(&mut self, id: NodeId, seed: u64) -> Result<(), storage::StorageError> {
        let node = self.nodes[(id - 1) as usize].take().unwrap();
        let mut fs = node.storage.fs;
        fs.crash(&mut Rng::new(seed));
        self.disks[(id - 1) as usize] = Some(fs);
        self.net.retain(|m| m.to != id);
        self.try_start(id)
    }

    /// Run `id` through a full PreVote + Vote round, with only `voters`
    /// allowed to answer. Everything else in flight is dropped first.
    /// Retries if a prevote is rejected because of a higher term.
    pub fn elect(&mut self, id: NodeId, voters: &[NodeId]) {
        for _ in 0..10 {
            self.net.clear();
            self.tick_until_sends(id, |m| matches!(m.kind, MsgKind::PreVote { .. } | MsgKind::Vote { .. }));
            let ok = |m: &Message| (m.from == id && voters.contains(&m.to)) || (m.to == id && voters.contains(&m.from));
            let elect_msgs = |m: &Message| {
                ok(m)
                    && matches!(
                        m.kind,
                        MsgKind::PreVote { .. } | MsgKind::PreVoteResp { .. } | MsgKind::Vote { .. } | MsgKind::VoteResp { .. }
                    )
            };
            self.deliver_all(elect_msgs);
            self.net.retain(|m| !matches!(m.kind, MsgKind::PreVote { .. } | MsgKind::Vote { .. }));
            if self.node(id).raft.role() == Role::Leader {
                return;
            }
        }
        panic!("n{id} could not get elected by {voters:?}");
    }

    /// Let leases expire everywhere (ticks without delivering anything).
    pub fn expire_leases(&mut self, ids: &[NodeId]) {
        for _ in 0..12 {
            for &i in ids {
                self.tick(i);
            }
        }
        self.net.clear();
    }

    /// One line per node: role, term, vote, commit and the log as index:term.
    pub fn dump(&self) -> String {
        let mut out = String::new();
        for (i, n) in self.nodes.iter().enumerate() {
            match n {
                None => out.push_str(&format!("n{} down\n", i + 1)),
                Some(n) => {
                    let r = &n.raft;
                    let log: Vec<String> = r.entries().iter().map(|e| format!("{}:{}", e.index, e.term)).collect();
                    out.push_str(&format!(
                        "n{} {:12} term={} vote={:?} commit={} log=[{}]\n",
                        i + 1,
                        r.role().as_str(),
                        r.term(),
                        r.hard_state().vote,
                        r.commit(),
                        log.join(" ")
                    ));
                }
            }
        }
        out
    }
}
